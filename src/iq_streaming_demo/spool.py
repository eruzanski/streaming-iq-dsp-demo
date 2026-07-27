from __future__ import annotations

import json
import sqlite3
import time
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class SpoolRecord:
    source_id: int
    sequence: int
    topic: str
    raw_frame: bytes
    acquisition_ns: int
    received_ns: int
    attempts: int
    worker_id: str


@dataclass(frozen=True, slots=True)
class SpoolSummary:
    pending: int
    processing: int
    done: int
    failed: int
    results: int
    alerts: int
    total_frames: int
    oldest_pending_age_seconds: float
    disk_usage_bytes: int

    def as_dict(self) -> dict[str, int | float]:
        return {
            "pending": self.pending,
            "processing": self.processing,
            "done": self.done,
            "failed": self.failed,
            "results": self.results,
            "alerts": self.alerts,
            "total_frames": self.total_frames,
            "oldest_pending_age_seconds": self.oldest_pending_age_seconds,
            "disk_usage_bytes": self.disk_usage_bytes,
        }


class DurableSpool:
    def __init__(self, path: str | Path, *, synchronous: str = "FULL") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(
            str(self.path), timeout=10.0, isolation_level=None, check_same_thread=True
        )
        self.connection.execute("PRAGMA journal_mode=WAL")
        normalized = synchronous.upper()
        if normalized not in {"OFF", "NORMAL", "FULL", "EXTRA"}:
            raise ValueError(f"unsupported SQLite synchronous mode: {synchronous}")
        self.connection.execute(f"PRAGMA synchronous={normalized}")
        self.connection.execute("PRAGMA foreign_keys=ON")
        self.connection.execute("PRAGMA busy_timeout=10000")
        self._create_schema()

    def _create_schema(self) -> None:
        self.connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS frames (
                source_id INTEGER NOT NULL,
                sequence INTEGER NOT NULL,
                topic TEXT NOT NULL,
                raw_frame BLOB NOT NULL,
                acquisition_ns INTEGER NOT NULL,
                received_ns INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending'
                    CHECK(status IN ('pending', 'processing', 'done', 'failed')),
                attempts INTEGER NOT NULL DEFAULT 0,
                worker_id TEXT,
                locked_at_ns INTEGER,
                last_error TEXT,
                PRIMARY KEY (source_id, sequence)
            );

            CREATE INDEX IF NOT EXISTS idx_frames_status_received
                ON frames(status, received_ns);

            CREATE TABLE IF NOT EXISTS results (
                source_id INTEGER NOT NULL,
                sequence INTEGER NOT NULL,
                detected INTEGER NOT NULL CHECK(detected IN (0, 1)),
                absolute_channel INTEGER NOT NULL,
                max_score_db REAL NOT NULL,
                processing_ns INTEGER NOT NULL,
                acquisition_to_detection_ns INTEGER NOT NULL,
                completed_ns INTEGER NOT NULL,
                PRIMARY KEY (source_id, sequence),
                FOREIGN KEY (source_id, sequence)
                    REFERENCES frames(source_id, sequence)
                    ON DELETE CASCADE
            );
            """
        )

    def close(self) -> None:
        self.connection.close()

    def insert(
        self,
        *,
        source_id: int,
        sequence: int,
        topic: str,
        raw_frame: bytes,
        acquisition_ns: int,
        received_ns: int,
    ) -> bool:
        cursor = self.connection.execute(
            """
            INSERT OR IGNORE INTO frames(
                source_id, sequence, topic, raw_frame, acquisition_ns, received_ns
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                source_id,
                sequence,
                topic,
                sqlite3.Binary(raw_frame),
                acquisition_ns,
                received_ns,
            ),
        )
        return cursor.rowcount == 1

    def claim_next(self, worker_id: str) -> SpoolRecord | None:
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            row = self.connection.execute(
                """
                SELECT source_id, sequence, topic, raw_frame, acquisition_ns, received_ns, attempts
                FROM frames
                WHERE status='pending'
                ORDER BY received_ns, source_id, sequence
                LIMIT 1
                """
            ).fetchone()
            if row is None:
                self.connection.execute("COMMIT")
                return None

            source_id, sequence, topic, raw_frame, acquisition_ns, received_ns, attempts = row
            updated = self.connection.execute(
                """
                UPDATE frames
                SET status='processing',
                    attempts=attempts + 1,
                    worker_id=?,
                    locked_at_ns=?
                WHERE source_id=? AND sequence=? AND status='pending'
                """,
                (worker_id, time.time_ns(), source_id, sequence),
            )
            if updated.rowcount != 1:
                self.connection.execute("ROLLBACK")
                return None
            self.connection.execute("COMMIT")
            return SpoolRecord(
                source_id=int(source_id),
                sequence=int(sequence),
                topic=str(topic),
                raw_frame=bytes(raw_frame),
                acquisition_ns=int(acquisition_ns),
                received_ns=int(received_ns),
                attempts=int(attempts) + 1,
                worker_id=worker_id,
            )
        except Exception:
            self.connection.execute("ROLLBACK")
            raise

    def reset_stale(self, *, lease_seconds: float) -> int:
        cutoff_ns = time.time_ns() - int(lease_seconds * 1_000_000_000)
        cursor = self.connection.execute(
            """
            UPDATE frames
            SET status='pending', worker_id=NULL, locked_at_ns=NULL
            WHERE status='processing' AND locked_at_ns < ?
            """,
            (cutoff_ns,),
        )
        return cursor.rowcount

    def complete(
        self,
        record: SpoolRecord,
        *,
        detected: bool,
        absolute_channel: int,
        max_score_db: float,
        processing_ns: int,
        acquisition_to_detection_ns: int,
    ) -> None:
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            self.connection.execute(
                """
                INSERT OR REPLACE INTO results(
                    source_id, sequence, detected, absolute_channel, max_score_db,
                    processing_ns, acquisition_to_detection_ns, completed_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.source_id,
                    record.sequence,
                    int(detected),
                    absolute_channel,
                    max_score_db,
                    processing_ns,
                    acquisition_to_detection_ns,
                    time.time_ns(),
                ),
            )
            updated = self.connection.execute(
                """
                UPDATE frames
                SET status='done', worker_id=NULL, locked_at_ns=NULL, last_error=NULL
                WHERE source_id=? AND sequence=? AND status='processing' AND worker_id=?
                """,
                (record.source_id, record.sequence, record.worker_id),
            )
            if updated.rowcount != 1:
                raise RuntimeError("worker no longer owns the leased frame")
            self.connection.execute("COMMIT")
        except Exception:
            self.connection.execute("ROLLBACK")
            raise

    def fail(self, record: SpoolRecord, error: BaseException, *, max_attempts: int) -> str:
        next_status = "failed" if record.attempts >= max_attempts else "pending"
        cursor = self.connection.execute(
            """
            UPDATE frames
            SET status=?, worker_id=NULL, locked_at_ns=NULL, last_error=?
            WHERE source_id=? AND sequence=? AND status='processing' AND worker_id=?
            """,
            (
                next_status,
                json.dumps({"type": type(error).__name__, "message": str(error)}),
                record.source_id,
                record.sequence,
                record.worker_id,
            ),
        )
        if cursor.rowcount != 1:
            raise RuntimeError("worker no longer owns the failed frame")
        return next_status

    def summary(self) -> SpoolSummary:
        status_counts = {"pending": 0, "processing": 0, "done": 0, "failed": 0}
        for status, count in self.connection.execute(
            "SELECT status, COUNT(*) FROM frames GROUP BY status"
        ).fetchall():
            status_counts[str(status)] = int(count)

        results, alerts = self.connection.execute(
            "SELECT COUNT(*), COALESCE(SUM(detected), 0) FROM results"
        ).fetchone()
        total_frames = sum(status_counts.values())

        oldest_received = self.connection.execute(
            "SELECT MIN(received_ns) FROM frames WHERE status IN ('pending', 'processing')"
        ).fetchone()[0]
        if oldest_received is None:
            oldest_age = 0.0
        else:
            oldest_age = max(0.0, (time.time_ns() - int(oldest_received)) / 1_000_000_000)

        return SpoolSummary(
            pending=status_counts["pending"],
            processing=status_counts["processing"],
            done=status_counts["done"],
            failed=status_counts["failed"],
            results=int(results),
            alerts=int(alerts),
            total_frames=total_frames,
            oldest_pending_age_seconds=oldest_age,
            disk_usage_bytes=self.disk_usage_bytes(),
        )

    def disk_usage_bytes(self) -> int:
        total = 0
        for suffix in ("", "-wal", "-shm"):
            candidate = Path(f"{self.path}{suffix}")
            with suppress(FileNotFoundError):
                total += candidate.stat().st_size
        return total

    def integrity_check(self) -> str:
        return str(self.connection.execute("PRAGMA integrity_check").fetchone()[0])

    def checkpoint(self) -> None:
        self.connection.execute("PRAGMA wal_checkpoint(PASSIVE)")

    def prune_done(self, *, older_than_seconds: float) -> int:
        cutoff_ns = time.time_ns() - int(older_than_seconds * 1_000_000_000)
        cursor = self.connection.execute(
            """
            DELETE FROM frames
            WHERE status='done'
              AND EXISTS (
                SELECT 1 FROM results
                WHERE results.source_id=frames.source_id
                  AND results.sequence=frames.sequence
                  AND results.completed_ns < ?
              )
            """,
            (cutoff_ns,),
        )
        return cursor.rowcount

    def __enter__(self) -> DurableSpool:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()
