from __future__ import annotations

import json
import math
import sqlite3
import time
import uuid
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Self

from .frame import SIGNED_INT64_MAX

SCHEMA_VERSION = 1
_MAX_SOURCE_ID = (1 << 32) - 1


class SpoolError(RuntimeError):
    """Base class for durable-spool infrastructure errors."""


class SpoolConfigurationError(SpoolError):
    """Raised when SQLite cannot provide the required durability configuration."""


class SchemaVersionError(SpoolError):
    """Raised when the database schema is missing, malformed, or unsupported."""


class LeaseLostError(SpoolError):
    """Raised when a worker no longer owns a claim-specific processing lease."""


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
    lease_token: str


@dataclass(frozen=True, slots=True)
class LeaseRecoverySummary:
    requeued: int
    failed: int

    @property
    def total(self) -> int:
        return self.requeued + self.failed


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
    def __init__(
        self,
        path: str | Path,
        *,
        synchronous: str = "FULL",
        read_only: bool = False,
    ) -> None:
        self.path = Path(path)
        self.read_only = read_only
        self.connection = self._connect()
        try:
            self._configure(synchronous=synchronous)
        except Exception:
            self.connection.close()
            raise

    @classmethod
    def open_read_only(cls, path: str | Path) -> Self:
        """Open an existing spool without creating files or changing schema/state."""
        return cls(path, read_only=True)

    def _connect(self) -> sqlite3.Connection:
        if self.read_only:
            if not self.path.is_file():
                raise FileNotFoundError(f"spool database does not exist: {self.path}")
            uri = f"{self.path.resolve().as_uri()}?mode=ro"
            return sqlite3.connect(
                uri,
                uri=True,
                timeout=10.0,
                isolation_level=None,
                check_same_thread=True,
            )

        self.path.parent.mkdir(parents=True, exist_ok=True)
        return sqlite3.connect(
            str(self.path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=True,
        )

    def _configure(self, *, synchronous: str) -> None:
        self.connection.execute("PRAGMA busy_timeout=10000")
        self.connection.execute("PRAGMA foreign_keys=ON")

        if self.read_only:
            self.connection.execute("PRAGMA query_only=ON")
            self._validate_schema()
            return

        journal_row = self.connection.execute("PRAGMA journal_mode=WAL").fetchone()
        journal_mode = "" if journal_row is None else str(journal_row[0]).lower()
        if journal_mode != "wal":
            raise SpoolConfigurationError(
                f"SQLite did not enable WAL mode for {self.path}; got {journal_mode!r}"
            )

        normalized = synchronous.upper()
        if normalized not in {"OFF", "NORMAL", "FULL", "EXTRA"}:
            raise ValueError(f"unsupported SQLite synchronous mode: {synchronous}")
        self.connection.execute(f"PRAGMA synchronous={normalized}")
        self._migrate_schema()

    def _migrate_schema(self) -> None:
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            version = self.schema_version
            if version > SCHEMA_VERSION:
                raise SchemaVersionError(
                    f"database schema version {version} is newer than supported "
                    f"version {SCHEMA_VERSION}"
                )
            if version == 0:
                self._migrate_unversioned_to_v1()
            elif version != SCHEMA_VERSION:
                raise SchemaVersionError(
                    f"no migration path from schema version {version} to {SCHEMA_VERSION}"
                )
            self._validate_schema()
            self.connection.execute("COMMIT")
        except Exception:
            if self.connection.in_transaction:
                self.connection.execute("ROLLBACK")
            raise

    def _migrate_unversioned_to_v1(self) -> None:
        tables = self._table_names()
        if not tables:
            self._create_v1_schema()
            self.connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            return

        if not {"frames", "results"}.issubset(tables):
            raise SchemaVersionError(
                "unversioned database contains an unsupported schema; expected "
                "frames and results tables"
            )
        self._validate_legacy_schema()
        self._validate_legacy_values()

        self.connection.execute("DROP TABLE IF EXISTS frames_v1_migration")
        self.connection.execute("DROP TABLE IF EXISTS results_v1_migration")
        self._create_v1_schema(
            frames_table="frames_v1_migration",
            results_table="results_v1_migration",
            create_index=False,
        )
        self.connection.execute(
            """
            INSERT INTO frames_v1_migration(
                source_id, sequence, topic, raw_frame, acquisition_ns, received_ns,
                status, attempts, worker_id, locked_at_ns, last_error, lease_token
            )
            SELECT
                source_id,
                sequence,
                topic,
                raw_frame,
                acquisition_ns,
                received_ns,
                CASE WHEN status='processing' THEN 'pending' ELSE status END,
                attempts,
                NULL,
                NULL,
                last_error,
                NULL
            FROM frames
            """
        )
        self.connection.execute(
            """
            INSERT INTO results_v1_migration(
                source_id, sequence, detected, absolute_channel, max_score_db,
                processing_ns, acquisition_to_detection_ns, completed_ns
            )
            SELECT
                source_id, sequence, detected, absolute_channel, max_score_db,
                processing_ns, acquisition_to_detection_ns, completed_ns
            FROM results
            """
        )
        self.connection.execute("DROP TABLE results")
        self.connection.execute("DROP TABLE frames")
        self.connection.execute("ALTER TABLE frames_v1_migration RENAME TO frames")
        self.connection.execute("ALTER TABLE results_v1_migration RENAME TO results")
        self.connection.execute(
            """
            CREATE INDEX idx_frames_status_received
            ON frames(status, received_ns)
            """
        )
        self.connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    def _validate_legacy_schema(self) -> None:
        required_frame_columns = {
            "source_id",
            "sequence",
            "topic",
            "raw_frame",
            "acquisition_ns",
            "received_ns",
            "status",
            "attempts",
            "worker_id",
            "locked_at_ns",
            "last_error",
        }
        required_result_columns = {
            "source_id",
            "sequence",
            "detected",
            "absolute_channel",
            "max_score_db",
            "processing_ns",
            "acquisition_to_detection_ns",
            "completed_ns",
        }
        missing_frames = required_frame_columns - self._column_names("frames")
        missing_results = required_result_columns - self._column_names("results")
        if missing_frames or missing_results:
            raise SchemaVersionError(
                "unversioned database does not match the supported legacy schema; "
                f"missing frame columns={sorted(missing_frames)}, "
                f"missing result columns={sorted(missing_results)}"
            )

    def _validate_legacy_values(self) -> None:
        invalid_frames = int(
            self.connection.execute(
                f"""
                SELECT COUNT(*)
                FROM frames
                WHERE source_id NOT BETWEEN 0 AND {_MAX_SOURCE_ID}
                   OR sequence NOT BETWEEN 0 AND {SIGNED_INT64_MAX}
                   OR acquisition_ns NOT BETWEEN 0 AND {SIGNED_INT64_MAX}
                   OR received_ns NOT BETWEEN 0 AND {SIGNED_INT64_MAX}
                   OR attempts < 0
                """
            ).fetchone()[0]
        )
        invalid_results = int(
            self.connection.execute(
                f"""
                SELECT COUNT(*)
                FROM results
                WHERE detected NOT IN (0, 1)
                   OR absolute_channel < 0
                   OR processing_ns < 0
                   OR acquisition_to_detection_ns < 0
                   OR completed_ns NOT BETWEEN 0 AND {SIGNED_INT64_MAX}
                   OR max_score_db IS NULL
                   OR max_score_db != max_score_db
                   OR ABS(max_score_db) > 1.7976931348623157e308
                """
            ).fetchone()[0]
        )
        if invalid_frames or invalid_results:
            raise SchemaVersionError(
                "legacy database contains values that violate the version-1 storage "
                f"contract: invalid_frames={invalid_frames}, "
                f"invalid_results={invalid_results}"
            )

    def _create_v1_schema(
        self,
        *,
        frames_table: str = "frames",
        results_table: str = "results",
        create_index: bool = True,
    ) -> None:
        allowed_names = {
            "frames",
            "results",
            "frames_v1_migration",
            "results_v1_migration",
        }
        if frames_table not in allowed_names or results_table not in allowed_names:
            raise ValueError("unsupported schema table name")

        self.connection.execute(
            f"""
            CREATE TABLE {frames_table} (
                source_id INTEGER NOT NULL
                    CHECK(source_id BETWEEN 0 AND {_MAX_SOURCE_ID}),
                sequence INTEGER NOT NULL
                    CHECK(sequence BETWEEN 0 AND {SIGNED_INT64_MAX}),
                topic TEXT NOT NULL CHECK(length(topic) > 0),
                raw_frame BLOB NOT NULL CHECK(length(raw_frame) > 0),
                acquisition_ns INTEGER NOT NULL
                    CHECK(acquisition_ns BETWEEN 0 AND {SIGNED_INT64_MAX}),
                received_ns INTEGER NOT NULL
                    CHECK(received_ns BETWEEN 0 AND {SIGNED_INT64_MAX}),
                status TEXT NOT NULL DEFAULT 'pending'
                    CHECK(status IN ('pending', 'processing', 'done', 'failed')),
                attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                worker_id TEXT,
                locked_at_ns INTEGER
                    CHECK(locked_at_ns IS NULL OR locked_at_ns BETWEEN 0 AND {SIGNED_INT64_MAX}),
                last_error TEXT,
                lease_token TEXT,
                PRIMARY KEY (source_id, sequence),
                CHECK (
                    (status='processing' AND worker_id IS NOT NULL
                        AND locked_at_ns IS NOT NULL AND lease_token IS NOT NULL)
                    OR
                    (status!='processing' AND worker_id IS NULL
                        AND locked_at_ns IS NULL AND lease_token IS NULL)
                )
            )
            """
        )
        if create_index:
            self.connection.execute(
                f"""
                CREATE INDEX idx_frames_status_received
                ON {frames_table}(status, received_ns)
                """
            )
        self.connection.execute(
            f"""
            CREATE TABLE {results_table} (
                source_id INTEGER NOT NULL,
                sequence INTEGER NOT NULL,
                detected INTEGER NOT NULL CHECK(detected IN (0, 1)),
                absolute_channel INTEGER NOT NULL CHECK(absolute_channel >= 0),
                max_score_db REAL NOT NULL
                    CHECK(max_score_db = max_score_db
                        AND ABS(max_score_db) <= 1.7976931348623157e308),
                processing_ns INTEGER NOT NULL CHECK(processing_ns >= 0),
                acquisition_to_detection_ns INTEGER NOT NULL
                    CHECK(acquisition_to_detection_ns >= 0),
                completed_ns INTEGER NOT NULL
                    CHECK(completed_ns BETWEEN 0 AND {SIGNED_INT64_MAX}),
                PRIMARY KEY (source_id, sequence),
                FOREIGN KEY (source_id, sequence)
                    REFERENCES {frames_table}(source_id, sequence)
                    ON DELETE CASCADE
            )
            """
        )

    def _validate_schema(self) -> None:
        version = self.schema_version
        if version != SCHEMA_VERSION:
            raise SchemaVersionError(
                f"database schema version {version} is not supported; expected {SCHEMA_VERSION}"
            )
        tables = self._table_names()
        if not {"frames", "results"}.issubset(tables):
            raise SchemaVersionError("database is missing required frames or results tables")

        required_frame_columns = {
            "source_id",
            "sequence",
            "topic",
            "raw_frame",
            "acquisition_ns",
            "received_ns",
            "status",
            "attempts",
            "worker_id",
            "locked_at_ns",
            "last_error",
            "lease_token",
        }
        required_result_columns = {
            "source_id",
            "sequence",
            "detected",
            "absolute_channel",
            "max_score_db",
            "processing_ns",
            "acquisition_to_detection_ns",
            "completed_ns",
        }
        missing_frames = required_frame_columns - self._column_names("frames")
        missing_results = required_result_columns - self._column_names("results")
        if missing_frames or missing_results:
            raise SchemaVersionError(
                "database schema is incomplete; "
                f"missing frame columns={sorted(missing_frames)}, "
                f"missing result columns={sorted(missing_results)}"
            )

        inconsistent_leases = int(
            self.connection.execute(
                """
                SELECT COUNT(*)
                FROM frames
                WHERE (status='processing' AND (
                          worker_id IS NULL OR locked_at_ns IS NULL OR lease_token IS NULL
                      ))
                   OR (status!='processing' AND (
                          worker_id IS NOT NULL
                          OR locked_at_ns IS NOT NULL
                          OR lease_token IS NOT NULL
                      ))
                """
            ).fetchone()[0]
        )
        if inconsistent_leases:
            raise SchemaVersionError(
                f"database contains {inconsistent_leases} inconsistent lease records"
            )

        foreign_key_violations = self.connection.execute("PRAGMA foreign_key_check").fetchall()
        if foreign_key_violations:
            raise SchemaVersionError(
                f"database contains foreign-key violations: {foreign_key_violations[:5]}"
            )

    @property
    def schema_version(self) -> int:
        row = self.connection.execute("PRAGMA user_version").fetchone()
        return 0 if row is None else int(row[0])

    @property
    def journal_mode(self) -> str:
        row = self.connection.execute("PRAGMA journal_mode").fetchone()
        return "" if row is None else str(row[0]).lower()

    def _table_names(self) -> set[str]:
        rows = self.connection.execute(
            """
            SELECT name FROM sqlite_schema
            WHERE type='table' AND name NOT LIKE 'sqlite_%'
            """
        ).fetchall()
        return {str(row[0]) for row in rows}

    def _column_names(self, table: str) -> set[str]:
        allowed = {
            "frames",
            "results",
            "frames_v1_migration",
            "results_v1_migration",
        }
        if table not in allowed:
            raise ValueError(f"unsupported table name: {table}")
        rows = self.connection.execute(f"PRAGMA table_info({table})").fetchall()
        return {str(row[1]) for row in rows}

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
        self._ensure_writable()
        _validate_uint32("source_id", source_id)
        _validate_sqlite_integer("sequence", sequence)
        _validate_sqlite_integer("acquisition_ns", acquisition_ns)
        _validate_sqlite_integer("received_ns", received_ns)
        if not topic:
            raise ValueError("topic must not be empty")
        if not raw_frame:
            raise ValueError("raw_frame must not be empty")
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

    def claim_next(self, worker_id: str, *, max_attempts: int) -> SpoolRecord | None:
        self._ensure_writable()
        if not worker_id:
            raise ValueError("worker_id must not be empty")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        lease_token = uuid.uuid4().hex
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            self._fail_exhausted_pending(max_attempts=max_attempts)
            row = self.connection.execute(
                """
                SELECT source_id, sequence, topic, raw_frame, acquisition_ns,
                       received_ns, attempts
                FROM frames
                WHERE status='pending' AND attempts < ?
                ORDER BY received_ns, source_id, sequence
                LIMIT 1
                """,
                (max_attempts,),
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
                    locked_at_ns=?,
                    lease_token=?
                WHERE source_id=? AND sequence=? AND status='pending' AND attempts < ?
                """,
                (
                    worker_id,
                    time.time_ns(),
                    lease_token,
                    source_id,
                    sequence,
                    max_attempts,
                ),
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
                lease_token=lease_token,
            )
        except Exception:
            if self.connection.in_transaction:
                self.connection.execute("ROLLBACK")
            raise

    def _fail_exhausted_pending(self, *, max_attempts: int) -> int:
        error = _error_json(
            "RetryLimitExceeded",
            f"record exhausted the configured maximum of {max_attempts} attempts",
        )
        cursor = self.connection.execute(
            """
            UPDATE frames
            SET status='failed', last_error=?
            WHERE status='pending' AND attempts >= ?
            """,
            (error, max_attempts),
        )
        return cursor.rowcount

    def renew_lease(self, record: SpoolRecord) -> None:
        self._ensure_writable()
        cursor = self.connection.execute(
            """
            UPDATE frames
            SET locked_at_ns=?
            WHERE source_id=? AND sequence=? AND status='processing'
              AND worker_id=? AND lease_token=?
            """,
            (
                time.time_ns(),
                record.source_id,
                record.sequence,
                record.worker_id,
                record.lease_token,
            ),
        )
        if cursor.rowcount != 1:
            raise LeaseLostError(
                f"lease lost for source_id={record.source_id}, sequence={record.sequence}"
            )

    def recover_stale(
        self,
        *,
        lease_seconds: float,
        max_attempts: int,
    ) -> LeaseRecoverySummary:
        self._ensure_writable()
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        cutoff_ns = time.time_ns() - int(lease_seconds * 1_000_000_000)
        exhausted_error = _error_json(
            "RetryLimitExceeded",
            f"processing lease expired after reaching {max_attempts} attempts",
        )
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            failed = self.connection.execute(
                """
                UPDATE frames
                SET status='failed', worker_id=NULL, locked_at_ns=NULL,
                    lease_token=NULL, last_error=?
                WHERE status='processing' AND locked_at_ns < ? AND attempts >= ?
                """,
                (exhausted_error, cutoff_ns, max_attempts),
            ).rowcount
            requeued = self.connection.execute(
                """
                UPDATE frames
                SET status='pending', worker_id=NULL, locked_at_ns=NULL, lease_token=NULL
                WHERE status='processing' AND locked_at_ns < ? AND attempts < ?
                """,
                (cutoff_ns, max_attempts),
            ).rowcount
            self.connection.execute("COMMIT")
            return LeaseRecoverySummary(requeued=requeued, failed=failed)
        except Exception:
            if self.connection.in_transaction:
                self.connection.execute("ROLLBACK")
            raise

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
        self._ensure_writable()
        _validate_result_values(
            absolute_channel=absolute_channel,
            max_score_db=max_score_db,
            processing_ns=processing_ns,
            acquisition_to_detection_ns=acquisition_to_detection_ns,
        )
        completed_ns = time.time_ns()
        _validate_sqlite_integer("completed_ns", completed_ns)
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            updated = self.connection.execute(
                """
                UPDATE frames
                SET status='done', worker_id=NULL, locked_at_ns=NULL,
                    lease_token=NULL, last_error=NULL
                WHERE source_id=? AND sequence=? AND status='processing'
                  AND worker_id=? AND lease_token=?
                """,
                (
                    record.source_id,
                    record.sequence,
                    record.worker_id,
                    record.lease_token,
                ),
            )
            if updated.rowcount != 1:
                raise LeaseLostError(
                    f"lease lost for source_id={record.source_id}, sequence={record.sequence}"
                )
            self.connection.execute(
                """
                INSERT INTO results(
                    source_id, sequence, detected, absolute_channel, max_score_db,
                    processing_ns, acquisition_to_detection_ns, completed_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_id, sequence) DO UPDATE SET
                    detected=excluded.detected,
                    absolute_channel=excluded.absolute_channel,
                    max_score_db=excluded.max_score_db,
                    processing_ns=excluded.processing_ns,
                    acquisition_to_detection_ns=excluded.acquisition_to_detection_ns,
                    completed_ns=excluded.completed_ns
                """,
                (
                    record.source_id,
                    record.sequence,
                    int(detected),
                    absolute_channel,
                    max_score_db,
                    processing_ns,
                    acquisition_to_detection_ns,
                    completed_ns,
                ),
            )
            self.connection.execute("COMMIT")
        except Exception:
            if self.connection.in_transaction:
                self.connection.execute("ROLLBACK")
            raise

    def fail(
        self,
        record: SpoolRecord,
        error: BaseException,
        *,
        max_attempts: int,
        retryable: bool,
    ) -> str:
        self._ensure_writable()
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        next_status = "pending" if retryable and record.attempts < max_attempts else "failed"
        cursor = self.connection.execute(
            """
            UPDATE frames
            SET status=?, worker_id=NULL, locked_at_ns=NULL, lease_token=NULL,
                last_error=?
            WHERE source_id=? AND sequence=? AND status='processing'
              AND worker_id=? AND lease_token=?
            """,
            (
                next_status,
                _error_json(type(error).__name__, str(error)),
                record.source_id,
                record.sequence,
                record.worker_id,
                record.lease_token,
            ),
        )
        if cursor.rowcount != 1:
            raise LeaseLostError(
                f"lease lost for source_id={record.source_id}, sequence={record.sequence}"
            )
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
            oldest_age = max(
                0.0,
                (time.time_ns() - int(oldest_received)) / 1_000_000_000,
            )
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
        self._ensure_writable()
        self.connection.execute("PRAGMA wal_checkpoint(PASSIVE)")

    def prune_done(self, *, older_than_seconds: float) -> int:
        self._ensure_writable()
        if older_than_seconds < 0:
            raise ValueError("older_than_seconds must be nonnegative")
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

    def _ensure_writable(self) -> None:
        if self.read_only:
            raise SpoolConfigurationError("operation requires a writable spool connection")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()


def _validate_uint32(name: str, value: int) -> None:
    if not 0 <= value <= _MAX_SOURCE_ID:
        raise ValueError(f"{name} must be in [0, {_MAX_SOURCE_ID}], got {value}")


def _validate_sqlite_integer(name: str, value: int) -> None:
    if not 0 <= value <= SIGNED_INT64_MAX:
        raise ValueError(
            f"{name} must be in [0, {SIGNED_INT64_MAX}] for SQLite INTEGER storage, got {value}"
        )


def _validate_result_values(
    *,
    absolute_channel: int,
    max_score_db: float,
    processing_ns: int,
    acquisition_to_detection_ns: int,
) -> None:
    if absolute_channel < 0:
        raise ValueError("absolute_channel must be nonnegative")
    if not math.isfinite(max_score_db):
        raise ValueError("max_score_db must be finite")
    if processing_ns < 0 or acquisition_to_detection_ns < 0:
        raise ValueError("processing latency values must be nonnegative")


def _error_json(error_type: str, message: str) -> str:
    return json.dumps({"type": error_type, "message": message}, sort_keys=True)
