from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from iq_streaming_demo.frame import SIGNED_INT64_MAX
from iq_streaming_demo.spool import (
    SCHEMA_VERSION,
    DurableSpool,
    LeaseLostError,
)


def test_spool_is_idempotent_and_completes_transactionally(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
        assert spool.schema_version == SCHEMA_VERSION
        assert spool.journal_mode == "wal"
        assert spool.insert(
            source_id=1,
            sequence=2,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=3,
            received_ns=4,
        )
        assert not spool.insert(
            source_id=1,
            sequence=2,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=3,
            received_ns=4,
        )
        record = spool.claim_next("worker-a", max_attempts=3)
        assert record is not None
        spool.complete(
            record,
            detected=True,
            absolute_channel=9,
            max_score_db=20.0,
            processing_ns=100,
            acquisition_to_detection_ns=200,
        )
        summary = spool.summary()
        assert summary.done == 1
        assert summary.results == 1
        assert summary.alerts == 1


def test_unversioned_database_is_migrated_transactionally(tmp_path: Path) -> None:
    path = tmp_path / "legacy.db"
    connection = sqlite3.connect(path)
    connection.executescript(
        """
        CREATE TABLE frames (
            source_id INTEGER NOT NULL,
            sequence INTEGER NOT NULL,
            topic TEXT NOT NULL,
            raw_frame BLOB NOT NULL,
            acquisition_ns INTEGER NOT NULL,
            received_ns INTEGER NOT NULL,
            status TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            worker_id TEXT,
            locked_at_ns INTEGER,
            last_error TEXT,
            PRIMARY KEY (source_id, sequence)
        );
        CREATE INDEX idx_frames_status_received ON frames(status, received_ns);
        CREATE TABLE results (
            source_id INTEGER NOT NULL,
            sequence INTEGER NOT NULL,
            detected INTEGER NOT NULL,
            absolute_channel INTEGER NOT NULL,
            max_score_db REAL NOT NULL,
            processing_ns INTEGER NOT NULL,
            acquisition_to_detection_ns INTEGER NOT NULL,
            completed_ns INTEGER NOT NULL,
            PRIMARY KEY (source_id, sequence),
            FOREIGN KEY (source_id, sequence)
                REFERENCES frames(source_id, sequence) ON DELETE CASCADE
        );
        INSERT INTO frames VALUES (
            1, 2, 'iq.raw', X'616263', 3, 4,
            'processing', 1, 'dead-worker', 1, NULL
        );
        """
    )
    connection.commit()
    connection.close()

    with DurableSpool(path) as spool:
        assert spool.schema_version == SCHEMA_VERSION
        columns = {
            row[1] for row in spool.connection.execute("PRAGMA table_info(frames)").fetchall()
        }
        assert "lease_token" in columns
        status, worker_id, locked_at_ns, lease_token = spool.connection.execute(
            "SELECT status, worker_id, locked_at_ns, lease_token FROM frames"
        ).fetchone()
        assert (status, worker_id, locked_at_ns, lease_token) == (
            "pending",
            None,
            None,
            None,
        )
        assert spool.integrity_check() == "ok"


def test_claim_specific_fencing_rejects_a_stale_worker(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
        spool.insert(
            source_id=1,
            sequence=2,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=3,
            received_ns=4,
        )
        stale = spool.claim_next("worker-a", max_attempts=3)
        assert stale is not None
        spool.connection.execute(
            "UPDATE frames SET locked_at_ns=0 WHERE source_id=1 AND sequence=2"
        )
        recovery = spool.recover_stale(lease_seconds=0.001, max_attempts=3)
        assert recovery.requeued == 1
        replacement = spool.claim_next("worker-b", max_attempts=3)
        assert replacement is not None
        assert replacement.lease_token != stale.lease_token

        with pytest.raises(LeaseLostError):
            spool.complete(
                stale,
                detected=False,
                absolute_channel=0,
                max_score_db=0.0,
                processing_ns=1,
                acquisition_to_detection_ns=1,
            )

        spool.complete(
            replacement,
            detected=False,
            absolute_channel=0,
            max_score_db=0.0,
            processing_ns=1,
            acquisition_to_detection_ns=1,
        )
        assert spool.summary().done == 1


def test_expired_lease_at_retry_limit_is_failed(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
        spool.insert(
            source_id=1,
            sequence=2,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=3,
            received_ns=4,
        )
        assert spool.claim_next("worker-a", max_attempts=1) is not None
        spool.connection.execute(
            "UPDATE frames SET locked_at_ns=0 WHERE source_id=1 AND sequence=2"
        )
        recovery = spool.recover_stale(lease_seconds=0.001, max_attempts=1)
        assert recovery.failed == 1
        assert recovery.requeued == 0
        assert spool.summary().failed == 1


def test_spool_accepts_signed_64_bit_boundary(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
        assert spool.insert(
            source_id=1,
            sequence=SIGNED_INT64_MAX,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=SIGNED_INT64_MAX,
            received_ns=SIGNED_INT64_MAX,
        )
        with pytest.raises(ValueError, match="SQLite INTEGER storage"):
            spool.insert(
                source_id=1,
                sequence=SIGNED_INT64_MAX + 1,
                topic="iq.raw",
                raw_frame=b"abc",
                acquisition_ns=1,
                received_ns=1,
            )


def test_spool_rejects_nonfinite_results(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
        spool.insert(
            source_id=1,
            sequence=2,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=3,
            received_ns=4,
        )
        record = spool.claim_next("worker-a", max_attempts=3)
        assert record is not None
        with pytest.raises(ValueError, match="max_score_db must be finite"):
            spool.complete(
                record,
                detected=False,
                absolute_channel=0,
                max_score_db=float("inf"),
                processing_ns=1,
                acquisition_to_detection_ns=1,
            )
