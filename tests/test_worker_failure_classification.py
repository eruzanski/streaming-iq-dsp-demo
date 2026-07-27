from __future__ import annotations

import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from iq_streaming_demo.spool import DurableSpool
from iq_streaming_demo.worker import INFRASTRUCTURE_FAILURE_EXIT_CODE


@pytest.mark.integration
def test_malformed_record_is_dead_lettered_without_crashing_worker(tmp_path: Path) -> None:
    db = tmp_path / "bad-frame.db"
    with DurableSpool(db) as spool:
        spool.insert(
            source_id=1,
            sequence=1,
            topic="iq.raw",
            raw_frame=b"not-a-frame",
            acquisition_ns=1,
            received_ns=1,
        )

    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "iq_streaming_demo.worker",
            "--db",
            str(db),
            "--metrics-port",
            "-1",
            "--idle-exit-seconds",
            "0.2",
            "--status-interval-seconds",
            "0.05",
            "--lease-seconds",
            "0.1",
        ],
        check=False,
        timeout=5,
    )
    assert completed.returncode == 0

    with DurableSpool.open_read_only(db) as spool:
        summary = spool.summary()
        assert summary.failed == 1
        assert summary.results == 0
        assert summary.processing == 0


@pytest.mark.integration
def test_schema_infrastructure_failure_exits_nonzero(tmp_path: Path) -> None:
    db = tmp_path / "future-schema.db"
    connection = sqlite3.connect(db)
    connection.execute("PRAGMA user_version=999")
    connection.close()

    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "iq_streaming_demo.worker",
            "--db",
            str(db),
            "--metrics-port",
            "-1",
        ],
        check=False,
        timeout=5,
    )
    assert completed.returncode == INFRASTRUCTURE_FAILURE_EXIT_CODE
