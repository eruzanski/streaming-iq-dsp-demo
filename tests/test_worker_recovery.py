from __future__ import annotations

import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pytest

from iq_streaming_demo.frame import encode_frame
from iq_streaming_demo.spool import DurableSpool
from iq_streaming_demo.worker import SIMULATED_CRASH_EXIT_CODE


@pytest.mark.integration
def test_replacement_worker_recovers_crashed_lease(tmp_path: Path) -> None:
    db = tmp_path / "recovery.db"
    with DurableSpool(db) as spool:
        for sequence in range(3):
            raw = encode_frame(
                np.ones((4, 128), dtype=np.complex64),
                source_id=1,
                sequence=sequence,
                acquisition_ns=time.time_ns(),
                sample_rate_hz=20_000,
            )
            spool.insert(
                source_id=1,
                sequence=sequence,
                topic="iq.raw",
                raw_frame=raw,
                acquisition_ns=time.time_ns(),
                received_ns=time.time_ns(),
            )

    crashed = subprocess.run(
        [
            sys.executable,
            "-m",
            "iq_streaming_demo.worker",
            "--db",
            str(db),
            "--metrics-port",
            "-1",
            "--lease-seconds",
            "0.05",
            "--simulate-crash-after-claim",
            "1",
        ],
        check=False,
    )
    assert crashed.returncode == SIMULATED_CRASH_EXIT_CODE

    connection = sqlite3.connect(db)
    connection.execute("UPDATE frames SET locked_at_ns=0 WHERE status='processing'")
    connection.commit()
    connection.close()

    replacement = subprocess.run(
        [
            sys.executable,
            "-m",
            "iq_streaming_demo.worker",
            "--db",
            str(db),
            "--metrics-port",
            "-1",
            "--lease-seconds",
            "0.05",
            "--idle-exit-seconds",
            "0.3",
            "--status-interval-seconds",
            "0.1",
        ],
        check=False,
        timeout=10,
    )
    assert replacement.returncode == 0

    with DurableSpool(db, synchronous="NORMAL") as spool:
        summary = spool.summary()
        assert summary.total_frames == 3
        assert summary.done == 3
        assert summary.results == 3
        assert summary.processing == 0
