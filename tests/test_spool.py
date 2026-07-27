from __future__ import annotations

import time
from pathlib import Path

from iq_streaming_demo.spool import DurableSpool


def test_spool_is_idempotent_and_completes_transactionally(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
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
        record = spool.claim_next("worker-a")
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


def test_stale_processing_lease_is_recovered(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
        spool.insert(
            source_id=1,
            sequence=2,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=3,
            received_ns=time.time_ns(),
        )
        assert spool.claim_next("dead-worker") is not None
        time.sleep(0.02)
        assert spool.reset_stale(lease_seconds=0.001) == 1
        recovered = spool.claim_next("replacement")
        assert recovered is not None
        assert recovered.attempts == 2
