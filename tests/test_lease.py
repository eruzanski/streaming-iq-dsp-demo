from __future__ import annotations

import time
from pathlib import Path

from iq_streaming_demo.lease import LeaseRenewer
from iq_streaming_demo.spool import DurableSpool


def test_heartbeat_renews_active_lease(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path) as spool:
        spool.insert(
            source_id=1,
            sequence=1,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=1,
            received_ns=1,
        )
        record = spool.claim_next("worker-a", max_attempts=3)
        assert record is not None
        initial = int(
            spool.connection.execute(
                "SELECT locked_at_ns FROM frames WHERE source_id=1 AND sequence=1"
            ).fetchone()[0]
        )

        with LeaseRenewer(path, interval_seconds=0.01) as renewer:
            renewer.track(record)
            deadline = time.monotonic() + 2.0
            renewed = initial
            while time.monotonic() < deadline and renewed <= initial:
                renewed = int(
                    spool.connection.execute(
                        "SELECT locked_at_ns FROM frames WHERE source_id=1 AND sequence=1"
                    ).fetchone()[0]
                )
                if renewed <= initial:
                    time.sleep(0.005)
            assert renewed > initial
            renewer.clear(record)

        spool.renew_lease(record)
