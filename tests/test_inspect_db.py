from __future__ import annotations

from pathlib import Path

import pytest

from iq_streaming_demo.inspect_db import main as inspect_main
from iq_streaming_demo.spool import DurableSpool, SpoolConfigurationError


def test_inspector_fails_without_creating_missing_database(tmp_path: Path) -> None:
    missing = tmp_path / "missing.db"
    with pytest.raises(SystemExit) as error:
        inspect_main(["--db", str(missing)])
    assert error.value.code == 2
    assert not missing.exists()


def test_read_only_spool_rejects_mutation(tmp_path: Path) -> None:
    path = tmp_path / "spool.db"
    with DurableSpool(path):
        pass

    with (
        DurableSpool.open_read_only(path) as spool,
        pytest.raises(SpoolConfigurationError, match="writable"),
    ):
        spool.insert(
            source_id=1,
            sequence=1,
            topic="iq.raw",
            raw_frame=b"abc",
            acquisition_ns=1,
            received_ns=1,
        )
