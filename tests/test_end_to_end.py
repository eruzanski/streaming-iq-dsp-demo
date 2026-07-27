from __future__ import annotations

import pytest

from iq_streaming_demo.demo import main


@pytest.mark.integration
def test_local_three_process_demo(tmp_path) -> None:
    db = tmp_path / "end-to-end.db"
    assert (
        main(
            [
                "--db",
                str(db),
                "--frames",
                "40",
                "--rate",
                "200",
                "--channels",
                "4",
                "--samples",
                "128",
                "--event-every",
                "10",
            ]
        )
        == 0
    )
