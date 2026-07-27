from __future__ import annotations

import json
from pathlib import Path

from iq_streaming_demo.benchmark import main


def test_benchmark_creates_output_parent_directory(tmp_path: Path) -> None:
    output = tmp_path / "nested" / "results" / "benchmark.json"
    assert (
        main(
            [
                "--frames",
                "10",
                "--warmup-frames",
                "2",
                "--channels",
                "2",
                "--samples",
                "64",
                "--output",
                str(output),
            ]
        )
        == 0
    )
    payload = json.loads(output.read_text())
    assert payload["input"]["frames"] == 10
