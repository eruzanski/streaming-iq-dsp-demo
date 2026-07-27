from __future__ import annotations

import socket
import subprocess
import sys
from pathlib import Path

import pytest

from iq_streaming_demo.readiness import wait_for_http_ready
from iq_streaming_demo.spool import DurableSpool


@pytest.mark.integration
def test_fault_injection_rejects_corruption_and_deduplicates(tmp_path: Path) -> None:
    db = tmp_path / "faults.db"
    endpoint = f"tcp://127.0.0.1:{_free_port()}"
    capture_health_port = _free_port()
    worker_health_port = _free_port()

    capture = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "iq_streaming_demo.capture",
            "--connect",
            endpoint,
            "--db",
            str(db),
            "--metrics-host",
            "127.0.0.1",
            "--metrics-port",
            str(capture_health_port),
            "--idle-exit-seconds",
            "1.5",
            "--status-interval-seconds",
            "0.25",
        ]
    )
    worker: subprocess.Popen[bytes] | None = None

    try:
        wait_for_http_ready(
            url=f"http://127.0.0.1:{capture_health_port}/readyz",
            process=capture,
            timeout_seconds=5.0,
        )
        worker = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "iq_streaming_demo.worker",
                "--db",
                str(db),
                "--metrics-host",
                "127.0.0.1",
                "--metrics-port",
                str(worker_health_port),
                "--idle-exit-seconds",
                "2.5",
                "--lease-seconds",
                "0.25",
                "--status-interval-seconds",
                "0.25",
            ]
        )
        wait_for_http_ready(
            url=f"http://127.0.0.1:{worker_health_port}/readyz",
            process=worker,
            timeout_seconds=5.0,
        )
        published = subprocess.run(
            [
                sys.executable,
                "-m",
                "iq_streaming_demo.publisher",
                "--bind",
                endpoint,
                "--frames",
                "60",
                "--rate",
                "300",
                "--subscriber-wait-seconds",
                "5",
                "--drop-every",
                "17",
                "--duplicate-every",
                "19",
                "--corrupt-every",
                "23",
            ],
            check=False,
            timeout=10,
        )
        assert published.returncode == 0
        assert capture.wait(timeout=10) == 0
        assert worker.wait(timeout=10) == 0
    finally:
        processes = [capture]
        if worker is not None:
            processes.append(worker)
        for process in processes:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=3)

    with DurableSpool.open_read_only(db) as spool:
        summary = spool.summary()
        # 60 logical sequences - 3 intentional drops - 2 corrupt frames.
        # Three additional duplicate sends are collapsed by the primary key.
        assert summary.total_frames == 55
        assert summary.results == 55
        assert summary.failed == 0


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as candidate:
        candidate.bind(("127.0.0.1", 0))
        return int(candidate.getsockname()[1])
