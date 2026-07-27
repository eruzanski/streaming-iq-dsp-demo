from __future__ import annotations

import socket
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
import zmq

from iq_streaming_demo.frame import encode_frame
from iq_streaming_demo.publisher import _wait_for_exact_subscription
from iq_streaming_demo.readiness import wait_for_http_ready
from iq_streaming_demo.spool import DurableSpool


@pytest.mark.integration
def test_capture_rejects_topic_that_only_matches_subscription_prefix(tmp_path: Path) -> None:
    db = tmp_path / "topic.db"
    endpoint = f"tcp://127.0.0.1:{_free_port()}"
    health_port = _free_port()
    context = zmq.Context()
    publisher = context.socket(zmq.XPUB)
    publisher.setsockopt(zmq.XPUB_VERBOSE, 1)
    publisher.setsockopt(zmq.LINGER, 0)
    publisher.bind(endpoint)

    capture = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "iq_streaming_demo.capture",
            "--connect",
            endpoint,
            "--topic",
            "iq.raw",
            "--db",
            str(db),
            "--metrics-host",
            "127.0.0.1",
            "--metrics-port",
            str(health_port),
            "--idle-exit-seconds",
            "0.5",
            "--status-interval-seconds",
            "0.1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )

    try:
        wait_for_http_ready(
            url=f"http://127.0.0.1:{health_port}/readyz",
            process=capture,
            timeout_seconds=5.0,
        )
        _wait_for_exact_subscription(
            socket=publisher,
            topic=b"iq.raw",
            timeout_seconds=5.0,
        )
        raw = encode_frame(
            np.ones((2, 16), dtype=np.complex64),
            source_id=1,
            sequence=1,
            acquisition_ns=1,
            sample_rate_hz=10_000,
        )
        publisher.send_multipart([b"iq.raw.extra", raw])
        stdout, _ = capture.communicate(timeout=5.0)
        assert capture.returncode == 0
        assert b'"event":"unexpected_topic"' in stdout
    finally:
        if capture.poll() is None:
            capture.terminate()
            capture.wait(timeout=3)
        publisher.close(linger=0)
        context.term()

    with DurableSpool.open_read_only(db) as spool:
        assert spool.summary().total_frames == 0


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as candidate:
        candidate.bind(("127.0.0.1", 0))
        return int(candidate.getsockname()[1])
