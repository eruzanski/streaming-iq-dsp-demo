from __future__ import annotations

import argparse
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from .inspect_db import main as inspect_main


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the local three-process I/Q demonstration.")
    parser.add_argument("--db", type=Path)
    parser.add_argument("--frames", type=int, default=200)
    parser.add_argument("--rate", type=float, default=300.0)
    parser.add_argument("--channels", type=int, default=8)
    parser.add_argument("--samples", type=int, default=256)
    parser.add_argument("--event-every", type=int, default=20)
    parser.add_argument("--keep-db", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    temporary_directory: tempfile.TemporaryDirectory[str] | None = None
    if args.db is None and not args.keep_db:
        temporary_directory = tempfile.TemporaryDirectory(prefix="iq-demo-")
        db_path = Path(temporary_directory.name) / "demo.db"
    else:
        db_path = args.db or Path("demo.db")
        for suffix in ("", "-wal", "-shm"):
            Path(f"{db_path}{suffix}").unlink(missing_ok=True)

    endpoint = f"tcp://127.0.0.1:{_free_port()}"
    python = sys.executable
    capture = subprocess.Popen(
        [
            python,
            "-m",
            "iq_streaming_demo.capture",
            "--connect",
            endpoint,
            "--topic",
            "iq.raw",
            "--db",
            str(db_path),
            "--metrics-port",
            "-1",
            "--idle-exit-seconds",
            "3",
            "--status-interval-seconds",
            "1",
        ]
    )
    worker = subprocess.Popen(
        [
            python,
            "-m",
            "iq_streaming_demo.worker",
            "--db",
            str(db_path),
            "--metrics-port",
            "-1",
            "--idle-exit-seconds",
            "5",
            "--lease-seconds",
            "1",
            "--status-interval-seconds",
            "1",
        ]
    )

    try:
        time.sleep(0.5)
        publisher = subprocess.run(
            [
                python,
                "-m",
                "iq_streaming_demo.publisher",
                "--bind",
                endpoint,
                "--topic",
                "iq.raw",
                "--frames",
                str(args.frames),
                "--rate",
                str(args.rate),
                "--channels",
                str(args.channels),
                "--samples",
                str(args.samples),
                "--event-every",
                str(args.event_every),
                "--startup-delay-seconds",
                "0.75",
            ],
            check=False,
        )
        capture_code = capture.wait(timeout=15)
        worker_code = worker.wait(timeout=20)
        if publisher.returncode or capture_code or worker_code:
            print(
                "process failure: "
                f"publisher={publisher.returncode}, capture={capture_code}, worker={worker_code}",
                file=sys.stderr,
            )
            return 1

        minimum_alerts = max(1, args.frames // max(args.event_every, 1) - 2)
        return inspect_main(
            [
                "--db",
                str(db_path),
                "--expect-total",
                str(args.frames),
                "--expect-results",
                str(args.frames),
                "--min-alerts",
                str(minimum_alerts),
                "--no-failures",
                "--integrity-check",
            ]
        )
    finally:
        for process in (capture, worker):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
        if temporary_directory is not None and not args.keep_db:
            temporary_directory.cleanup()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as candidate:
        candidate.bind(("127.0.0.1", 0))
        return int(candidate.getsockname()[1])


if __name__ == "__main__":
    raise SystemExit(main())
