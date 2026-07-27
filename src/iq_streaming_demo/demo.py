from __future__ import annotations

import argparse
import math
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

from .inspect_db import main as inspect_main
from .readiness import wait_for_http_ready


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the local three-process I/Q demonstration.")
    parser.add_argument("--db", type=Path)
    parser.add_argument("--frames", type=int, default=200)
    parser.add_argument("--rate", type=float, default=300.0)
    parser.add_argument("--channels", type=int, default=8)
    parser.add_argument("--samples", type=int, default=256)
    parser.add_argument("--event-every", type=int, default=20)
    parser.add_argument("--keep-db", action="store_true")
    parser.add_argument("--readiness-timeout-seconds", type=float, default=10.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _validate_args(args)
    temporary_directory: tempfile.TemporaryDirectory[str] | None = None
    if args.db is None and not args.keep_db:
        temporary_directory = tempfile.TemporaryDirectory(prefix="iq-demo-")
        db_path = Path(temporary_directory.name) / "demo.db"
    else:
        db_path = args.db or Path("demo.db")
        for suffix in ("", "-wal", "-shm"):
            Path(f"{db_path}{suffix}").unlink(missing_ok=True)

    endpoint = f"tcp://127.0.0.1:{_free_port()}"
    capture_health_port = _free_port()
    worker_health_port = _free_port()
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
            "--metrics-host",
            "127.0.0.1",
            "--metrics-port",
            str(capture_health_port),
            "--idle-exit-seconds",
            "3",
            "--status-interval-seconds",
            "1",
        ]
    )
    worker: subprocess.Popen[bytes] | None = None

    try:
        wait_for_http_ready(
            url=f"http://127.0.0.1:{capture_health_port}/readyz",
            process=capture,
            timeout_seconds=args.readiness_timeout_seconds,
        )
        worker = subprocess.Popen(
            [
                python,
                "-m",
                "iq_streaming_demo.worker",
                "--db",
                str(db_path),
                "--metrics-host",
                "127.0.0.1",
                "--metrics-port",
                str(worker_health_port),
                "--idle-exit-seconds",
                "5",
                "--lease-seconds",
                "1",
                "--status-interval-seconds",
                "1",
            ]
        )
        wait_for_http_ready(
            url=f"http://127.0.0.1:{worker_health_port}/readyz",
            process=worker,
            timeout_seconds=args.readiness_timeout_seconds,
        )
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
                "--subscriber-wait-seconds",
                str(args.readiness_timeout_seconds),
            ],
            check=False,
            timeout=args.readiness_timeout_seconds + 15,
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
        expected_alerts = _expected_event_count(args.frames, args.event_every)
        return inspect_main(
            [
                "--db",
                str(db_path),
                "--expect-total",
                str(args.frames),
                "--expect-results",
                str(args.frames),
                "--expect-alerts",
                str(expected_alerts),
                "--no-failures",
                "--integrity-check",
            ]
        )
    finally:
        processes = [capture]
        if worker is not None:
            processes.append(worker)
        for process in processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
        if temporary_directory is not None and not args.keep_db:
            temporary_directory.cleanup()


def _validate_args(args: argparse.Namespace) -> None:
    if min(args.frames, args.channels, args.samples) <= 0:
        raise SystemExit("frames, channels, and samples must be positive")
    if not math.isfinite(args.rate) or args.rate < 0:
        raise SystemExit("rate must be finite and nonnegative")
    if args.event_every < 0:
        raise SystemExit("event-every must be nonnegative")
    if not math.isfinite(args.readiness_timeout_seconds) or args.readiness_timeout_seconds <= 0:
        raise SystemExit("readiness timeout must be finite and positive")


def _expected_event_count(frames: int, event_every: int) -> int:
    if event_every <= 0:
        return 0
    return ((frames - 1) // event_every) + 1


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as candidate:
        candidate.bind(("127.0.0.1", 0))
        return int(candidate.getsockname()[1])


if __name__ == "__main__":
    raise SystemExit(main())
