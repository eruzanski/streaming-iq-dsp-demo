from __future__ import annotations

import argparse
import logging
import math
import time

import zmq

from .frame import FrameError, decode_frame
from .health import HealthMetricsServer, ServiceHealth
from .logging_utils import configure_logging, log_event
from .metrics import CaptureMetrics
from .spool import DurableSpool
from .stop import StopFlag

LOGGER = logging.getLogger("iq.capture")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate and durably spool ZeroMQ I/Q frames.")
    parser.add_argument("--connect", default="tcp://127.0.0.1:5555")
    parser.add_argument("--topic", default="iq.raw")
    parser.add_argument("--db", default="demo.db")
    parser.add_argument("--synchronous", default="FULL")
    parser.add_argument("--receive-high-water-mark", type=int, default=10_000)
    parser.add_argument("--poll-timeout-ms", type=int, default=100)
    parser.add_argument("--max-frame-bytes", type=int, default=64 * 1024 * 1024)
    parser.add_argument("--max-spool-bytes", type=int, default=1024 * 1024 * 1024)
    parser.add_argument("--metrics-host", default="0.0.0.0")
    parser.add_argument("--metrics-port", type=int, default=8000)
    parser.add_argument("--status-interval-seconds", type=float, default=5.0)
    parser.add_argument("--idle-exit-seconds", type=float, default=0.0)
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    _validate_args(args)
    expected_topic = args.topic.encode("utf-8")

    metrics = CaptureMetrics.create()
    health = ServiceHealth()
    server = HealthMetricsServer(
        host=args.metrics_host,
        port=args.metrics_port,
        health=health,
        registry=metrics.registry,
    )
    stop = StopFlag()
    stop.install()
    context = zmq.Context()
    socket = context.socket(zmq.SUB)
    socket.setsockopt(zmq.SUBSCRIBE, expected_topic)
    socket.setsockopt(zmq.RCVHWM, args.receive_high_water_mark)
    socket.setsockopt(zmq.MAXMSGSIZE, max(args.max_frame_bytes, len(expected_topic)))
    socket.setsockopt(zmq.LINGER, 0)
    socket.connect(args.connect)
    poller = zmq.Poller()
    poller.register(socket, zmq.POLLIN)
    highest_sequence: dict[int, int] = {}
    received = inserted = invalid = duplicates = gaps = out_of_order = unexpected_topics = 0
    last_activity = time.monotonic()
    last_status = 0.0
    exit_code = 0

    try:
        with DurableSpool(args.db, synchronous=args.synchronous) as spool:
            health.set_ready(True, service="capture", db=args.db, endpoint=args.connect)
            log_event(
                LOGGER,
                "capture_started",
                connect=args.connect,
                topic=args.topic,
                db=args.db,
                metrics_port=server.actual_port,
                receive_high_water_mark=args.receive_high_water_mark,
                max_frame_bytes=args.max_frame_bytes,
            )
            while not stop.is_set():
                events = dict(poller.poll(args.poll_timeout_ms))
                now_monotonic = time.monotonic()

                if socket in events:
                    parts = socket.recv_multipart()
                    last_activity = now_monotonic
                    received += 1
                    metrics.received.inc()
                    received_ns = time.time_ns()
                    if len(parts) != 2:
                        invalid += 1
                        metrics.invalid.inc()
                        log_event(LOGGER, "invalid_envelope", part_count=len(parts))
                        continue
                    topic_bytes, raw = parts
                    if topic_bytes != expected_topic:
                        unexpected_topics += 1
                        invalid += 1
                        metrics.unexpected_topics.inc()
                        metrics.invalid.inc()
                        log_event(
                            LOGGER,
                            "unexpected_topic",
                            expected_topic=args.topic,
                            received_topic=topic_bytes.decode("utf-8", errors="replace"),
                        )
                        continue
                    if len(raw) > args.max_frame_bytes:
                        invalid += 1
                        metrics.invalid.inc()
                        log_event(
                            LOGGER,
                            "oversized_frame",
                            bytes=len(raw),
                            max_frame_bytes=args.max_frame_bytes,
                        )
                        continue
                    try:
                        frame = decode_frame(raw)
                    except FrameError as error:
                        invalid += 1
                        metrics.invalid.inc()
                        log_event(
                            LOGGER,
                            "invalid_frame",
                            error=str(error),
                            bytes=len(raw),
                        )
                        continue
                    source_id = frame.header.source_id
                    sequence = frame.header.sequence
                    previous = highest_sequence.get(source_id)
                    if previous is not None:
                        if sequence > previous + 1:
                            missing = sequence - previous - 1
                            gaps += missing
                            metrics.sequence_gaps.inc(missing)
                            log_event(
                                LOGGER,
                                "sequence_gap",
                                source_id=source_id,
                                previous_sequence=previous,
                                current_sequence=sequence,
                                missing=missing,
                            )
                        elif sequence <= previous:
                            out_of_order += 1
                            metrics.out_of_order.inc()
                    highest_sequence[source_id] = (
                        sequence if previous is None else max(sequence, previous)
                    )
                    started_ns = time.perf_counter_ns()
                    was_inserted = spool.insert(
                        source_id=source_id,
                        sequence=sequence,
                        topic=args.topic,
                        raw_frame=raw,
                        acquisition_ns=frame.header.acquisition_ns,
                        received_ns=received_ns,
                    )
                    metrics.spool_write_seconds.observe(
                        (time.perf_counter_ns() - started_ns) / 1_000_000_000
                    )
                    if was_inserted:
                        inserted += 1
                        metrics.inserted.inc()
                    else:
                        duplicates += 1
                        metrics.duplicates.inc()
                        log_event(
                            LOGGER,
                            "duplicate_frame",
                            source_id=source_id,
                            sequence=sequence,
                        )

                if now_monotonic - last_status >= args.status_interval_seconds:
                    summary = spool.summary()
                    metrics.spool_pending.set(summary.pending + summary.processing)
                    metrics.spool_oldest_seconds.set(summary.oldest_pending_age_seconds)
                    metrics.spool_bytes.set(summary.disk_usage_bytes)
                    health.set_ready(
                        summary.disk_usage_bytes <= args.max_spool_bytes,
                        spool_bytes=summary.disk_usage_bytes,
                        spool_limit_bytes=args.max_spool_bytes,
                    )
                    log_event(
                        LOGGER,
                        "capture_status",
                        received=received,
                        inserted=inserted,
                        invalid=invalid,
                        unexpected_topics=unexpected_topics,
                        duplicates=duplicates,
                        gaps=gaps,
                        out_of_order=out_of_order,
                        spool=summary.as_dict(),
                    )
                    last_status = now_monotonic
                    if summary.disk_usage_bytes > args.max_spool_bytes:
                        log_event(
                            LOGGER,
                            "spool_limit_exceeded",
                            spool_bytes=summary.disk_usage_bytes,
                            limit_bytes=args.max_spool_bytes,
                        )
                        exit_code = 2
                        break

                if (
                    args.idle_exit_seconds > 0
                    and now_monotonic - last_activity >= args.idle_exit_seconds
                ):
                    break

            summary = spool.summary()
            log_event(
                LOGGER,
                "capture_complete",
                received=received,
                inserted=inserted,
                invalid=invalid,
                unexpected_topics=unexpected_topics,
                duplicates=duplicates,
                gaps=gaps,
                out_of_order=out_of_order,
                spool=summary.as_dict(),
            )
    finally:
        health.set_ready(False)
        health.set_live(False)
        socket.close(linger=0)
        context.term()
        server.close()
    return exit_code


def _validate_args(args: argparse.Namespace) -> None:
    if args.receive_high_water_mark <= 0 or args.max_frame_bytes <= 0:
        raise SystemExit("high-water mark and maximum frame bytes must be positive")
    if args.max_spool_bytes <= 0:
        raise SystemExit("maximum spool bytes must be positive")
    if args.poll_timeout_ms <= 0:
        raise SystemExit("poll timeout must be positive")
    for name, value in {
        "status_interval_seconds": args.status_interval_seconds,
        "idle_exit_seconds": args.idle_exit_seconds,
    }.items():
        if not math.isfinite(value):
            raise SystemExit(f"{name.replace('_', ' ')} must be finite")
    if args.status_interval_seconds <= 0:
        raise SystemExit("status interval must be positive")
    if args.idle_exit_seconds < 0:
        raise SystemExit("idle exit seconds must be nonnegative")
    if not args.topic:
        raise SystemExit("topic must not be empty")


if __name__ == "__main__":
    raise SystemExit(main())
