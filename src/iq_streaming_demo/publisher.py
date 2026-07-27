from __future__ import annotations

import argparse
import logging
import math
import time

import numpy as np
import zmq

from .frame import FLAG_SYNTHETIC_EVENT, corrupt_payload, encode_frame
from .logging_utils import configure_logging, log_event
from .synthetic import generate_iq

LOGGER = logging.getLogger("iq.publisher")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish synthetic topic-framed binary I/Q data.")
    parser.add_argument("--bind", default="tcp://127.0.0.1:5555")
    parser.add_argument("--topic", default="iq.raw")
    parser.add_argument("--frames", type=int, default=200)
    parser.add_argument("--rate", type=float, default=200.0, help="frames per second")
    parser.add_argument("--channels", type=int, default=8)
    parser.add_argument("--channel-start", type=int, default=0)
    parser.add_argument("--samples", type=int, default=256)
    parser.add_argument("--sample-rate-hz", type=int, default=20_000)
    parser.add_argument("--event-every", type=int, default=20)
    parser.add_argument("--event-frequency-hz", type=float, default=2_000.0)
    parser.add_argument("--event-amplitude", type=float, default=6.0)
    parser.add_argument("--noise-std", type=float, default=1.0)
    parser.add_argument("--source-id", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--subscriber-wait-seconds",
        type=float,
        default=10.0,
        help="maximum time to wait for the configured subscription before publishing",
    )
    parser.add_argument("--send-high-water-mark", type=int, default=10_000)
    parser.add_argument("--drop-every", type=int, default=0)
    parser.add_argument("--duplicate-every", type=int, default=0)
    parser.add_argument("--corrupt-every", type=int, default=0)
    parser.add_argument("--burst-size", type=int, default=0)
    parser.add_argument("--burst-pause-seconds", type=float, default=0.0)
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    _validate_args(args)

    rng = np.random.default_rng(args.seed)
    context = zmq.Context()
    socket = context.socket(zmq.XPUB)
    socket.setsockopt(zmq.XPUB_VERBOSE, 1)
    socket.setsockopt(zmq.SNDHWM, args.send_high_water_mark)
    socket.setsockopt(zmq.LINGER, 0)
    socket.bind(args.bind)
    topic = args.topic.encode("utf-8")

    try:
        log_event(
            LOGGER,
            "publisher_waiting_for_subscriber",
            bind=args.bind,
            topic=args.topic,
            timeout_seconds=args.subscriber_wait_seconds,
        )
        _wait_for_exact_subscription(
            socket=socket,
            topic=topic,
            timeout_seconds=args.subscriber_wait_seconds,
        )
        log_event(
            LOGGER,
            "publisher_started",
            bind=args.bind,
            topic=args.topic,
            frames=args.frames,
            rate_fps=args.rate,
            channels=args.channels,
            samples_per_channel=args.samples,
        )

        interval_seconds = 1.0 / args.rate if args.rate > 0 else 0.0
        next_deadline = time.perf_counter()
        sent = sent_bytes = dropped = duplicates = corrupt = events = 0
        started = time.perf_counter()

        for sequence in range(args.frames):
            injected = args.event_every > 0 and sequence % args.event_every == 0
            if injected:
                events += 1
            event_channel = sequence % args.channels if injected else None
            samples = generate_iq(
                rng=rng,
                channels=args.channels,
                samples_per_channel=args.samples,
                sample_rate_hz=args.sample_rate_hz,
                event_channel=event_channel,
                event_frequency_hz=args.event_frequency_hz,
                event_amplitude=args.event_amplitude,
                noise_std=args.noise_std,
            )
            raw = encode_frame(
                samples,
                source_id=args.source_id,
                sequence=sequence,
                acquisition_ns=time.time_ns(),
                sample_rate_hz=args.sample_rate_hz,
                channel_start=args.channel_start,
                flags=FLAG_SYNTHETIC_EVENT if injected else 0,
            )

            should_drop = args.drop_every > 0 and sequence > 0 and sequence % args.drop_every == 0
            should_corrupt = (
                args.corrupt_every > 0 and sequence > 0 and sequence % args.corrupt_every == 0
            )
            should_duplicate = (
                args.duplicate_every > 0 and sequence > 0 and sequence % args.duplicate_every == 0
            )

            if should_drop:
                dropped += 1
            else:
                published = corrupt_payload(raw) if should_corrupt else raw
                socket.send_multipart([topic, published])
                sent += 1
                sent_bytes += len(published)
                if should_corrupt:
                    corrupt += 1
                if should_duplicate:
                    socket.send_multipart([topic, published])
                    sent += 1
                    sent_bytes += len(published)
                    duplicates += 1

            if args.burst_size > 0 and (sequence + 1) % args.burst_size == 0:
                time.sleep(args.burst_pause_seconds)

            if interval_seconds > 0:
                next_deadline += interval_seconds
                sleep_seconds = next_deadline - time.perf_counter()
                if sleep_seconds > 0:
                    time.sleep(sleep_seconds)

        elapsed = max(time.perf_counter() - started, 1e-12)
        log_event(
            LOGGER,
            "publisher_complete",
            logical_sequences=args.frames,
            sends=sent,
            bytes=sent_bytes,
            dropped=dropped,
            duplicate_sends=duplicates,
            corrupt_sends=corrupt,
            injected_events=events,
            elapsed_seconds=round(elapsed, 6),
            actual_sends_per_second=round(sent / elapsed, 3),
        )
    except TimeoutError as error:
        log_event(
            LOGGER,
            "subscriber_wait_timeout",
            topic=args.topic,
            timeout_seconds=args.subscriber_wait_seconds,
            error=str(error),
        )
        return 2
    finally:
        socket.close(linger=0)
        context.term()

    return 0


def _wait_for_exact_subscription(
    *,
    socket: zmq.Socket[bytes],
    topic: bytes,
    timeout_seconds: float,
) -> None:
    poller = zmq.Poller()
    poller.register(socket, zmq.POLLIN)
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        remaining_ms = max(1, int((deadline - time.monotonic()) * 1_000))
        events = dict(poller.poll(remaining_ms))
        if socket not in events:
            continue
        notification = socket.recv()
        if notification[:1] == b"\x01" and notification[1:] == topic:
            return
    raise TimeoutError(f"no exact subscriber for topic {topic!r}")


def _validate_args(args: argparse.Namespace) -> None:
    positive = {
        "frames": args.frames,
        "channels": args.channels,
        "samples": args.samples,
        "sample_rate_hz": args.sample_rate_hz,
        "send_high_water_mark": args.send_high_water_mark,
    }
    for name, value in positive.items():
        if value <= 0:
            raise SystemExit(f"--{name.replace('_', '-')} must be positive")

    nonnegative = {
        "event_every": args.event_every,
        "drop_every": args.drop_every,
        "duplicate_every": args.duplicate_every,
        "corrupt_every": args.corrupt_every,
        "burst_size": args.burst_size,
        "channel_start": args.channel_start,
        "source_id": args.source_id,
    }
    for name, value in nonnegative.items():
        if value < 0:
            raise SystemExit(f"--{name.replace('_', '-')} must be nonnegative")

    finite = {
        "rate": args.rate,
        "event_frequency_hz": args.event_frequency_hz,
        "event_amplitude": args.event_amplitude,
        "noise_std": args.noise_std,
        "subscriber_wait_seconds": args.subscriber_wait_seconds,
        "burst_pause_seconds": args.burst_pause_seconds,
    }
    for name, value in finite.items():
        if not math.isfinite(value):
            raise SystemExit(f"--{name.replace('_', '-')} must be finite")

    if args.rate < 0 or args.event_amplitude < 0 or args.noise_std < 0:
        raise SystemExit("rate, event amplitude, and noise standard deviation must be nonnegative")
    if args.subscriber_wait_seconds <= 0 or args.burst_pause_seconds < 0:
        raise SystemExit("subscriber wait must be positive and burst pause nonnegative")
    nyquist = args.sample_rate_hz / 2.0
    if not -nyquist <= args.event_frequency_hz <= nyquist:
        raise SystemExit(
            f"event frequency must lie within signed Nyquist limits [-{nyquist}, {nyquist}]"
        )
    if args.source_id > (1 << 32) - 1 or args.channel_start > (1 << 32) - 1:
        raise SystemExit("source ID and channel start must fit unsigned 32-bit fields")
    if not args.topic:
        raise SystemExit("--topic must not be empty")


if __name__ == "__main__":
    raise SystemExit(main())
