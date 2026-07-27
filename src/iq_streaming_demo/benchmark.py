from __future__ import annotations

import argparse
import json
import platform
import sys
import time
from pathlib import Path

import numpy as np

from .dsp import DspConfig, detect_band_energy
from .frame import decode_frame, encode_frame
from .synthetic import generate_iq


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Benchmark frame decode and reference DSP latency."
    )
    parser.add_argument("--frames", type=int, default=2_000)
    parser.add_argument("--warmup-frames", type=int, default=50)
    parser.add_argument("--channels", type=int, default=8)
    parser.add_argument("--samples", type=int, default=256)
    parser.add_argument("--sample-rate-hz", type=int, default=20_000)
    parser.add_argument("--event-every", type=int, default=20)
    parser.add_argument("--output", type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if min(args.frames, args.channels, args.samples, args.sample_rate_hz) <= 0:
        raise SystemExit("frame count and dimensions must be positive")
    if args.warmup_frames < 0 or args.event_every < 0:
        raise SystemExit("warmup frames and event interval must be nonnegative")

    rng = np.random.default_rng(42)
    raw_frames: list[bytes] = []
    for sequence in range(args.frames + args.warmup_frames):
        injected = args.event_every > 0 and sequence % args.event_every == 0
        samples = generate_iq(
            rng=rng,
            channels=args.channels,
            samples_per_channel=args.samples,
            sample_rate_hz=args.sample_rate_hz,
            event_channel=sequence % args.channels if injected else None,
        )
        raw_frames.append(
            encode_frame(
                samples,
                source_id=1,
                sequence=sequence,
                acquisition_ns=0,
                sample_rate_hz=args.sample_rate_hz,
            )
        )

    config = DspConfig()
    for raw in raw_frames[: args.warmup_frames]:
        detect_band_energy(decode_frame(raw), config)

    decode_microseconds: list[float] = []
    dsp_microseconds: list[float] = []
    detections = 0
    total_bytes = sum(len(raw) for raw in raw_frames[args.warmup_frames :])
    overall_started = time.perf_counter_ns()

    for raw in raw_frames[args.warmup_frames :]:
        decode_started = time.perf_counter_ns()
        frame = decode_frame(raw)
        decode_microseconds.append((time.perf_counter_ns() - decode_started) / 1_000)
        result = detect_band_energy(frame, config)
        dsp_microseconds.append(result.processing_ns / 1_000)
        detections += int(result.detected)

    elapsed_seconds = (time.perf_counter_ns() - overall_started) / 1_000_000_000
    result_payload: dict[str, object] = {
        "environment": {
            "python": sys.version.split()[0],
            "numpy": np.__version__,
            "platform": platform.platform(),
            "machine": platform.machine(),
            "processor": platform.processor(),
        },
        "input": {
            "frames": args.frames,
            "warmup_frames": args.warmup_frames,
            "channels": args.channels,
            "samples_per_channel": args.samples,
            "sample_rate_hz": args.sample_rate_hz,
            "bytes": total_bytes,
            "megabytes": total_bytes / 1_000_000,
        },
        "result": {
            "elapsed_seconds": elapsed_seconds,
            "frames_per_second": args.frames / elapsed_seconds,
            "megabytes_per_second": (total_bytes / 1_000_000) / elapsed_seconds,
            "detections": detections,
            "decode_microseconds": _distribution(decode_microseconds),
            "dsp_microseconds": _distribution(dsp_microseconds),
        },
    }
    rendered = json.dumps(result_payload, indent=2, sort_keys=True)
    print(rendered)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    return 0


def _distribution(values: list[float]) -> dict[str, float]:
    return {
        "minimum": min(values),
        "p50": _percentile(values, 0.50),
        "p95": _percentile(values, 0.95),
        "p99": _percentile(values, 0.99),
        "maximum": max(values),
        "mean": sum(values) / len(values),
    }


def _percentile(values: list[float], quantile: float) -> float:
    ordered = sorted(values)
    index = (len(ordered) - 1) * quantile
    lower = int(index)
    upper = min(lower + 1, len(ordered) - 1)
    weight = index - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


if __name__ == "__main__":
    raise SystemExit(main())
