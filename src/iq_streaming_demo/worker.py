from __future__ import annotations

import argparse
import logging
import os
import socket
import sys
import time
import uuid

from .dsp import DspConfig, detect_band_energy
from .frame import decode_frame
from .health import HealthMetricsServer, ServiceHealth
from .logging_utils import configure_logging, log_event
from .metrics import WorkerMetrics
from .spool import DurableSpool
from .stop import StopFlag

LOGGER = logging.getLogger("iq.worker")
SIMULATED_CRASH_EXIT_CODE = 86


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Process pending I/Q frames from the durable spool."
    )
    parser.add_argument("--db", default="demo.db")
    parser.add_argument("--worker-id", default="")
    parser.add_argument("--band-low-hz", type=float, default=1_500.0)
    parser.add_argument("--band-high-hz", type=float, default=2_500.0)
    parser.add_argument("--threshold-db", type=float, default=12.0)
    parser.add_argument("--poll-seconds", type=float, default=0.01)
    parser.add_argument("--lease-seconds", type=float, default=30.0)
    parser.add_argument("--lease-reset-interval-seconds", type=float, default=1.0)
    parser.add_argument("--max-attempts", type=int, default=3)
    parser.add_argument("--metrics-host", default="0.0.0.0")
    parser.add_argument("--metrics-port", type=int, default=8001)
    parser.add_argument("--status-interval-seconds", type=float, default=5.0)
    parser.add_argument("--idle-exit-seconds", type=float, default=0.0)
    parser.add_argument("--simulate-crash-after-claim", type=int, default=0)
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    if args.lease_seconds <= 0 or args.max_attempts <= 0:
        raise SystemExit("lease seconds and maximum attempts must be positive")

    worker_id = args.worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    config = DspConfig(
        band_low_hz=args.band_low_hz,
        band_high_hz=args.band_high_hz,
        threshold_db=args.threshold_db,
    )
    metrics = WorkerMetrics.create()
    health = ServiceHealth()
    server = HealthMetricsServer(
        host=args.metrics_host,
        port=args.metrics_port,
        health=health,
        registry=metrics.registry,
    )
    stop = StopFlag()
    stop.install()

    processed = alerts = failures = claimed = 0
    last_activity = time.monotonic()
    last_status = 0.0
    last_lease_reset = 0.0

    try:
        with DurableSpool(args.db, synchronous="NORMAL") as spool:
            reset = spool.reset_stale(lease_seconds=args.lease_seconds)
            if reset:
                metrics.stale_leases_reset.inc(reset)
                log_event(LOGGER, "stale_leases_reset", count=reset)

            health.set_ready(True, service="worker", db=args.db, worker_id=worker_id)
            log_event(
                LOGGER,
                "worker_started",
                db=args.db,
                worker_id=worker_id,
                metrics_port=server.actual_port,
                lease_seconds=args.lease_seconds,
            )

            while not stop.is_set():
                now_monotonic = time.monotonic()
                if now_monotonic - last_lease_reset >= args.lease_reset_interval_seconds:
                    reset = spool.reset_stale(lease_seconds=args.lease_seconds)
                    if reset:
                        metrics.stale_leases_reset.inc(reset)
                        log_event(LOGGER, "stale_leases_reset", count=reset)
                    last_lease_reset = now_monotonic

                record = spool.claim_next(worker_id)
                if record is None:
                    if now_monotonic - last_status >= args.status_interval_seconds:
                        _update_status(spool, metrics, health, processed, alerts, failures)
                        last_status = now_monotonic
                    if (
                        args.idle_exit_seconds > 0
                        and now_monotonic - last_activity >= args.idle_exit_seconds
                    ):
                        break
                    time.sleep(args.poll_seconds)
                    continue

                claimed += 1
                last_activity = time.monotonic()
                if (
                    args.simulate_crash_after_claim > 0
                    and claimed >= args.simulate_crash_after_claim
                ):
                    log_event(
                        LOGGER,
                        "simulated_crash",
                        source_id=record.source_id,
                        sequence=record.sequence,
                        worker_id=worker_id,
                    )
                    sys.stdout.flush()
                    sys.stderr.flush()
                    os._exit(SIMULATED_CRASH_EXIT_CODE)

                try:
                    frame = decode_frame(record.raw_frame)
                    result = detect_band_energy(frame, config)
                    acquisition_to_detection_ns = max(
                        0, time.time_ns() - frame.header.acquisition_ns
                    )
                    spool.complete(
                        record,
                        detected=result.detected,
                        absolute_channel=result.absolute_channel,
                        max_score_db=result.max_score_db,
                        processing_ns=result.processing_ns,
                        acquisition_to_detection_ns=acquisition_to_detection_ns,
                    )
                    processed += 1
                    metrics.processed.inc()
                    metrics.dsp_seconds.observe(result.processing_ns / 1_000_000_000)
                    metrics.end_to_end_seconds.observe(
                        acquisition_to_detection_ns / 1_000_000_000
                    )

                    if result.detected:
                        alerts += 1
                        metrics.alerts.inc()
                        log_event(
                            LOGGER,
                            "iq_alert",
                            source_id=result.source_id,
                            sequence=result.sequence,
                            absolute_channel=result.absolute_channel,
                            score_db=round(result.max_score_db, 3),
                            dsp_microseconds=round(result.processing_ns / 1_000, 3),
                            acquisition_to_detection_microseconds=round(
                                acquisition_to_detection_ns / 1_000, 3
                            ),
                        )
                except Exception as error:
                    failures += 1
                    metrics.failures.inc()
                    next_status = spool.fail(record, error, max_attempts=args.max_attempts)
                    if next_status == "pending":
                        metrics.retries.inc()
                    log_event(
                        LOGGER,
                        "processing_failure",
                        source_id=record.source_id,
                        sequence=record.sequence,
                        attempts=record.attempts,
                        next_status=next_status,
                        error_type=type(error).__name__,
                        error=str(error),
                    )

                if time.monotonic() - last_status >= args.status_interval_seconds:
                    _update_status(spool, metrics, health, processed, alerts, failures)
                    last_status = time.monotonic()

            summary = spool.summary()
            log_event(
                LOGGER,
                "worker_complete",
                worker_id=worker_id,
                processed=processed,
                alerts=alerts,
                failures=failures,
                spool=summary.as_dict(),
            )
    finally:
        health.set_ready(False)
        health.set_live(False)
        server.close()

    return 0


def _update_status(
    spool: DurableSpool,
    metrics: WorkerMetrics,
    health: ServiceHealth,
    processed: int,
    alerts: int,
    failures: int,
) -> None:
    summary = spool.summary()
    metrics.spool_pending.set(summary.pending + summary.processing)
    metrics.spool_oldest_seconds.set(summary.oldest_pending_age_seconds)
    health.set_ready(True, pending=summary.pending, processing=summary.processing)
    log_event(
        LOGGER,
        "worker_status",
        processed=processed,
        alerts=alerts,
        failures=failures,
        spool=summary.as_dict(),
    )


if __name__ == "__main__":
    raise SystemExit(main())
