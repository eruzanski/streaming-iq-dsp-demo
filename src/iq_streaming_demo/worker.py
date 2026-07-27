from __future__ import annotations

import argparse
import logging
import math
import os
import socket
import sys
import time
import uuid

from .dsp import DspConfig, DspConfigurationError, DspFrameError, detect_band_energy
from .frame import FrameError, decode_frame
from .health import HealthMetricsServer, ServiceHealth
from .lease import LeaseRenewer
from .logging_utils import configure_logging, log_event
from .metrics import WorkerMetrics
from .spool import DurableSpool, LeaseRecoverySummary, SpoolRecord
from .stop import StopFlag

LOGGER = logging.getLogger("iq.worker")
SIMULATED_CRASH_EXIT_CODE = 86
INFRASTRUCTURE_FAILURE_EXIT_CODE = 2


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
    parser.add_argument(
        "--lease-renewal-interval-seconds",
        type=float,
        default=0.0,
        help="heartbeat interval; 0 derives one third of --lease-seconds",
    )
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
    _validate_args(args)
    worker_id = args.worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    config = DspConfig(
        band_low_hz=args.band_low_hz,
        band_high_hz=args.band_high_hz,
        threshold_db=args.threshold_db,
    )
    try:
        config.validate_static()
    except DspConfigurationError as error:
        raise SystemExit(str(error)) from error

    renewal_interval = (
        args.lease_renewal_interval_seconds
        if args.lease_renewal_interval_seconds > 0
        else args.lease_seconds / 3.0
    )
    if renewal_interval >= args.lease_seconds:
        raise SystemExit("lease renewal interval must be shorter than the lease duration")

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
    last_lease_recovery = 0.0
    exit_code = 0

    try:
        with (
            DurableSpool(args.db, synchronous="NORMAL") as spool,
            LeaseRenewer(args.db, interval_seconds=renewal_interval) as renewer,
        ):
            recovery = spool.recover_stale(
                lease_seconds=args.lease_seconds,
                max_attempts=args.max_attempts,
            )
            failures += _record_lease_recovery(recovery, metrics)
            health.set_ready(True, service="worker", db=args.db, worker_id=worker_id)
            log_event(
                LOGGER,
                "worker_started",
                db=args.db,
                worker_id=worker_id,
                metrics_port=server.actual_port,
                lease_seconds=args.lease_seconds,
                lease_renewal_interval_seconds=renewal_interval,
                max_attempts=args.max_attempts,
            )

            while not stop.is_set():
                renewer.raise_if_failed()
                now_monotonic = time.monotonic()
                if now_monotonic - last_lease_recovery >= args.lease_reset_interval_seconds:
                    recovery = spool.recover_stale(
                        lease_seconds=args.lease_seconds,
                        max_attempts=args.max_attempts,
                    )
                    failures += _record_lease_recovery(recovery, metrics)
                    last_lease_recovery = now_monotonic

                record = spool.claim_next(worker_id, max_attempts=args.max_attempts)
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
                renewer.track(record)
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
                except (FrameError, DspFrameError) as error:
                    _finalize_bad_frame(
                        spool=spool,
                        renewer=renewer,
                        record=record,
                        error=error,
                        max_attempts=args.max_attempts,
                        metrics=metrics,
                    )
                    failures += 1
                    log_event(
                        LOGGER,
                        "record_rejected",
                        source_id=record.source_id,
                        sequence=record.sequence,
                        attempts=record.attempts,
                        next_status="failed",
                        error_type=type(error).__name__,
                        error=str(error),
                    )
                    continue

                acquisition_to_detection_ns = max(0, time.time_ns() - frame.header.acquisition_ns)
                _stop_heartbeat_and_confirm_ownership(
                    spool=spool,
                    renewer=renewer,
                    record=record,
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
                metrics.end_to_end_seconds.observe(acquisition_to_detection_ns / 1_000_000_000)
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
    except Exception as error:
        exit_code = INFRASTRUCTURE_FAILURE_EXIT_CODE
        health.set_ready(False, reason="infrastructure_failure", error=str(error))
        LOGGER.exception(
            {
                "event": "worker_infrastructure_failure",
                "error_type": type(error).__name__,
                "error": str(error),
            }
        )
    finally:
        health.set_ready(False)
        health.set_live(False)
        server.close()

    return exit_code


def _finalize_bad_frame(
    *,
    spool: DurableSpool,
    renewer: LeaseRenewer,
    record: SpoolRecord,
    error: BaseException,
    max_attempts: int,
    metrics: WorkerMetrics,
) -> None:
    _stop_heartbeat_and_confirm_ownership(
        spool=spool,
        renewer=renewer,
        record=record,
    )
    spool.fail(
        record,
        error,
        max_attempts=max_attempts,
        retryable=False,
    )
    metrics.failures.inc()


def _stop_heartbeat_and_confirm_ownership(
    *,
    spool: DurableSpool,
    renewer: LeaseRenewer,
    record: SpoolRecord,
) -> None:
    renewer.clear(record)
    spool.renew_lease(record)


def _record_lease_recovery(
    recovery: LeaseRecoverySummary,
    metrics: WorkerMetrics,
) -> int:
    if recovery.requeued:
        metrics.stale_leases_reset.inc(recovery.requeued)
        metrics.retries.inc(recovery.requeued)
        log_event(LOGGER, "stale_leases_requeued", count=recovery.requeued)
    if recovery.failed:
        metrics.failures.inc(recovery.failed)
        log_event(LOGGER, "stale_leases_exhausted", count=recovery.failed)
    return recovery.failed


def _validate_args(args: argparse.Namespace) -> None:
    finite = {
        "poll_seconds": args.poll_seconds,
        "lease_seconds": args.lease_seconds,
        "lease_renewal_interval_seconds": args.lease_renewal_interval_seconds,
        "lease_reset_interval_seconds": args.lease_reset_interval_seconds,
        "status_interval_seconds": args.status_interval_seconds,
        "idle_exit_seconds": args.idle_exit_seconds,
    }
    for name, value in finite.items():
        if not math.isfinite(value):
            raise SystemExit(f"{name.replace('_', ' ')} must be finite")
    if args.lease_seconds <= 0 or args.max_attempts <= 0:
        raise SystemExit("lease seconds and maximum attempts must be positive")
    if args.poll_seconds < 0:
        raise SystemExit("poll seconds must be nonnegative")
    if args.lease_reset_interval_seconds <= 0:
        raise SystemExit("lease reset interval must be positive")
    if args.status_interval_seconds <= 0:
        raise SystemExit("status interval must be positive")
    if args.idle_exit_seconds < 0:
        raise SystemExit("idle exit seconds must be nonnegative")
    if args.lease_renewal_interval_seconds < 0:
        raise SystemExit("lease renewal interval must be nonnegative")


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
