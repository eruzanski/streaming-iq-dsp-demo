from __future__ import annotations

from dataclasses import dataclass

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    PlatformCollector,
    ProcessCollector,
)

LATENCY_BUCKETS = (
    0.000_01,
    0.000_025,
    0.000_05,
    0.000_1,
    0.000_25,
    0.000_5,
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)


def new_registry() -> CollectorRegistry:
    registry = CollectorRegistry(auto_describe=True)
    ProcessCollector(registry=registry)
    PlatformCollector(registry=registry)
    return registry


@dataclass(slots=True)
class CaptureMetrics:
    registry: CollectorRegistry
    received: Counter
    inserted: Counter
    invalid: Counter
    unexpected_topics: Counter
    duplicates: Counter
    sequence_gaps: Counter
    out_of_order: Counter
    spool_write_seconds: Histogram
    spool_pending: Gauge
    spool_oldest_seconds: Gauge
    spool_bytes: Gauge

    @classmethod
    def create(cls) -> CaptureMetrics:
        registry = new_registry()
        return cls(
            registry=registry,
            received=Counter(
                "iq_frames_received_total", "ZeroMQ I/Q frames received", registry=registry
            ),
            inserted=Counter(
                "iq_frames_spooled_total", "I/Q frames inserted into the spool", registry=registry
            ),
            invalid=Counter(
                "iq_frames_invalid_total", "Invalid I/Q frames rejected", registry=registry
            ),
            unexpected_topics=Counter(
                "iq_unexpected_topics_total",
                "Topic envelopes rejected because they did not exactly match",
                registry=registry,
            ),
            duplicates=Counter(
                "iq_frames_duplicate_total",
                "Duplicate source sequences observed",
                registry=registry,
            ),
            sequence_gaps=Counter(
                "iq_sequence_gaps_total", "Missing source sequence numbers", registry=registry
            ),
            out_of_order=Counter(
                "iq_frames_out_of_order_total",
                "Frames at or below the highest observed source sequence",
                registry=registry,
            ),
            spool_write_seconds=Histogram(
                "iq_spool_write_seconds",
                "Time to insert a received frame into the local spool",
                buckets=LATENCY_BUCKETS,
                registry=registry,
            ),
            spool_pending=Gauge(
                "iq_spool_pending", "Pending and processing spool records", registry=registry
            ),
            spool_oldest_seconds=Gauge(
                "iq_spool_oldest_record_seconds",
                "Age of the oldest pending or processing record",
                registry=registry,
            ),
            spool_bytes=Gauge(
                "iq_spool_disk_bytes",
                "Bytes used by the SQLite database and WAL",
                registry=registry,
            ),
        )


@dataclass(slots=True)
class WorkerMetrics:
    registry: CollectorRegistry
    processed: Counter
    alerts: Counter
    failures: Counter
    retries: Counter
    stale_leases_reset: Counter
    dsp_seconds: Histogram
    end_to_end_seconds: Histogram
    spool_pending: Gauge
    spool_oldest_seconds: Gauge

    @classmethod
    def create(cls) -> WorkerMetrics:
        registry = new_registry()
        return cls(
            registry=registry,
            processed=Counter(
                "iq_frames_processed_total", "I/Q frames completed", registry=registry
            ),
            alerts=Counter("iq_alerts_total", "DSP detections emitted", registry=registry),
            failures=Counter(
                "iq_processing_failures_total", "DSP processing failures", registry=registry
            ),
            retries=Counter(
                "iq_processing_retries_total",
                "Frames returned to pending for retry",
                registry=registry,
            ),
            stale_leases_reset=Counter(
                "iq_stale_leases_reset_total", "Expired processing leases reset", registry=registry
            ),
            dsp_seconds=Histogram(
                "iq_dsp_processing_seconds",
                "DSP processing time per frame",
                buckets=LATENCY_BUCKETS,
                registry=registry,
            ),
            end_to_end_seconds=Histogram(
                "iq_acquisition_to_detection_seconds",
                "Synthetic acquisition timestamp to completed detection",
                buckets=LATENCY_BUCKETS,
                registry=registry,
            ),
            spool_pending=Gauge(
                "iq_spool_pending", "Pending and processing spool records", registry=registry
            ),
            spool_oldest_seconds=Gauge(
                "iq_spool_oldest_record_seconds",
                "Age of the oldest pending or processing record",
                registry=registry,
            ),
        )
