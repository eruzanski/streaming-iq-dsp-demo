# Production mapping

## Recommended topology

```mermaid
flowchart LR
    I[Remote interrogator] --> E[Colocated edge capture]
    E --> H[Low-latency DSP path]
    H --> A[Alert/event API]
    E --> W[(Segmented NVMe WAL)]
    W --> P[Partitioned durable broker]
    P --> F[Stateful stream processing]
    P --> O[Raw chunk writer]
    F --> X[Features and detections]
    O --> S[(Object storage)]
    S --> M[Iceberg chunk metadata]
    X --> T[Iceberg feature/event tables]
```

## Component mapping

| Demo | Production component |
|---|---|
| synthetic publisher | remote optical interrogator or deterministic playback service |
| ZeroMQ topic and binary frame | existing acquisition contract |
| capture process | colocated Python/Go/Rust/C++ edge service |
| versioned SQLite WAL with fenced leases | segmented, checksummed NVMe WAL with quotas, compaction, and distributed ownership |
| DSP worker | low-latency native service and/or keyed Flink operator |
| result table | alert topic and operational event store |
| raw frame BLOB | coherent immutable object chunk |
| frame metadata | Iceberg Bronze metadata row |
| metrics endpoints | Prometheus scrape targets and Grafana dashboards |

## Broker publication

A hardened edge bridge would retain a local WAL record until the durable broker acknowledges the
publication:

```text
receive -> validate -> WAL append -> durable policy -> publish -> broker ack -> WAL complete
```

The local WAL closes the failure interval after successful source receipt. It cannot recover a message
that ZeroMQ did not deliver.

## Flink mapping

The Python DSP function is a readable golden reference. A Flink DataStream implementation would:

- decode the same binary frame contract
- key by source and contiguous fiber segment
- retain filter, calibration, noise-floor, and partial-window state
- assign event time and define a late-frame policy
- emit integrity failures to a side output
- emit immediate detections to a low-latency sink
- emit derived features and raw-chunk metadata to analytical storage
- checkpoint offsets and operator state

The numerical kernel should be benchmarked in Java and against a native Go/C++/Rust implementation if
the p99 target is stringent.

## Iceberg and raw data

Do not create one Iceberg row per I/Q sample. Store coherent raw arrays in immutable objects and write
one metadata row per chunk containing:

- source and sequence range
- acquisition time range
- channel/fiber range
- sample rate, shape, encoding, and calibration version
- checksum or content hash
- raw object URI
- integrity status and ingest timestamp

Derived features and detections are natural Parquet/Iceberg records. Immediate alerts belong on a hot
event path rather than waiting for an Iceberg commit.
