# Latency and scalability

## Latency budget

Treat these as separate measurements:

1. acquisition-window latency
2. frame serialization and transport latency
3. capture validation and durable-local-write latency
4. DSP compute latency
5. detection publication latency
6. distributed broker persistence latency
7. archival and Iceberg commit latency

The benchmark reports local decode and DSP timings. The worker also reports acquisition-to-detection
latency, which includes the synthetic publisher, process scheduling, ZMQ, spool insertion, queue wait,
and DSP on one machine.

## Scaling dimensions

A production design must identify the ordering key before adding parallelism. Typical candidates are:

- interrogator ID
- cable ID
- contiguous fiber segment
- channel range

Adjacent channels often need to remain together for spatial filters and event association.

## What scales horizontally

- broker partitions, when the partition key preserves required ordering
- independent DSP workers for different source/segment keys
- raw object writers
- downstream feature and event consumers

## What does not scale by simply adding pods

- one unpartitioned ZeroMQ publisher: PUB/SUB sends every matching message to every subscriber
- a single SQLite spool: writes serialize and remain single-node
- a hot key containing most of the traffic
- an inherently sequential stateful filter
- a saturated network or storage sink

## Variable rates and backpressure

The demo has bounded ZeroMQ high-water marks and a disk limit. Production controls should include:

- local WAL byte and age quotas
- broker backlog age and bytes
- maximum in-flight broker publications
- bounded memory queues
- pre-provisioned capacity for strict latency targets
- catch-up throughput greater than sustained input rate
- explicit degradation or shedding policy

Autoscaling is useful for sustained changes but is generally too reactive to guarantee a hard
sub-millisecond path. Keep latency-critical capacity warm.
