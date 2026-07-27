# Interview walkthrough

## Ninety-second introduction

> I could not share my employer's code, so I built a clean synthetic example around the same general
> engineering problems. It defines a binary multichannel I/Q contract, receives topic-framed data over
> ZeroMQ, validates sequence and integrity, durably spools each received frame, and processes it in an
> independent FFT-based DSP worker. The worker uses transactional leases so a replacement can recover
> after a crash. The repository includes tests, fault injection, Prometheus metrics, CI, Docker Compose,
> and measured latency. It is deliberately laptop-scale; the documentation maps the spool to an edge
> WAL and Pulsar, the worker to a low-latency service or keyed Flink operator, and raw chunks and
> features to object storage and Iceberg.

## Five-minute code path

1. `frame.py`: fixed binary contract, explicit endianness, shape, and CRC.
2. `publisher.py`: deterministic synthetic noise and injected complex tones; rate and fault controls.
3. `capture.py`: ZMQ subscription, gap and duplicate detection, frame validation, disk-bound spool.
4. `spool.py`: idempotent key, WAL mode, transactional lease, stale-worker recovery.
5. `dsp.py`: DC removal, Hann window, FFT, band/noise power score, threshold.
6. `worker.py`: claim, process, complete, retry, alert, and latency metrics.
7. tests and workflows: crash recovery, end-to-end path, container build, and Compose smoke test.

## Design decisions to volunteer

- ZeroMQ is not the durable boundary.
- The original bytes are retained for replay and forensics.
- One record is a coherent multichannel frame, not one sample.
- SQLite is intentionally local and bounded; it is not claimed to scale horizontally.
- The Python detector is a transparent golden reference, not proof that Python is the final kernel.
- A strict sub-millisecond alert path should not wait for Pulsar, Flink checkpoints, or Iceberg commits.
- More subscriber pods would duplicate a PUB/SUB stream unless the source is partitioned.

## Production next steps

1. Replace SQLite with a segmented NVMe WAL and acknowledge-after-broker-persistence semantics.
2. Add source-side partitioning or one authoritative edge capture process.
3. Publish to partitioned Pulsar topics with bounded asynchronous sends.
4. Benchmark a keyed Flink implementation and a native Go/C++/Rust hot-path implementation.
5. Store raw arrays as coherent objects and catalog chunk metadata in Iceberg.
6. Add hardware-in-the-loop traces, golden DSP vectors, chaos tests, and p99 SLO dashboards.
