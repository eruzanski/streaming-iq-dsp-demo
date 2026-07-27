# Streaming I/Q DSP Demo

[![CI](https://github.com/eruzanski/streaming-iq-dsp-demo/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/eruzanski/streaming-iq-dsp-demo/actions/workflows/ci.yml)

A clean-room, laptop-scale reference implementation of a production-shaped streaming complex-I/Q pipeline. It uses only synthetic data and independently authored code.

The repository demonstrates:

- a versioned binary I/Q wire protocol with explicit representation and endianness
- signed 64-bit sequence and acquisition-time storage bounds
- ZeroMQ XPUB/SUB transport with exact topic enforcement
- transport-level message-size limits and frame size, shape, version, and CRC validation
- sequence-gap, duplicate, corrupt-frame, and out-of-order observability
- a durable SQLite write-ahead-log spool after successful ZeroMQ receipt
- verified SQLite WAL mode, schema versioning, and transactional legacy migration
- independently runnable publisher, capture, and DSP-worker processes
- processing leases with heartbeat renewal, stale-lease recovery, bounded attempts, and fencing tokens
- explicit separation of deterministic bad-data failures from infrastructure failures
- a signed-frequency FFT detector for complex I/Q frames
- cached immutable DSP plans and finite-value validation before FFT processing
- read-only database inspection that fails when the target database is missing
- structured JSON logs, liveness/readiness endpoints, and Prometheus metrics
- repeatable tests, fault injection, benchmarks, CI, Docker, and Docker Compose

> This is not presented as a production-scale replacement for Pulsar, Flink, or Iceberg. It makes the difficult interfaces and failure semantics executable on a laptop and documents how the same responsibilities map to a distributed production system.

## Architecture

```mermaid
flowchart LR
    P[Synthetic I/Q publisher] -->|ZeroMQ XPUB/SUB\ntopic + binary frame| C[Capture service]
    C -->|validate and append| W[(SQLite WAL spool)]
    W -->|claim + fencing token| D[DSP worker]
    D -.->|lease heartbeat| W
    D -->|complete transaction| R[(Detection results)]
    D --> A[Structured alert event]
    C --> CM[/health and metrics/]
    D --> DM[/health and metrics/]
```

The SQLite spool is the first durable boundary **after a frame has been received from ZeroMQ**. It cannot recover a message that the upstream publisher never delivered.

## Prerequisites

### Host development

- Python 3.11 or newer
- Python 3.12 recommended
- approximately 500 MB of free disk space
- macOS or Linux

On macOS, do not create the environment with Apple’s system Python 3.9. Verify the intended interpreter first:

```bash
python3.12 --version
```

Install Python 3.12 from Python.org or through your preferred package manager when `python3.12` is not available.

### Containerized demonstration

- Docker Desktop on macOS, or Docker Engine on Linux
- Docker Compose
- Docker Engine actively running

On macOS, start Docker Desktop and wait for the daemon before running the Compose demo:

```bash
open -a Docker

until docker info >/dev/null 2>&1; do
  echo "Waiting for Docker Desktop..."
  sleep 2
done

docker version
docker compose version
```

A healthy `docker version` output contains both `Client` and `Server` sections.

## Quick start

### Native Python

Create the virtual environment explicitly with Python 3.12:

```bash
python3.12 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -e '.[dev]'
```

Run the quality gates and local demo:

```bash
make check
make audit
make demo
make benchmark
```

The native demo launches separate capture, worker, and publisher processes. It waits for capture and worker readiness, waits for the exact ZeroMQ subscription before publication, publishes 200 frames, validates process exit status, opens the database read-only, asserts exact result and alert counts, performs an integrity check, and prints a JSON summary.

When opening a new terminal, reactivate the environment before running host-side commands:

```bash
source .venv/bin/activate
```

### Docker Compose

```bash
make compose-demo
```

The Compose path builds one immutable runtime image and starts independent capture, worker, and publisher containers. Capture must become ready before the worker and publisher start. The publisher then waits for the configured subscription before sending data, avoiding a fixed startup sleep and reducing the ZeroMQ slow-subscriber race.

During the Compose run:

- capture health and metrics: <http://localhost:8000/metrics>
- worker health and metrics: <http://localhost:8001/metrics>

The endpoints are available while the corresponding services are running.

Inspect the persisted result after the services finish:

```bash
make compose-inspect
```

Clean the containers and named volume:

```bash
make compose-clean
```

## Individual processes

```bash
# Terminal 1: durable capture boundary

iq-capture \
  --connect tcp://127.0.0.1:5555 \
  --topic iq.raw \
  --db demo.db \
  --metrics-port 8000

# Terminal 2: DSP worker

iq-worker \
  --db demo.db \
  --metrics-port 8001

# Terminal 3: synthetic source

iq-publisher \
  --bind tcp://127.0.0.1:5555 \
  --topic iq.raw \
  --frames 1000 \
  --rate 300 \
  --channels 8 \
  --samples 256 \
  --event-every 20
```

The publisher uses an XPUB socket and waits for an exact `iq.raw` subscription before sending. Capture enforces exact topic equality even though ZeroMQ subscription filters are prefix-based.

## Fault injection

The publisher can create gaps, duplicates, corrupt frames, and bursty traffic:

```bash
iq-publisher \
  --frames 300 \
  --drop-every 37 \
  --duplicate-every 41 \
  --corrupt-every 53 \
  --burst-size 50 \
  --burst-pause-seconds 0.25
```

The worker can intentionally terminate immediately after claiming a record. A replacement worker recovers the stale lease and resumes processing:

```bash
iq-worker --db demo.db --simulate-crash-after-claim 1 --lease-seconds 0.25
# expected process exit code: 86

sleep 1

iq-worker --db demo.db --lease-seconds 0.25
```

During normal processing, the worker renews its active lease in the background. Each claim also receives a unique fencing token, so a stale worker cannot complete work after another worker has recovered and reassigned the record.

These behaviors are covered by automated tests.

## DSP behavior

Each frame contains a two-dimensional complex64 array:

```text
[channel, time sample]
```

For each frame, the detector:

1. validates finite detector configuration values;
2. verifies that the configured band lies within `[-Nyquist, +Nyquist]`;
3. verifies the decoded sample shape and rejects NaN or infinite I/Q values;
4. obtains a cached immutable DSP plan keyed by sample rate, frame length, and band limits;
5. removes each channel’s mean;
6. applies a Hann window;
7. computes the full complex FFT for every channel;
8. compares mean in-band power with the median out-of-band reference power;
9. converts the ratio to decibels;
10. reports the highest-scoring absolute channel and whether it exceeds the threshold.

Signed frequency bands are supported because general complex I/Q spectra are not constrained to the conjugate symmetry of real-valued signals.

## Benchmarking

Run the default benchmark:

```bash
make benchmark
```

Update the tracked machine-specific result:

```bash
make benchmark-save
```

By default, `benchmark-save` writes:

```text
benchmarks/results/m1-arm64-8x256.json
```

The CLI also creates missing output directories:

```bash
iq-benchmark \
  --frames 2000 \
  --channels 8 \
  --samples 256 \
  --sample-rate-hz 20000 \
  --output .local/benchmarks/experimental.json
```

The report separates frame decode time from DSP time and includes p50, p95, p99, maximum, throughput, Python, NumPy, operating-system, and machine-architecture metadata.

Laptop results are reference measurements, not production-capacity claims.

## Verified laptop-scale results

Validated on:

- Apple MacBook Air M1
- macOS 26.5.2, ARM64
- Python 3.12.10
- NumPy 2.4.6

### Containerized streaming smoke test

Workload:

- 200 binary I/Q frames
- 8 channels per frame
- 256 complex samples per channel
- approximately 300 frames per second
- 10 injected spectral events

Verified result:

- 200 frames published
- 200 frames received and durably inserted
- 200 frames processed
- 200 result records
- 10 of 10 injected events detected
- 0 processing failures
- 0 pending or processing records
- SQLite schema version: 1
- SQLite integrity: OK

This verifies the containerized integration path and final invariants. It does not establish a hard real-time end-to-end latency SLA.

### DSP microbenchmark

Workload:

- 2,000 measured frames
- 50 warm-up frames
- 8 channels
- 256 samples per channel
- 32.872 MB of framed input

Result:

- 13,888 frames per second
- 228.26 MB per second
- decode p50: 4.17 µs
- decode p95: 4.59 µs
- decode p99: 5.50 µs
- decode maximum: 23.79 µs
- DSP p50: 65.38 µs
- DSP p95: 68.00 µs
- DSP p99: 78.63 µs
- DSP maximum: 118.08 µs
- 100 of 100 injected events detected

The sub-millisecond result applies to the isolated, warmed DSP kernel. It does **not** establish a sub-millisecond end-to-end durable-pipeline SLA.

The complete machine-readable result is stored at:

```text
benchmarks/results/m1-arm64-8x256.json
```

## Quality gates

Run all source checks:

```bash
make check
```

This executes:

- Ruff formatting verification
- Ruff linting
- MyPy type checking against the Python 3.11 compatibility floor
- pytest unit and integration tests

Run the dependency audit separately:

```bash
make audit
```

The audit excludes the local editable project package and evaluates installed third-party dependencies for known vulnerabilities.

The validated local result for release `v0.2.0` is:

```text
Ruff format: passed
Ruff lint:   passed
MyPy:        passed
pytest:      33 tests passed
pip-audit:   no known vulnerabilities found
Native demo: full three-process path passed
Compose:     full integration path passed
SQLite:      schema version and integrity checks passed
```

## CI and releases

The GitHub Actions CI workflow:

- runs on pushes to `main`, pull requests, and manual dispatch;
- tests Python 3.11, 3.12, and 3.13;
- verifies Ruff formatting and linting;
- runs MyPy and pytest;
- runs a benchmark smoke test;
- performs a blocking dependency audit with `pip-audit --skip-editable`;
- builds the Docker test stage;
- runs the full Docker Compose integration path.

The release workflow runs for semantic-version tags matching `v*.*.*`. It:

- logs in to GitHub Container Registry using the automatically provided `GITHUB_TOKEN`;
- builds the runtime image for `linux/amd64` and `linux/arm64`;
- publishes semantic-version and commit-SHA tags;
- attaches software-bill-of-materials and build-provenance attestations.

GitHub discovers both workflows under:

```text
.github/workflows/
```

### Published container

Release `v0.2.0` is published to GitHub Container Registry:

```bash
docker pull ghcr.io/eruzanski/streaming-iq-dsp-demo:0.2.0
```

Run the benchmark directly from the published image:

```bash
docker run --rm \
  ghcr.io/eruzanski/streaming-iq-dsp-demo:0.2.0 \
  iq-benchmark --frames 100 --channels 8 --samples 256
```

Inspect the multi-platform manifest:

```bash
docker buildx imagetools inspect \
  ghcr.io/eruzanski/streaming-iq-dsp-demo:0.2.0
```

The image supports:

- `linux/amd64`
- `linux/arm64`

The release workflow uses the repository-provided `GITHUB_TOKEN`; no registry credential or personal access token is committed to the repository.

See [CHANGELOG.md](CHANGELOG.md) for release details.

## What the demo proves

- The binary wire contract is explicit and testable.
- Topic matching, message size, frame size, shape, version, ranges, and CRC are validated.
- Corrupt, malformed, duplicate, missing, and out-of-order frames are observable.
- Frames committed after ZeroMQ receipt survive a worker crash.
- Processing leases are renewed, stale claims are recoverable, and fencing blocks stale completion.
- Deterministic bad-data failures are separated from infrastructure failures.
- SQLite WAL mode and schema version are verified rather than assumed.
- Legacy schema migration is explicit and transactional.
- Database inspection is read-only and fails closed for a missing target.
- DSP behavior is validated with deterministic positive- and negative-frequency synthetic signals.
- Service boundaries can be packaged and operated independently.
- Latency and throughput are measured rather than inferred from framework reputation.
- Persisted frames can be processed concurrently with ongoing capture.

## What the demo does not prove

- end-to-end exactly-once delivery from an unacknowledged ZeroMQ publisher
- recovery of a frame that ZeroMQ never delivered to capture
- production distributed throughput or a hard sub-millisecond end-to-end SLA
- Pulsar broker durability, Flink checkpoint recovery, or Iceberg commit semantics
- multi-node horizontal scalability or distributed lease coordination
- zero-downtime rolling schema migration across mixed application versions
- representative performance on a real distributed acoustic sensing instrument

See:

- [Architecture and guarantees](docs/architecture.md)
- [Wire protocol](docs/wire_protocol.md)
- [Production mapping](docs/production_mapping.md)
- [Latency and scalability](docs/latency_and_scaling.md)
- [Benchmarking guide](docs/benchmarking.md)
- [Interview walkthrough](docs/interview_walkthrough.md)

## Production mapping

The laptop-scale components map to production responsibilities as follows:

| Demo component | Production analogue |
|---|---|
| Synthetic publisher | Remote sensing instrument or recorded-data playback |
| ZeroMQ XPUB/SUB | Existing instrument-ingress protocol |
| Capture service | Hardened edge capture or bridge service |
| SQLite WAL spool | Segmented, checksummed local NVMe write-ahead log |
| Lease heartbeat and fencing | Distributed ownership and stale-writer protection |
| DSP worker | Low-latency native service or Flink keyed operator |
| SQLite results | Alert topic or operational data store |
| Stored frame BLOB | Immutable chunked raw object with Iceberg metadata |
| Native/Compose demo driver | Bounded replay or validation workflow |

A production bridge would retain each locally persisted frame until a durable broker such as Pulsar acknowledged publication. Downstream processing would preserve stable frame identity and use idempotent writes. A dedicated native service would handle the hardest latency path, while Flink could provide keyed state, event-time processing, replay, checkpoint recovery, enrichment, aggregation, and downstream Iceberg writes where its latency characteristics are acceptable.

Dagster, Prefect, or Airflow would belong in the control plane for bounded workflows such as replay, backfill, validation, compaction, deployment, and recovery exercises—not in the synchronous per-frame DSP path.

## Repository provenance

This repository is intentionally independent of any employer codebase. It contains no proprietary schemas, names, endpoints, test data, commit history, or internal configuration. All signals are synthetic.

“Clean-room” here means independently authored and free of employer-owned code or data; it does not claim a formal legal clean-room reverse-engineering process.

## License

MIT. See [LICENSE](LICENSE).
