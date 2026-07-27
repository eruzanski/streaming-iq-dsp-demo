# Streaming I/Q DSP Demo

[![CI](https://github.com/eruzanski/streaming-iq-dsp-demo/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/eruzanski/streaming-iq-dsp-demo/actions/workflows/ci.yml)

A clean-room, laptop-scale reference implementation of a production-shaped streaming I/Q pipeline.
It uses only synthetic data and original code.

The repository demonstrates:

- a versioned binary I/Q wire protocol
- explicit numeric representation and endianness
- ZeroMQ PUB/SUB transport with topic framing
- sequence-gap, duplicate, size, shape, version, and CRC validation
- a durable SQLite write-ahead spool after successful ZeroMQ receipt
- independently runnable publisher, capture, and DSP-worker processes
- crash recovery using processing leases
- an FFT-based reference detector for complex I/Q frames
- structured JSON logs, health endpoints, and Prometheus metrics
- repeatable tests, fault injection, benchmarks, CI, Docker, and Docker Compose

> This is not presented as a production-scale replacement for Pulsar, Flink, or Iceberg. It makes the difficult interfaces executable on a laptop and documents how each component maps to a distributed production system.

## Architecture

```mermaid
flowchart LR
    P[Synthetic I/Q publisher] -->|ZeroMQ PUB/SUB\ntopic + binary frame| C[Capture service]
    C -->|validate and append| W[(SQLite WAL spool)]
    W -->|lease pending frame| D[DSP worker]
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

The native demo launches three separate local processes, publishes 200 frames, waits for capture and processing to complete, validates the database, and prints a JSON summary.

When opening a new terminal, reactivate the environment before running host-side commands:

```bash
source .venv/bin/activate
```

### Docker Compose

```bash
make compose-demo
```

The Compose path builds one immutable runtime image and starts independent publisher, capture, and worker containers. The publisher and worker start concurrently with capture, allowing the demo to exercise the near-real-time path rather than intentionally accumulating the entire workload before DSP begins.

During the Compose run:

- capture health and metrics: <http://localhost:8000/metrics>
- worker health and metrics: <http://localhost:8001/metrics>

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

The worker can intentionally terminate immediately after leasing a record. A replacement worker resets the stale lease and resumes processing:

```bash
iq-worker --db demo.db --simulate-crash-after-claim 1 --lease-seconds 0.25
# expected process exit code: 86
sleep 1
iq-worker --db demo.db --lease-seconds 0.25
```

This behavior is covered by an automated integration test.

## Benchmarking

Run the default benchmark:

```bash
make benchmark
```

Save a machine-specific result in the repository:

```bash
mkdir -p benchmarks/results

iq-benchmark \
  --frames 2000 \
  --channels 8 \
  --samples 256 \
  --sample-rate-hz 20000 \
  --output benchmarks/results/m1-arm64-8x256.json
```

The report separates frame decode time from DSP time and includes p50, p95, p99, maximum, throughput, Python, NumPy, operating-system, and machine-architecture metadata.

Laptop results are not production-capacity claims.

## Verified laptop-scale results

Validated on:

- Apple MacBook Air M1
- macOS 26.5.2, ARM64
- Python 3.12.10
- NumPy 2.4.6
- Docker Desktop 4.83.0
- Docker Engine 29.6.2
- Docker Compose 5.3.1

### Containerized streaming smoke test

Workload:

- 200 binary I/Q frames
- 8 channels per frame
- 256 complex samples per channel
- approximately 300 frames per second
- 10 injected spectral events

Result:

- 200 frames published
- 200 frames received and durably inserted
- 200 frames processed
- 200 result records
- 10 of 10 injected events detected
- 0 sequence gaps
- 0 corrupt frames
- 0 duplicate frames
- 0 processing failures
- 0 pending records
- SQLite integrity: OK

After first-call initialization, individual DSP calls observed in the containerized run were approximately **0.21–0.39 ms**. Acquisition-to-detection latency was generally approximately **2.4–13.9 ms** and includes ZeroMQ transport, SQLite persistence, process and container scheduling, polling, DSP, and result storage. The first event was a cold-start outlier and is not representative of warmed steady-state processing.

### DSP microbenchmark

Workload:

- 2,000 frames
- 50 warm-up frames
- 8 channels
- 256 samples per channel
- 32.872 MB of framed input

Result:

- 13,843 frames per second
- 227.53 MB per second
- decode p50: 4.38 µs
- decode p95: 4.75 µs
- decode p99: 5.71 µs
- DSP p50: 65.67 µs
- DSP p95: 67.59 µs
- DSP p99: 70.13 µs
- DSP maximum: 115.21 µs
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

- Ruff linting
- MyPy type checking against the Python 3.11 compatibility floor
- pytest unit and integration tests

Run the dependency audit separately:

```bash
make audit
```

The audit excludes the local editable project package and evaluates installed third-party dependencies for known vulnerabilities.

The validated local result is:

```text
Ruff:       passed
MyPy:       passed across 17 source files
pytest:     12 tests passed
pip-audit:  no known vulnerabilities found
Compose:    full integration path passed
SQLite:     integrity check passed
```

## CI and releases

The included GitHub Actions workflows:

- test Python 3.11, 3.12, and 3.13
- run Ruff, MyPy, pytest, and a benchmark smoke test
- build the Docker test stage
- run the full Docker Compose integration path
- perform a dependency audit
- publish `linux/amd64` and `linux/arm64` images to GHCR for semantic-version tags

GitHub discovers workflows under:

```text
.github/workflows/
```

The main CI workflow runs on pushes to `main`, pull requests, and manual dispatch. It executes on fresh GitHub-hosted runners, independent of the local Docker daemon.

After the `main` workflow is green, create the first release image with:

```bash
git tag -a v0.1.0 -m "Initial public release"
git push origin v0.1.0
```

With the included semantic-version metadata configuration, the image is published as:

```text
ghcr.io/<owner>/<repository>:0.1.0
```

The release workflow uses the repository-provided `GITHUB_TOKEN`; no personal access token should be committed to the repository.


### Published container

Release `v0.1.0` is published to GitHub Container Registry:

```bash
docker pull ghcr.io/eruzanski/streaming-iq-dsp-demo:0.1.0
```

Run the benchmark directly from the released image:

```bash
docker run --rm \
  ghcr.io/eruzanski/streaming-iq-dsp-demo:0.1.0 \
  iq-benchmark --frames 100 --channels 8 --samples 256
```

The image supports:

- `linux/amd64`
- `linux/arm64`

The release includes software-bill-of-materials and build-provenance attestations.

A smoke test of the released ARM64 image on Apple Silicon produced:

- 100 frames processed
- 5 of 5 injected events detected
- decode p99: 10.71 µs
- DSP p99: 130.18 µs
- 7,475 frames per second
- 122.86 MB per second

These container measurements are a release-artifact verification, not a replacement for the larger native benchmark reported above.

## What the demo proves

- The binary contract is explicit and testable.
- Corrupt, malformed, duplicate, and missing frames are observable.
- Frames received from ZeroMQ survive a worker crash.
- DSP behavior is validated with deterministic synthetic signals.
- The service boundaries can be packaged and operated independently.
- Latency and throughput are measured rather than inferred from framework reputation.
- A worker can process persisted frames concurrently with ongoing capture.

## What the demo does not prove

- end-to-end exactly-once delivery from an unacknowledged ZeroMQ publisher
- production distributed throughput or a hard sub-millisecond end-to-end SLA
- Pulsar broker durability, Flink checkpoint recovery, or Iceberg commit semantics
- multi-node horizontal scalability
- representative performance on a real distributed acoustic sensing instrument

See:

- [Architecture and guarantees](docs/architecture.md)
- [Wire protocol](docs/wire_protocol.md)
- [Production mapping](docs/production_mapping.md)
- [Latency and scalability](docs/latency_and_scaling.md)
- [Benchmarking guide](docs/benchmarking.md)
- [Interview walkthrough](docs/interview_walkthrough.md)

## Production mapping

The laptop-scale components map to a production deployment as follows:

| Demo component | Production analogue |
|---|---|
| Synthetic publisher | Remote sensing instrument or recorded-data playback |
| ZeroMQ PUB/SUB | Existing instrument-ingress protocol |
| Capture service | Hardened edge capture or bridge service |
| SQLite WAL spool | Segmented local NVMe write-ahead log |
| DSP worker | Flink keyed operator or low-latency Go, Java, C++, or Rust service |
| SQLite results | Alert topic or operational data store |
| Stored frame BLOB | Immutable raw object with Iceberg metadata |

A production bridge would retain each locally persisted frame until a durable broker such as Pulsar acknowledged publication. Flink could then provide keyed state, event-time processing, replay, checkpoint recovery, enrichment, aggregation, and downstream Iceberg writes where its latency characteristics are acceptable.

## Repository provenance

This repository is intentionally independent of any employer codebase. It contains no proprietary schemas, names, endpoints, test data, commit history, or internal configuration. All signals are synthetic.

## License

MIT. See [LICENSE](LICENSE).
