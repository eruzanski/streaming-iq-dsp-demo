# Streaming I/Q DSP Demo

[![CI](https://github.com/eruzanski/streaming-iq-dsp-demo/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/eruzanski/streaming-iq-dsp-demo/actions/workflows/ci.yml)

I built this repository as a small, runnable example of a streaming signal-processing system. A synthetic source sends versioned binary I/Q frames over ZeroMQ. A capture service validates the topic, size, shape, version, numeric ranges, and payload checksum, then commits valid frames to a SQLite write-ahead-log spool.

That commit is the first **durable boundary**. **Durable** means the frame has been written to persistent storage and can survive a worker or process restart. A **boundary** is the exact point in the pipeline where that guarantee begins. Before this boundary, ZeroMQ may still lose a message that no subscriber received. After this boundary, the stored frame can be recovered and processed again.

A separate worker claims pending frames using a renewable lease and a claim-specific fencing token. A **lease** is temporary ownership of one record. It is **renewable** because the worker periodically extends it while processing. The worker runs a signed-frequency FFT band-energy detector and writes the result **transactionally**, meaning the related database changes are committed together or not committed at all. An **ownership failure** means the worker no longer has a valid claim on the record, for example because its lease expired and another worker recovered the work.

These terms are explained in more detail later in this README.

The repository also includes structured JSON logs, Prometheus metrics, health endpoints, fault injection, 33 automated tests, benchmarks, restricted non-root containers, CI across Python 3.11 through 3.13, and a multi-architecture container release.

The project runs on a laptop, but it is organized around the same questions that matter in a larger system:

- Where does data first become durable?
- How do services agree on a binary format?
- What happens when a worker crashes?
- How are corrupt or duplicate records handled?
- How do I know whether a service is healthy?
- How do I test, benchmark, package, and release the code?
- Which implementations would change when moving to a distributed deployment?

This is an independently authored project using synthetic data. It contains no employer code, internal data, proprietary schemas, or private infrastructure details.

## System overview

```mermaid
flowchart LR
    P[Synthetic I/Q publisher] -->|topic + binary frame| C[Capture service]
    C -->|validate and store| S[(SQLite WAL spool)]
    S -->|claim pending frame| W[DSP worker]
    W -.->|renew lease| S
    W -->|commit result| R[(Detection results)]
    W --> A[Structured alert log]
    C --> M1[Health and metrics]
    W --> M2[Health and metrics]
```

The important limitation is that ZeroMQ PUB/SUB is not a durable, acknowledged queue. The spool can recover a frame only after capture has successfully received and committed it. It cannot recover a frame that ZeroMQ never delivered.

---

## What data does the demo generate?

The source generates **complex I/Q samples**.

- **I**, or in-phase, is the real component.
- **Q**, or quadrature, is the imaginary component.
- Together, `I + jQ` represent both amplitude and phase.

I/Q data are common in radio, radar, sonar, optical sensing, and other systems that measure a signal relative to a reference. This repository stays domain-neutral. It does not simulate the detailed physics of a fiber-optic cable or claim to identify a real cable fault.

The default frame contains:

```text
8 channels × 256 samples per channel
```

At a sample rate of 20,000 samples per second, one frame represents:

```text
256 / 20,000 = 0.0128 seconds
```

That is **12.8 milliseconds of signal per channel**.

Each sample is stored as `complex64`:

- 32-bit real value
- 32-bit imaginary value
- 8 bytes total

Therefore, the default frame contains:

```text
8 × 256 = 2,048 complex samples
2,048 × 8 bytes = 16,384 payload bytes
```

The binary header adds 52 bytes, so the full frame is 16,436 bytes.

The default demo publishes 200 frames. These are independent synthetic records sent at a configurable frame rate. The frame publication rate and the sample rate are separate settings, so the demo should not be described as a physically continuous instrument recording.

---

## What is the injected event?

The background signal is complex Gaussian noise. On selected frames, the generator adds a complex sinusoidal tone to one channel.

The defaults are:

```text
event frequency: 2,000 Hz
event amplitude: 6
noise standard deviation: 1
event interval: every 20 frames
```

The event is a controlled concentration of energy in a known frequency band. It is useful because the expected answer is deterministic: the detector should find the event in the selected channel.

I usually call this a **synthetic spectral event**, rather than a real-world anomaly. A real system would need domain-specific definitions, calibrated thresholds, representative data, and validation against known events.

The publisher can also inject transport faults:

- skipped sequence numbers;
- duplicate messages;
- corrupted payloads;
- bursty traffic.

The spectral event tests the DSP. The transport faults test the streaming and recovery logic.

---

## Framing: how one binary record is defined

A continuous byte stream needs rules that tell the receiver where one record begins, where it ends, and how to interpret it. Those rules are called **framing**.

One message in this project has two ZeroMQ parts:

```text
part 1: topic, such as iq.raw
part 2: binary I/Q frame
```

The binary frame contains a fixed-size header followed by the I/Q payload.

```text
+------------------------+
| 52-byte frame header   |
+------------------------+
| complex64 I/Q payload  |
+------------------------+
```

### What is in the header?

The header includes:

- a format identifier;
- protocol version;
- flags;
- header length;
- source identifier;
- sequence number;
- acquisition timestamp;
- sample rate;
- starting channel;
- channel count;
- samples per channel;
- sample format;
- payload length;
- payload CRC.

These fields form a **wire contract**: both producer and consumer agree on what every byte means.

A contract here is simply an explicit rule between components. Instead of assuming that two programs interpret data the same way, the code validates those assumptions.

### What does schema mean here?

A **schema** is the defined structure and set of rules for data.

This repository has two related but separate schemas:

1. The **wire schema** defines the bytes sent between the publisher and capture service. The frame header is the compact binary description of that schema: field order, field sizes, numeric types, byte order, payload shape, version, and checksum.
2. The **database schema** defines how received frames and processing results are stored in SQLite: tables, columns, indexes, uniqueness rules, allowed states, leases, fencing tokens, and results.

The frame header does not replace the database schema. It describes one incoming record. The database schema describes how many records, their processing state, and their results are organized after receipt.

A schema may need to change when the system adds a field, supports a new sample format, changes a processing state, introduces a new index, or stores new result metadata. Wire-schema changes require protocol-version compatibility between producers and consumers. Database-schema changes require a migration so existing stored records remain readable and valid.

### What is the magic number?

The first four bytes are:

```text
IQF1
```

This is called a **magic number**. It is a fixed signature that identifies the data as this frame format.

It is not random, encrypted, or security-related. It lets the decoder quickly reject unrelated or badly aligned data.

### What is the version?

The version field allows the format to evolve. A decoder that supports version 1 rejects an unsupported version instead of silently interpreting it incorrectly.

### What is CRC?

CRC means **cyclic redundancy check**. The publisher calculates a CRC-32 value from the payload and stores it in the header. The receiver recalculates the value and compares the two.

A mismatch means that at least one payload bit changed.

CRC is useful for detecting accidental corruption during transmission, storage, or replay. It is not a cryptographic signature and does not protect against a malicious sender.

### How is frame length controlled?

Length is checked at several levels:

1. Capture configures a maximum ZeroMQ message size before receiving data.
2. The header declares the payload length.
3. The decoder compares the declared length with the bytes actually received.
4. The decoder calculates the required payload size from:

   ```text
   channel count × samples per channel × 8 bytes
   ```

5. The calculated size must match the declared payload length.
6. Channel and sample dimensions are bounded by their header field sizes.
7. Sequence numbers and acquisition timestamps are limited to nonnegative signed 64-bit values so they fit safely in SQLite.

These checks prevent truncated, oversized, malformed, or internally inconsistent frames from reaching the DSP.

Framing and batching are related but different. Framing defines the boundaries and meaning of one valid record. Batching groups several already-framed records together to reduce transport, storage, or transaction overhead. A frame in this project contains a block of time samples, but it is still one protocol record. A production producer could batch several frames when publishing to a broker, and an archive writer could combine many frames into a larger object. Mini-batching is a separate machine-learning term for processing several training examples in one optimization step; no model training occurs here.

---

## What the Digital Signal Processing (DSP) does

The detector asks:

> Does any channel contain unusually strong energy in the configured frequency band?

The default target band is 1,500 to 2,500 Hz, which contains the injected 2,000 Hz tone.

For every channel, the detector performs these steps.

### 1. Validate the input

It verifies that:

- the frequency limits and threshold are finite numbers;
- the band is inside the signed Nyquist range;
- the decoded array shape matches the header;
- no I/Q sample is NaN or infinite.

NaN means “not a number.” Infinity and NaN can spread through numerical calculations and produce misleading results, so they are rejected before the FFT.

### 2. Remove the mean

The detector subtracts each channel’s average value. This reduces the zero-frequency, or DC, component.

### 3. Apply a Hann window

A frame is a short slice of a longer signal. Cutting the signal at the frame edges can spread energy into nearby frequency bins. This effect is called **spectral leakage**.

A Hann window gradually reduces the frame toward zero at both ends, which reduces that leakage.

### 4. Compute the FFT

FFT means **fast Fourier transform**. It converts the time-domain samples into frequency-domain bins.

The input is complex I/Q, so the full signed spectrum is meaningful:

```text
-Nyquist ... 0 ... +Nyquist
```

For a real-valued sampled signal, the FFT is conjugate-symmetric: the negative-frequency half is the complex mirror of the positive-frequency half. In that case, keeping only one side usually preserves the available information.

This repository does not process a purely real-valued signal. Each sample is complex I/Q data, `I + jQ`. General complex signals are not required to be conjugate-symmetric. Positive and negative frequencies can represent opposite directions of phase rotation and can contain different information. Discarding the negative half would therefore make the detector unable to find a valid event centered at a negative baseband frequency. The detector supports bands anywhere between negative Nyquist and positive Nyquist for that reason.

### 5. Estimate signal and background power

For each channel, the detector calculates:

- mean power inside the target band;
- median power outside the target band.

The median is used as a robust background estimate because a few unusually strong out-of-band bins have less influence on it than they would on a mean.

### 6. Calculate a score

The score is:

```text
10 × log10(in-band power / out-of-band reference power)
```

The result is in decibels, or dB.

The detector selects the channel with the highest score and reports a detection when the score exceeds the configured threshold, which is 12 dB by default.

### What is a DSP plan, and why cache it?

A **DSP plan** is the reusable setup information needed to process frames with one particular configuration. In this project, a plan contains:

- the Hann window applied to each channel;
- the FFT frequency values for the frame length and sample rate;
- a Boolean mask selecting bins inside the target band;
- a Boolean mask selecting bins outside the target band for the background estimate.

The plan is keyed by:

- sample rate;
- samples per channel;
- lower frequency limit;
- upper frequency limit.

These values usually remain constant across many frames, so rebuilding the same arrays for every frame would waste CPU time and create repeated memory allocations. The code caches up to 128 immutable plans. **Immutable** means the cached arrays cannot be modified after creation, which prevents one frame or caller from accidentally changing the setup used by later frames.

This detector is deliberately simple and explainable. It is not machine learning, and it does not classify the cause of an event.

---

## Durability: the WAL-backed spool

A **spool** is temporary durable storage between data arrival and processing.

The capture service writes valid frames with a state such as:

```text
pending → processing → done
                    ↘ failed
```

The worker can process frames independently of capture. If processing slows down, frames accumulate in the spool instead of being held only in memory.

### What is WAL?

WAL means **write-ahead log**.

In SQLite WAL mode, database changes are appended to a log before they are merged into the main database file. This provides crash recovery and allows readers to continue while a writer appends transactions.

The code does not merely request WAL mode; it checks that SQLite actually enabled it. Startup fails if the required mode is unavailable.

For this laptop implementation, SQLite provides:

- durable local storage;
- transactions;
- uniqueness constraints;
- a simple processing queue;
- no external database server.

SQLite is not proposed as the cluster-wide queue for a high-rate production system. The production principle is the important part: persist data before asynchronous processing, retain it until downstream acknowledgment, and make recovery explicit.

### Database schema versioning

SQLite provides an application-controlled integer called `user_version`. This project sets it to database schema version 1.

The version tells the application which table and column layout it is opening. It is separate from the binary frame protocol version because the wire format and the storage model can evolve independently.

When the writable spool opens:

- a new database receives the version-1 schema;
- the supported older unversioned schema is migrated inside a transaction;
- an unsupported or newer schema fails closed instead of being guessed.

A **transaction** groups related database operations into one all-or-nothing unit. The migration either completes fully or is rolled back, so the database should not be left half converted. The same principle is used when a worker completes a frame: the result and the status change are committed together.

The inspector opens the database in read-only mode. A misspelled path fails immediately instead of silently creating an empty database.

---

## Worker ownership, leases, heartbeats, and fencing

Multiple workers must not complete the same record at the same time.

### Lease

When a worker claims a frame, it receives a time-limited **lease**. A lease means:

> This worker owns this frame for a limited period.

If the worker crashes and stops renewing the lease, another worker may recover the record after the lease expires.

### Heartbeat

While processing, a background thread periodically renews the active lease. This is a **heartbeat**: a small update that says the worker is still alive and still owns the record.

Without renewal, legitimate long-running work could be mistaken for a crashed worker.

### Fencing token

Every claim receives a unique **fencing token**.

Consider this sequence:

1. Worker A claims a frame with token A.
2. Worker A stalls long enough for its lease to expire.
3. Worker B recovers the frame and receives token B.
4. Worker A wakes up and tries to write its result.

The database accepts a completion only when the worker identity and token still match the active claim. Worker A’s old token no longer matches, so its stale update is rejected.

That rejection is called **fencing**. It prevents an old worker from overwriting the result after ownership has moved to another worker.

### Bad data versus infrastructure failure

The worker treats two classes of failure differently.

**Deterministic data failures** include:

- malformed frame;
- invalid shape;
- unsupported frame values;
- NaN or infinite samples;
- invalid DSP input.

These failures belong to the record. They are recorded and subject to bounded retry behavior.

**Infrastructure failures** include:

- SQLite errors;
- lost lease ownership;
- failed lease renewal;
- unexpected service failures.

A **lost ownership** failure means the worker can no longer prove that it still owns the record. Its lease may have expired, its heartbeat may have failed, or another worker may have recovered the record and received a newer fencing token. Continuing to write after that point could overwrite newer work, so the worker stops instead.

These failures mean the worker itself is no longer reliable. The worker becomes unready, logs the error, and exits with a nonzero status so an external supervisor can restart or replace it.

This distinction prevents a database outage from being mislabeled as a bad sensor frame.

---

## Why this is “production-shaped”

I use **production-shaped** to mean that the demo is small, but the software boundaries and failure concerns resemble a real service.

The project includes:

- separate publisher, capture, and worker processes;
- an explicit, versioned binary protocol;
- exact topic checks and maximum message sizes;
- a durable boundary before asynchronous processing;
- duplicate protection through stable frame identity;
- transactions and schema migration;
- leases, heartbeats, recovery, and fencing;
- structured JSON logs;
- liveness and readiness endpoints;
- Prometheus metrics;
- fault injection;
- unit and process-level tests;
- non-root containers with restricted permissions;
- CI across supported Python versions;
- a versioned multi-architecture release image.

It does **not** mean that a MacBook Air and SQLite are ready for unlimited production traffic. It means that scaling the system requires replacing implementations while preserving clearly defined responsibilities and contracts.

---

## Quick start

### Requirements

For native development:

- macOS or Linux;
- Python 3.11 or newer (Python 3.12 recommended).

Python 3.13 is supported and is tested in CI. Python 3.12 is recommended because the runtime container, the published reference image, and the recorded benchmark were built around Python 3.12. Using the same version makes local results easier to compare with the documented results. This is a consistency recommendation, not a statement that Python 3.13 is unsuitable.

For the container demonstration:

- Docker Desktop on macOS, or Docker Engine on Linux;
- Docker Compose;
- a running Docker daemon.

On macOS, verify that Python 3.12 is available:

```bash
python3.12 --version
```

Start Docker Desktop when needed:

```bash
open -a Docker

until docker info >/dev/null 2>&1; do
  echo "Waiting for Docker Desktop..."
  sleep 2
done
```

### Why use a virtual environment?

A Python virtual environment gives this project its own installed packages instead of changing the macOS system Python or another project’s dependencies.

Create it explicitly with Python 3.12:

```bash
python3.12 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -e '.[dev]'
```

The `-e` option installs the project in editable mode. Changes under `src/` are available without rebuilding the package after every edit.

A virtual environment is common on developer machines and on services installed directly on a host. A container usually does not need another virtual environment inside it because the container already provides the dependency boundary.

### What does `pyproject.toml` do?

`pyproject.toml` is the main Python project configuration file. It defines:

- package name and version;
- supported Python versions;
- runtime dependencies;
- development dependencies;
- command-line entry points;
- packaging rules;
- pytest settings;
- Ruff formatting and linting rules;
- MyPy type-checking rules.

It gives the build system, installer, and development tools one consistent source of configuration.

### Run the local demo

```bash
make check
make audit
make demo
make benchmark
```

`make demo` starts three separate processes:

1. capture;
2. worker;
3. publisher.

The driver waits for readiness instead of sleeping for an arbitrary number of seconds. It publishes 200 frames, waits for processing to finish, opens the database read-only, checks the expected result count, checks the expected alert count, runs a SQLite integrity check, and prints a JSON summary.

### Run the Compose demo

```bash
make compose-demo
```

This builds one runtime image and uses it for the publisher, capture, worker, and inspector commands.

While the services are running:

- capture metrics: <http://localhost:8000/metrics>
- worker metrics: <http://localhost:8001/metrics>

Inspect the saved result:

```bash
make compose-inspect
```

Remove containers and the named volume:

```bash
make compose-clean
```

### Health and metrics

While the Compose services are running, the endpoints can be opened directly in a browser:

- capture liveness: <http://localhost:8000/livez>
- capture readiness: <http://localhost:8000/readyz>
- capture metrics: <http://localhost:8000/metrics>
- worker liveness: <http://localhost:8001/livez>
- worker readiness: <http://localhost:8001/readyz>
- worker metrics: <http://localhost:8001/metrics>

**Liveness** answers, “Is the process running?”
**Readiness** answers, “Is the process currently able to do useful work?”
The `/metrics` endpoint returns text in the Prometheus format. A browser is useful for inspection during the demo; in a larger deployment, Prometheus would collect the same values automatically and a dashboard tool such as Grafana could display them over time.

Prometheus exposes three common metric types:

- a **counter** only increases, such as total frames received;
- a **gauge** shows a current value, such as pending records;
- a **histogram** groups observed durations so latency percentiles can be calculated.

Capture metrics include:

| Metric | Meaning |
|---|---|
| `iq_frames_received_total` | Frames received from ZeroMQ |
| `iq_frames_spooled_total` | Frames successfully committed to the spool |
| `iq_frames_invalid_total` | Frames rejected because validation failed |
| `iq_unexpected_topics_total` | Messages rejected because the topic did not match exactly |
| `iq_frames_duplicate_total` | Duplicate source and sequence identifiers observed |
| `iq_sequence_gaps_total` | Missing sequence numbers detected |
| `iq_frames_out_of_order_total` | Frames received at or below the highest sequence already seen |
| `iq_spool_write_seconds` | Time required to commit a frame to the spool |
| `iq_spool_pending` | Records waiting or currently being processed |
| `iq_spool_oldest_record_seconds` | Age of the oldest unfinished record |
| `iq_spool_disk_bytes` | Disk space used by the SQLite database and WAL |

Worker metrics include:

| Metric | Meaning |
|---|---|
| `iq_frames_processed_total` | Frames completed successfully |
| `iq_alerts_total` | DSP detections emitted |
| `iq_processing_failures_total` | Frames that failed processing |
| `iq_processing_retries_total` | Frames returned to pending for another attempt |
| `iq_stale_leases_reset_total` | Expired worker claims recovered |
| `iq_dsp_processing_seconds` | DSP time per frame |
| `iq_acquisition_to_detection_seconds` | Time from the synthetic acquisition timestamp to completed detection |
| `iq_spool_pending` | Records waiting or currently being processed |
| `iq_spool_oldest_record_seconds` | Age of the oldest unfinished record |

### Is Docker Compose a production deployment tool?

Docker Compose is used here because it is a clear way to run and test several containers on one laptop. It is well suited to local development, integration testing, demonstrations, and some controlled single-host deployments.

For a resilient multi-host production service, I would normally use an orchestrator such as Kubernetes, OpenShift, or Nomad. An orchestrator keeps services running, spreads replicas across machines, manages configuration and secrets, attaches durable storage, and performs rolling updates.

The Compose services map naturally to Kubernetes:

| Compose element | Typical Kubernetes equivalent |
|---|---|
| `capture` service | Deployment or edge service with a persistent volume and node placement rules |
| `worker` service | Deployment with one or more scalable worker replicas |
| `publisher` | Real instrument; a Kubernetes Job can be used for replay or test data |
| `inspector` | One-time Job or administrative pod |
| named `spool-data` volume | PersistentVolumeClaim or durable node-local disk |
| published ports | Kubernetes Service |
| environment and command settings | ConfigMap and, for credentials, Secret |
| Compose health checks | Kubernetes liveness and readiness probes |
| `/metrics` endpoints | Prometheus scrape target, often configured through a ServiceMonitor |
| GHCR image | Image pulled by the cluster for each workload |

Kubernetes startup ordering should not depend on one container starting first. Each service should retry connections and advertise readiness only when it can work. That is the same readiness-based behavior used in this repository.

### Run each process manually

```bash
# Terminal 1
iq-capture \
  --connect tcp://127.0.0.1:5555 \
  --topic iq.raw \
  --db demo.db \
  --metrics-port 8000
```

```bash
# Terminal 2
iq-worker \
  --db demo.db \
  --metrics-port 8001
```

```bash
# Terminal 3
iq-publisher \
  --bind tcp://127.0.0.1:5555 \
  --topic iq.raw \
  --frames 1000 \
  --rate 300 \
  --channels 8 \
  --samples 256 \
  --event-every 20
```

The publisher waits until it sees the configured subscription before sending. Capture still checks the received topic for exact equality because ZeroMQ subscription filters use prefix matching.

---

## Make targets

The Makefile provides a consistent developer interface.

| Command | Purpose |
|---|---|
| `make install` | Install runtime and development dependencies |
| `make format` | Apply Ruff fixes and formatting |
| `make check` | Check formatting, lint, types, and tests |
| `make audit` | Check installed third-party packages for known vulnerabilities |
| `make demo` | Run the native three-process demonstration |
| `make benchmark` | Print the standard DSP benchmark |
| `make benchmark-save` | Update the tracked machine-specific benchmark JSON |
| `make docker-test` | Build the Docker test stage |
| `make compose-demo` | Run the complete container integration path |
| `make compose-inspect` | Inspect the Compose database read-only |
| `make compose-clean` | Remove Compose resources and stored demo data |
| `make clean` | Remove generated caches and local outputs |
| `make distclean` | Run `clean` and also remove `.venv` |

---

## Testing and CI

The repository currently contains 33 tests.

They cover:

### Binary frame tests

- encode/decode round trip;
- invalid magic and version;
- truncated or corrupt payload;
- CRC mismatch;
- invalid dimensions;
- payload/shape mismatch;
- signed 64-bit storage boundaries.

### DSP tests

- positive-frequency event detection;
- negative-frequency event detection;
- noise below a conservative threshold;
- invalid configuration;
- NaN and infinite samples;
- DSP-plan cache reuse.

### Storage and recovery tests

- idempotent insertion;
- transactional completion;
- verified WAL behavior;
- schema migration and version validation;
- read-only inspection;
- missing database failure;
- lease renewal;
- stale-lease recovery;
- fencing-token rejection;
- bounded retry behavior.

### Service tests

- exact topic enforcement;
- rejection of a longer topic that only shares the prefix;
- health and metrics endpoints;
- bad-data versus infrastructure-failure handling;
- benchmark output-directory creation;
- worker crash and recovery;
- complete process-level execution.

### What CI runs

The CI workflow runs on pull requests, pushes to `main`, and manual requests.

It has three groups of jobs.

**Python quality matrix**

Runs on Python 3.11, 3.12, and 3.13:

1. install the project;
2. verify Ruff formatting;
3. run Ruff linting;
4. run MyPy type checking;
5. run all tests;
6. run a small benchmark smoke test.

**Dependency audit**

Runs `pip-audit` against installed third-party packages. The local editable project is skipped because it is not a package published on the Python Package Index.

**Docker integration**

Builds the Docker test stage and runs the full Compose path.

A separate release workflow runs when a version tag such as `v0.2.0` is pushed.

### Why is code coverage not a required check?

The pipeline currently does not calculate or enforce a line-coverage percentage.

That is a deliberate limitation, not a claim that coverage is unimportant.

A coverage percentage answers:

> Which lines ran during the tests?

It does not answer:

> Did the tests make the right assertions or cover the important failure behavior?

This project prioritizes tests of contracts, recovery, and full process behavior. Several tests launch child processes, so a correct coverage report must collect data from those subprocesses. A simple coverage command can significantly undercount what actually ran.

The sensible next step is to configure subprocess-aware coverage, establish a trusted baseline, review the uncovered code, and then select a threshold. Adding an arbitrary threshold before the measurement is reliable can create a misleading quality signal.

Every test is still required to pass in CI.

---

## Benchmarking

Run the standard benchmark:

```bash
make benchmark
```

Save the machine-specific result:

```bash
make benchmark-save
```

The tracked result is:

```text
benchmarks/results/m1-arm64-8x256.json
```

### Why use warm-up frames?

The benchmark processes 50 warm-up frames before timing the measured frames.

Early calls can be slower because the process may need to:

- import or initialize numerical code;
- allocate arrays;
- build and cache the DSP plan;
- initialize FFT-related internals;
- load code and data into processor caches.

Warm-up frames are excluded from the reported distribution so the benchmark describes steady-state processing rather than mixing startup cost with normal processing.

Cold-start behavior still matters. It should be measured separately when startup latency is part of the service requirement.

### Verified laptop result

The tracked M1 benchmark uses:

```text
2,000 measured frames
50 warm-up frames
8 channels
256 samples per channel
20,000 samples per second
```

Selected results:

```text
throughput: 13,888 frames/second
throughput: 228.26 MB/second
decode p99: 5.50 microseconds
DSP p99: 78.63 microseconds
DSP maximum: 118.08 microseconds
detections: 100 of 100 injected events
```

`p99` means that 99 percent of measured values were at or below that number.

### What the results show

The benchmark shows that frame decoding and the warmed DSP calculation are inexpensive for the default frame shape on this particular M1 laptop. A DSP p99 below 100 microseconds suggests that the detector itself is not the main obstacle to higher throughput for this workload. It also leaves processing headroom for transport, persistence, scheduling, and result storage.

The result does **not** measure the complete system path. It excludes ZeroMQ delivery, SQLite commit latency, worker polling, queueing behind other frames, container scheduling, and result persistence. It therefore does not establish a sub-millisecond end-to-end durable-system service-level objective.

A **service-level objective**, or SLO, is a measurable reliability or performance target, such as:

```text
99.9 percent of durably accepted frames produce a result within 1 millisecond.
```

### Moving closer to a sub-millisecond end-to-end durable SLO

To evaluate that objective seriously, I would add a dedicated end-to-end load harness and measure each boundary separately:

```text
publisher timestamp
→ capture receive
→ durable local commit
→ worker claim
→ DSP complete
→ result commit
```

The test would need to:

1. run for millions of frames and long soak periods, not only a short benchmark;
2. report p50, p95, p99, p99.9, maximum, loss, backlog, and error rate;
3. test at increasing load until backlog grows, then operate with deliberate capacity headroom;
4. measure cold start separately from warmed steady state;
5. use a monotonic clock on one host, or synchronized clocks such as PTP across hosts;
6. pin critical processes to reserved CPU cores and minimize competing workloads;
7. replace periodic polling with event-driven wake-up where practical;
8. profile SQLite commit time and evaluate a preallocated append-only NVMe log, batched commits, or another local persistence design;
9. avoid unnecessary copies and allocations in the capture and DSP path;
10. compare Python/NumPy with an optimized native implementation only after profiling shows Python-side overhead is material;
11. include broker acknowledgment if broker durability is part of the production SLO;
12. repeat the test on the target production hardware and operating system.

A sub-millisecond target that includes a forced durable storage commit or remote broker acknowledgment may be physically unrealistic on some hardware. The SLO should be decomposed into a local hot-path target and a durable-publication target when those operations have fundamentally different latency.

---

## Tuning and stress testing

The default Make targets are intentionally small and deterministic. They verify correctness, but they are not maximum-load tests. The command-line tools expose parameters that can change signal difficulty, frame size, data rate, buffering, durability behavior, worker ownership, and fault rate.

Run `--help` on any command to see the current options:

```bash
iq-publisher --help
iq-capture --help
iq-worker --help
iq-benchmark --help
```

### Signal and publisher controls

| Option | Effect | Increase it when | Decrease it when |
|---|---|---|---|
| `--frames` | Total logical frames generated | Running a longer test or soak | Running a quick check |
| `--rate` | Target frames per second; `0` sends without deliberate throttling | Testing throughput and backlog | Testing a controlled steady rate |
| `--channels` | Channels in each frame | Testing wider sensor data and more FFT work | Reducing CPU, memory, and frame size |
| `--samples` | Time samples per channel | Testing larger FFTs and longer frame windows | Reducing latency and payload size |
| `--sample-rate-hz` | Sample rate recorded in the frame | Modeling a different acquisition system | Matching a lower-rate source |
| `--event-every` | Event interval; `0` disables events | Creating more detections by using a smaller value | Creating fewer detections with a larger value |
| `--event-frequency-hz` | Injected signed frequency | Testing positive or negative bands | Not a load-control parameter |
| `--event-amplitude` | Tone strength | Making events easier to detect | Testing sensitivity near the threshold |
| `--noise-std` | Background noise level | Making detection harder | Making the signal cleaner |
| `--send-high-water-mark` | ZeroMQ sender queue limit | Allowing larger bursts when memory is available | Bounding memory more tightly |
| `--burst-size` | Frames between pauses | Simulating bursty arrival | Using smooth rate-controlled traffic |
| `--burst-pause-seconds` | Pause after each burst | Creating burst-and-idle patterns | Reducing idle time |
| `--drop-every` | Skips selected sequences | Testing gap detection | Testing a clean stream |
| `--duplicate-every` | Sends selected frames twice | Testing idempotency | Testing a clean stream |
| `--corrupt-every` | Corrupts selected payloads | Testing CRC rejection | Testing a clean stream |

Changing the event amplitude, noise, frequency, detector band, and threshold changes detection difficulty. Changing frames, channels, samples, and rate changes system load.

### Capture controls

| Option | Effect | Tuning guidance |
|---|---|---|
| `--receive-high-water-mark` | Maximum queued ZeroMQ messages at the receiver | Raise for short bursts when memory is available; lower to enforce tighter memory bounds |
| `--poll-timeout-ms` | Maximum receive poll wait | Lower for faster stop/status response at higher wake-up cost; higher for less idle CPU |
| `--max-frame-bytes` | Hard upper frame-size limit | Set slightly above the largest valid frame, not arbitrarily high |
| `--max-spool-bytes` | Spool size at which readiness fails and capture exits | Size from expected outage duration, ingress rate, and available disk |
| `--synchronous` | SQLite synchronization level | `FULL` favors durability; `NORMAL` can reduce commit cost with weaker power-loss guarantees |
| `--status-interval-seconds` | Metrics and status refresh interval | Lower for closer observation during tests; higher to reduce status-query overhead |
| `--idle-exit-seconds` | Exit after no input for this duration; `0` runs continuously | Use a positive value for bounded tests |

A useful spool-capacity estimate is:

```text
required spool bytes
≈ peak bytes per second × maximum downstream outage seconds × safety factor
```

### Worker and detector controls

| Option | Effect | Tuning guidance |
|---|---|---|
| `--band-low-hz`, `--band-high-hz` | Signed target frequency band | Set around the event or phenomenon of interest |
| `--threshold-db` | Detection threshold | Lower increases sensitivity and false alarms; higher reduces both |
| `--poll-seconds` | Wait when no work is available | Lower reduces idle-to-work delay but increases database polling |
| `--lease-seconds` | Time before a silent claim may be recovered | Must exceed expected processing stalls with margin |
| `--lease-renewal-interval-seconds` | Heartbeat interval; `0` uses one-third of the lease | Keep comfortably below the lease duration |
| `--lease-reset-interval-seconds` | Frequency of stale-claim recovery checks | Lower recovers faster but queries more often |
| `--max-attempts` | Maximum claims before exhausted work is failed | Raise only when failures are plausibly transient |
| `--simulate-crash-after-claim` | Intentionally terminates after a claim | Use only for recovery testing |
| `--idle-exit-seconds` | Exit after the spool remains idle | Use for bounded demonstrations and test automation |

Lease values are reliability controls, not ordinary throughput knobs. Making leases too short can cause unnecessary recovery and fencing. Making them too long delays recovery after a real crash.

### Benchmark controls

The benchmark accepts:

- `--frames`;
- `--warmup-frames`;
- `--channels`;
- `--samples`;
- `--sample-rate-hz`;
- `--event-every`;
- `--output`.

The benchmark pre-generates all frames in memory before timing them. Large combinations of frame count, channels, and samples can consume substantial RAM:

```text
approximate payload memory
≈ (frames + warm-up frames) × channels × samples × 8 bytes
```

This estimate does not include Python object and list overhead.

A moderate CPU and memory test is:

```bash
iq-benchmark \
  --frames 5000 \
  --warmup-frames 100 \
  --channels 16 \
  --samples 512 \
  --sample-rate-hz 20000 \
  --event-every 20 \
  --output .local/benchmarks/medium-16x512.json
```

A larger-frame test for a machine with more memory is:

```bash
iq-benchmark \
  --frames 1000 \
  --warmup-frames 100 \
  --channels 64 \
  --samples 1024 \
  --sample-rate-hz 50000 \
  --event-every 20 \
  --output .local/benchmarks/large-64x1024.json
```

### Streaming stress example

The following native test sends 5,000 larger frames without deliberate rate limiting. It uses separate ports so it can run without changing the default demo.

Create a local output directory:

```bash
mkdir -p .local
rm -f .local/stress.db*
```

Terminal 1:

```bash
iq-capture \
  --connect tcp://127.0.0.1:5655 \
  --topic iq.stress \
  --db .local/stress.db \
  --metrics-port 8100 \
  --receive-high-water-mark 50000 \
  --max-frame-bytes 1048576 \
  --max-spool-bytes 2147483648 \
  --status-interval-seconds 1
```

Terminal 2:

```bash
iq-worker \
  --db .local/stress.db \
  --worker-id stress-worker-1 \
  --metrics-port 8101 \
  --poll-seconds 0.001 \
  --lease-seconds 10 \
  --lease-renewal-interval-seconds 2 \
  --status-interval-seconds 1
```

Terminal 3:

```bash
iq-publisher \
  --bind tcp://127.0.0.1:5655 \
  --topic iq.stress \
  --frames 5000 \
  --rate 0 \
  --channels 16 \
  --samples 512 \
  --sample-rate-hz 20000 \
  --event-every 20 \
  --send-high-water-mark 50000
```

While it runs, open:

- <http://localhost:8100/metrics>
- <http://localhost:8101/metrics>

Watch these relationships:

- `frames received` versus `frames spooled`;
- `frames spooled` versus `frames processed`;
- pending count and oldest pending age;
- spool write time and disk usage;
- DSP latency;
- processing failures, retries, and stale-lease recovery.

If pending count and oldest pending age rise continuously after publication reaches a steady rate, processing capacity is below ingress demand.

### Fault and recovery stress

Add fault options to the publisher:

```bash
iq-publisher \
  --bind tcp://127.0.0.1:5655 \
  --topic iq.stress \
  --frames 5000 \
  --rate 1000 \
  --channels 16 \
  --samples 512 \
  --drop-every 97 \
  --duplicate-every 101 \
  --corrupt-every 103 \
  --burst-size 250 \
  --burst-pause-seconds 0.1
```

Run a second worker with a different worker ID and metrics port to test claim contention and recovery:

```bash
iq-worker \
  --db .local/stress.db \
  --worker-id stress-worker-2 \
  --metrics-port 8102 \
  --poll-seconds 0.001 \
  --lease-seconds 10 \
  --lease-renewal-interval-seconds 2
```

Multiple workers can exercise the lease and fencing logic, but SQLite still has a single-writer design. Adding workers does not guarantee linear throughput improvement and may increase database contention. That limitation is one reason the production mapping replaces SQLite when scaling beyond a single host.

### Stressing the Compose deployment

The checked-in Compose file is a deterministic integration test with fixed frame and expected-result counts. Keeping it deterministic makes CI failures easier to diagnose.

For exploratory stress testing:

1. copy `compose.yaml` to a temporary override or development branch;
2. increase publisher frames, rate, channels, and samples;
3. increase capture spool and message limits as needed;
4. update the inspector’s expected totals and alerts;
5. allocate enough CPU, memory, and disk to Docker Desktop;
6. watch the browser metrics while the services run.

For repeatable production capacity testing, use a dedicated load-test configuration rather than changing the CI smoke test.

### A useful stress-test progression

Increase one dimension at a time:

1. longer duration with the default frame shape;
2. higher frame rate;
3. more channels;
4. more samples per channel;
5. larger bursts;
6. transport corruption and duplicates;
7. worker crash and recovery;
8. multiple workers;
9. constrained CPU or memory;
10. disk-pressure and downstream-outage tests.

Record the exact command, machine, software versions, input bytes, throughput, latency percentiles, backlog, error counts, and final database integrity for every run.

---

## Containers, GHCR, and releases

The runtime image is published to GitHub Container Registry, or **GHCR**:

```bash
docker pull ghcr.io/eruzanski/streaming-iq-dsp-demo:0.2.0
```

Run a benchmark from the released image:

```bash
docker run --rm \
  ghcr.io/eruzanski/streaming-iq-dsp-demo:0.2.0 \
  iq-benchmark --frames 100 --channels 8 --samples 256
```

The release workflow builds:

- `linux/amd64`;
- `linux/arm64`.

It also publishes a software bill of materials and build provenance.

- A **software bill of materials**, or SBOM, lists packages included in the image.
- **Provenance** records how and from which source revision the image was built.

### Why use GHCR?

A container registry stores and distributes built images. It sits between CI and deployment:

```text
source commit
→ tests
→ build image
→ publish image
→ deployment system pulls image
```

GHCR is convenient here because the source, CI, release tags, and container package are in the same GitHub project.

A production organization might use GHCR, Artifactory, Harbor, ECR, or another registry. The important pattern is to build once and deploy the same reviewed artifact rather than rebuilding separately in each environment.

The public image can be pulled without a GHCR login. The release workflow publishes with GitHub’s temporary `GITHUB_TOKEN`; no long-lived registry password is stored in this repository.

Docker Hub is used only for public base images during a local build. A login is normally not required for public pulls, although anonymous pulls may have lower rate limits.

---

## How this maps to a production system

The laptop implementation and a production implementation would not use the same scale of infrastructure, but their responsibilities line up.

| Laptop component | Production responsibility |
|---|---|
| Synthetic publisher | Instrument or recorded-data replay |
| ZeroMQ XPUB/SUB | Existing low-latency instrument interface |
| Capture service | Hardened edge bridge |
| SQLite WAL spool | Segmented, checksummed local NVMe log |
| Lease and fencing logic | Distributed work ownership and stale-writer protection |
| DSP worker | Native low-latency service or stateful stream processor |
| SQLite results | Alert topic or operational result store |
| Stored frame bytes | Chunked immutable object storage with table metadata |
| Demo driver | Bounded replay or validation workflow |
| GHCR | Enterprise container registry |

A generalized production path could look like this:

```text
Instrument
  → low-latency ingress protocol
  → edge capture and local durable log
  → durable message broker
  → low-latency DSP service and/or stateful stream processor
  → alert stream or operational store
  → chunked object storage
  → table metadata and catalog
```

The named technologies are examples, not requirements:

- A **durable message broker** retains messages until consumers acknowledge them and supports replay. Examples include Apache Pulsar, Apache Kafka, Redpanda, and NATS JetStream.
- A **stateful stream processor** partitions records by key, keeps state across records, handles time-based windows, and recovers work after failure. Examples include Apache Flink, Kafka Streams, Spark Structured Streaming, and Apache Beam runners.
- **Object storage** keeps large immutable data chunks. Examples include Amazon S3, MinIO, Ceph, and other S3-compatible systems.
- A **table format and catalog** add schema, snapshots, discoverability, and controlled updates over object storage. Examples include Apache Iceberg, Delta Lake, and Apache Hudi.
- A **container registry** stores reviewed images so the same artifact can be promoted through test and production. GHCR is used here; Artifactory, Harbor, ECR, and similar registries serve the same function.

### Scaling decisions

Before selecting tools, I would quantify:

- sustained and burst data rate;
- channels and sample rate;
- ordering requirements;
- acceptable loss;
- latency target;
- replay and retention requirements;
- number of independent partition keys.

Then I would:

1. replace SQLite with a segmented local NVMe write-ahead log;
2. retain local records until the durable broker acknowledges publication;
3. partition by a stable key such as instrument and channel range;
4. preserve ordering within each key;
5. use idempotent writes based on stable frame identity;
6. keep the hardest latency-sensitive DSP in a native service when needed;
7. use a stateful stream processor for keyed state, time windows, replay, joins, and aggregation;
8. write raw data as larger immutable chunks rather than one object per small frame;
9. track those chunks with a table format and metadata catalog;
10. scale from backlog and event-time lag, not CPU alone;
11. test broker outages, process crashes, disk pressure, replay, and recovery.

A broker or stream processor does not eliminate the need for the edge bridge. It cannot subscribe to an arbitrary ZeroMQ publisher without an adapter. The bridge must receive, validate, persist, and republish the data.

### Where workflow orchestrators fit

Workflow orchestrators such as Dagster, Prefect, and Airflow belong in the **control plane**, not in the synchronous per-frame path.

They are useful for bounded activities such as:

- historical replay;
- backfill;
- data-quality checks;
- benchmark campaigns;
- starting batch or stream-processing jobs;
- model training;
- storage compaction;
- schema migration;
- deployment promotion;
- disaster-recovery exercises.

They should not create one task for every I/Q frame. The publisher, capture service, broker consumers, and DSP workers are long-running data-plane services.

---

## What the project demonstrates

The repository shows that:

- one binary frame has an explicit and testable format;
- malformed, oversized, corrupt, duplicate, missing, and out-of-order data are observable;
- the topic is checked exactly;
- valid frames become durable after successful ZeroMQ receipt;
- persisted frames survive worker failure;
- active work is protected by leases, heartbeats, and fencing tokens;
- deterministic bad-data failures are separated from infrastructure failures;
- SQLite WAL mode and schema version are verified;
- supported schema migration is transactional;
- database inspection is read-only;
- positive- and negative-frequency events are detected;
- service health, metrics, and logs are available;
- the code is reproducibly tested, containerized, benchmarked, and released.

## What the project does not demonstrate

It does not demonstrate:

- delivery of a message that ZeroMQ never sent to the subscriber;
- end-to-end exactly-once delivery;
- production distributed throughput;
- a hard sub-millisecond end-to-end latency objective;
- durability, recovery, and commit behavior of any external broker, stream processor, object store, or table layer;
- multi-node distributed lease coordination;
- zero-downtime mixed-version schema migration;
- performance on a real sensing instrument;
- detection of a specific physical cable event.

Those limits are important. A production claim should identify exactly where durability begins, what has been measured, and which failure modes remain outside the demonstrated boundary.

---

## Repository guide

| Path | Purpose |
|---|---|
| `src/iq_streaming_demo/frame.py` | Binary frame encoding, decoding, length checks, and CRC |
| `src/iq_streaming_demo/synthetic.py` | Synthetic noise and spectral-event generation |
| `src/iq_streaming_demo/publisher.py` | ZeroMQ source and fault injection |
| `src/iq_streaming_demo/capture.py` | Topic and frame validation, sequence checks, durable insertion |
| `src/iq_streaming_demo/spool.py` | SQLite schema, WAL verification, migrations, states, and transactions |
| `src/iq_streaming_demo/lease.py` | Lease-renewal heartbeat |
| `src/iq_streaming_demo/dsp.py` | Signed-frequency FFT detector and cached DSP plans |
| `src/iq_streaming_demo/worker.py` | Claims, failure classification, DSP execution, and result completion |
| `src/iq_streaming_demo/inspect_db.py` | Read-only database validation and summary |
| `src/iq_streaming_demo/health.py` | Liveness, readiness, and metrics HTTP server |
| `src/iq_streaming_demo/metrics.py` | Prometheus metric definitions |
| `src/iq_streaming_demo/demo.py` | Native process orchestration and final assertions |
| `src/iq_streaming_demo/benchmark.py` | Decode and DSP benchmark |
| `tests/` | Unit and process-level behavior tests |
| `Dockerfile` | Test and non-root runtime image stages |
| `compose.yaml` | Local multi-container topology |
| `Makefile` | Common developer commands |
| `pyproject.toml` | Python package and tool configuration |
| `.github/workflows/ci.yml` | Pull-request and main-branch validation |
| `.github/workflows/release.yml` | Multi-architecture GHCR release |
| `docs/` | Deeper design and production-mapping notes |

---

## Additional documentation

- [Architecture and guarantees](docs/architecture.md)
- [Wire protocol](docs/wire_protocol.md)
- [Production mapping](docs/production_mapping.md)
- [Production hardening](docs/production_hardening.md)
- [Latency and scalability](docs/latency_and_scaling.md)
- [Benchmarking guide](docs/benchmarking.md)

## License

MIT. See [LICENSE](LICENSE).
