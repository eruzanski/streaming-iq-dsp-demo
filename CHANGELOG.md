# Changelog

All notable changes to this project are documented here.

## 0.2.0 - 2026-07-27

- Added signed-frequency DSP bands across the full complex-I/Q Nyquist interval.
- Added cached DSP plans and finite-value validation before FFT processing.
- Added explicit data-failure versus infrastructure-failure handling.
- Added lease heartbeats, bounded retries, and claim-specific fencing tokens.
- Added read-only inspection and exact alert assertions.
- Added exact topic enforcement and transport-level message-size limits.
- Constrained sequence and acquisition fields to the signed 64-bit storage range.
- Added verified SQLite WAL mode, schema versioning, and transactional legacy migration.
- Replaced fixed startup sleeps with health and subscription readiness handshakes.
- Expanded the test suite for negative frequencies, non-finite values, topic contracts,
  schema migration, read-only inspection, fencing, heartbeat renewal, and storage bounds.
- Made formatting and dependency auditing blocking CI checks.

## 0.1.0 - 2026-07-25

- Added a versioned binary multichannel I/Q frame contract.
- Added synthetic ZeroMQ publisher with rate, burst, gap, duplicate, and corruption controls.
- Added durable SQLite WAL spool with idempotent keys, processing leases, retries, and recovery.
- Added an FFT-based reference DSP detector and structured alert events.
- Added Prometheus metrics and liveness/readiness endpoints.
- Added process-level, crash-recovery, fault-injection, and unit tests.
- Added GitHub Actions CI, dependency reporting, Dependabot, and multi-architecture GHCR releases.
- Added a non-root multi-stage Dockerfile and Docker Compose demonstration.
- Added architecture, protocol, benchmark, scaling, and interview documentation.
