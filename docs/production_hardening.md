# Production hardening implemented in 0.2.0

This release turns several implicit demo assumptions into enforced contracts.

## Implemented now

- Signed FFT bands across `-Nyquist..+Nyquist` for complex I/Q data.
- Cached Hann windows and FFT band masks keyed by sample rate, frame size, and band.
- Rejection of non-finite detector configuration and I/Q samples before the FFT.
- Separate data-failure and infrastructure-failure handling.
- Background lease heartbeats plus claim-specific fencing tokens.
- Bounded stale-lease retries.
- Read-only inspection that cannot create or mutate a database.
- Exact topic matching and transport-level inbound message-size limits.
- A `0..2^63-1` sequence/timestamp application contract across wire and SQLite.
- Verified SQLite WAL mode, schema versioning, and transactional migration from the
  original unversioned schema.
- Health-based process startup and XPUB subscription readiness instead of fixed sleeps.
- Strict CI formatting, linting, typing, testing, audit, Docker, and Compose checks.

## Remaining production extensions

These are larger deployment concerns, not missing correctness mechanisms in the laptop implementation:

1. Replace SQLite with a segmented checksummed NVMe WAL when sustained ingest volume, retention, or
   multi-process write contention exceeds the single-host SQLite design point.
2. Add online, backup-aware, reversible migration orchestration once multiple application versions
   must coexist during rolling deployments. The repository already provides explicit schema versioning
   and the first transactional migration.
3. Move lease ownership to a broker-native or distributed coordination mechanism when workers claim
   records across multiple hosts. The local implementation already includes heartbeat renewal and
   fencing semantics.
4. Introduce a different storage encoding only if the source protocol truly requires values above
   `2^63-1`; the current signed-range contract is deliberate and enforced end to end.
5. Replace synthetic XPUB readiness with source-specific connection/telemetry contracts in the real
   acquisition environment.
