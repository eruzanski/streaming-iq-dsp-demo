# Architecture and guarantee boundaries

## Laptop implementation

```text
ZeroMQ XPUB publisher
    |- waits for the exact configured subscription
    |
    | topic frame + binary I/Q frame
    v
capture process
    |- transport message-size limit and exact topic contract
    |- framing, version, size, shape, sequence, and CRC validation
    |- structured logs and Prometheus metrics
    `- versioned SQLite WAL append
             |
             v
      pending durable records
             |
             v
       DSP worker process
         |- claim-specific lease token and heartbeat
         |- decode and signed-frequency FFT detector
         |- fenced result insert
         `- fenced transition to done
```

## Delivery semantics

### Before capture

ZeroMQ PUB/SUB is unacknowledged. A message may be lost before the capture process receives it. The
demo detects a gap when later sequence numbers arrive, but it cannot reconstruct the missing bytes.

The publisher uses XPUB only to replace an arbitrary startup sleep with an explicit subscription
handshake. This proves that the intended subscriber registered before synthetic publication begins; it
does not turn ZeroMQ into an acknowledged durable transport.

### Capture to spool

The capture process validates the frame and performs an SQLite insert. `(source_id, sequence)` is the
primary key, so repeated delivery does not create a second durable source record.

SQLite uses verified WAL journal mode and configurable synchronous behavior. The default capture
setting is `FULL`. `PRAGMA user_version` identifies the supported schema. Opening an unversioned legacy
database runs a transactional migration to schema version 1; unknown newer versions fail closed.

### Spool to worker

The worker atomically claims one pending record with a worker identifier, lock timestamp, and random
claim-specific fencing token. A dedicated SQLite connection renews the active lease at one third of the
lease duration. Completion and failure updates must match both worker ID and fencing token.

If a worker dies, a replacement requeues an expired lease while attempts remain. When the configured
attempt limit is exhausted, the stale record is moved to `failed` rather than retried forever.

### Result completion

The fenced result upsert and transition of the source frame to `done` occur in one SQLite transaction.
A stale worker cannot commit after another worker has reclaimed the record.

### Failure classification

Malformed frames and deterministic DSP input errors are data failures. The worker marks that record
`failed`, records a structured reason, and continues processing other records.

SQLite failures, schema incompatibility, lease loss, heartbeat failure, and unexpected software errors
are infrastructure failures. The worker becomes unready and exits nonzero so an orchestrator can
restart or replace it. The active record remains recoverable through lease expiry.

## Failure cases

| Failure | Behavior |
|---|---|
| frame lost before ZMQ subscriber receives it | sequence gap is observable; payload is unrecoverable |
| unexpected topic | rejected before decode/persistence; counter and structured event emitted |
| oversized transport message | rejected by ZeroMQ before application allocation/delivery |
| corrupt frame | rejected before spool insertion; counter and structured event emitted |
| duplicate source sequence | ignored by primary key; duplicate counter increments |
| worker terminates after claim | heartbeat stops; replacement recovers the expired lease |
| stale worker attempts completion | fencing-token comparison rejects the write |
| malformed durable record | record is dead-lettered; worker continues |
| SQLite/schema/lease infrastructure failure | worker becomes unready and exits nonzero |
| retry limit exhausted | record transitions to `failed` |
| disk limit exceeded | capture becomes unready and exits before uncontrolled disk exhaustion |
| capture terminates after durable insert | worker can continue from the spool |

## Why a strict sub-millisecond path is separate

A sub-millisecond DSP SLA should define exactly which timestamps bound the measurement. Local DSP
compute, frame-receipt-to-detection, acquisition-to-detection, broker persistence, and lakehouse
commit latency are different budgets.

A practical production architecture keeps the immediate detection path colocated with acquisition and
publishes the same source frames asynchronously into the durable distributed path.
