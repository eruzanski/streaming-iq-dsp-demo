# Architecture and guarantee boundaries

## Laptop implementation

```text
ZeroMQ publisher
    |
    | topic frame + binary I/Q frame
    v
capture process
    |- framing, version, size, shape, sequence, and CRC validation
    |- structured logs and Prometheus metrics
    `- SQLite WAL append
             |
             v
      pending durable records
             |
             v
       DSP worker process
         |- transactional lease
         |- decode and FFT detector
         |- result insert
         `- mark source frame done
```

## Delivery semantics

### Before capture

ZeroMQ PUB/SUB is unacknowledged. A message may be lost before the capture process receives it. The
demo detects a gap when later sequence numbers arrive, but it cannot reconstruct the missing bytes.

### Capture to spool

The capture process validates the frame and performs an SQLite insert. `(source_id, sequence)` is the
primary key, so repeated delivery does not create a second durable source record.

SQLite uses WAL journal mode and configurable synchronous behavior. The default capture setting is
`FULL`. This is a local durability demonstration, not a substitute for a segmented production WAL.

### Spool to worker

The worker atomically leases one pending record. A leased record has a worker identifier and lock
time. If the worker dies before completion, a replacement worker resets the stale lease and retries.

### Result completion

The result insert and transition of the frame to `done` occur in one SQLite transaction. Reprocessing
the same source sequence replaces the same deterministic result key instead of creating duplicates.

## Failure cases

| Failure | Behavior |
|---|---|
| frame lost before ZMQ subscriber receives it | sequence gap is observable; payload is unrecoverable |
| corrupt frame | rejected before spool insertion; counter and structured event emitted |
| duplicate source sequence | ignored by primary key; duplicate counter increments |
| worker terminates after lease | record remains `processing`; replacement resets stale lease |
| DSP exception | retry up to configured attempts, then mark `failed` |
| disk limit exceeded | capture becomes unready and exits before uncontrolled disk exhaustion |
| capture terminates after durable insert | worker can continue from the spool |

## Why a strict sub-millisecond path is separate

A sub-millisecond DSP SLA should define exactly which timestamps bound the measurement. Local DSP
compute, frame-receipt-to-detection, acquisition-to-detection, broker persistence, and lakehouse
commit latency are different budgets.

A practical production architecture keeps the immediate detection path colocated with acquisition and
publishes the same source frames asynchronously into the durable distributed path.
