# Benchmarking guide

## Record the environment

The benchmark automatically records Python, NumPy, operating system, processor text, and machine
architecture. In the README or interview notes, also record:

- MacBook Air model and memory
- whether the machine was on battery or power
- Python installation method
- number of channels and samples per frame
- frame size
- number of frames and warm-up iterations
- whether Docker was used

## Commands

DSP and decode benchmark:

```bash
iq-benchmark --frames 5000 --channels 8 --samples 256 --output benchmark-8x256.json
```

Larger frame:

```bash
iq-benchmark --frames 1000 --channels 64 --samples 1024 --output benchmark-64x1024.json
```

Complete process path:

```bash
make demo
```

Containerized process path:

```bash
make compose-demo
```

## Interpret results carefully

- p50 describes the common case; p99 is more relevant to a strict SLA.
- DSP time excludes the acquisition window required to collect the frame.
- acquisition-to-detection uses wall-clock timestamps and includes queueing and local persistence.
- a laptop benchmark cannot establish distributed production capacity.
- increasing frame size may improve compute efficiency while increasing observation latency.
- disabling or weakening durable writes may improve latency while changing the failure guarantee.
