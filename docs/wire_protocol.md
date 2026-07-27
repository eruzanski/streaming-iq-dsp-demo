# I/Q frame wire protocol

Each ZeroMQ publication is a multipart message:

1. UTF-8 topic frame, for example `iq.raw`
2. binary I/Q frame

The subscriber uses ZeroMQ prefix subscription on the topic frame.

## Header

Header fields use network byte order. The current fixed header is 52 bytes.

| Field | Type | Meaning |
|---|---:|---|
| magic | 4 bytes | `IQF1` |
| version | uint8 | protocol version, currently 1 |
| flags | uint8 | bit flags; bit 0 identifies a synthetic injected event |
| header length | uint16 | fixed header size |
| source ID | uint32 | instrument or logical source |
| sequence | uint64 | monotonically increasing source sequence |
| acquisition time | uint64 | Unix epoch nanoseconds assigned by the synthetic source |
| sample rate | uint32 | samples per second for each channel |
| channel start | uint32 | first logical spatial channel represented in the frame |
| channel count | uint16 | number of contiguous channels |
| samples per channel | uint16 | temporal samples in each channel |
| sample format | uint8 | 1 = little-endian complex64 |
| reserved | 3 bytes | zero-filled |
| payload length | uint32 | exact byte length after the header |
| payload CRC-32 | uint32 | CRC of the payload bytes |

## Payload

The payload is a C-contiguous two-dimensional array with shape:

```text
[channel_count, samples_per_channel]
```

Each element is little-endian complex64:

```text
float32 I, float32 Q
```

This gives eight bytes per complex sample.

## Validation order

The receiver validates:

1. maximum total frame size
2. minimum header size
3. magic and protocol version
4. fixed header length
5. supported sample representation
6. nonzero dimensions and sample rate
7. declared payload length
8. payload length implied by shape and sample format
9. CRC-32

Only then is the original frame appended to the durable spool.
