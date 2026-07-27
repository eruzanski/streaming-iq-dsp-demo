# I/Q frame wire protocol

Each ZeroMQ publication is a multipart message:

1. UTF-8 topic frame, for example `iq.raw`
2. binary I/Q frame

ZeroMQ's subscription API performs prefix matching. The capture service subscribes to the configured
prefix because that is the transport API, then enforces an exact byte-for-byte topic match before a
message can be decoded or persisted. A topic such as `iq.raw.extra` is therefore rejected when the
configured topic is `iq.raw`.

## Header

Header fields use network byte order. The current fixed header is 52 bytes.

| Field | Type | Meaning |
|---|---:|---|
| magic | 4 bytes | `IQF1` |
| version | uint8 | protocol version, currently 1 |
| flags | uint8 | bit flags; bit 0 identifies a synthetic injected event |
| header length | uint16 | fixed header size |
| source ID | uint32 | instrument or logical source |
| sequence | uint64 on wire | monotonically increasing source sequence, constrained to `0..2^63-1` |
| acquisition time | uint64 on wire | Unix epoch nanoseconds, constrained to `0..2^63-1` |
| sample rate | uint32 | samples per second for each channel |
| channel start | uint32 | first logical spatial channel represented in the frame |
| channel count | uint16 | number of contiguous channels |
| samples per channel | uint16 | temporal samples in each channel |
| sample format | uint8 | 1 = little-endian complex64 |
| reserved | 3 bytes | zero-filled |
| payload length | uint32 | exact byte length after the header |
| payload CRC-32 | uint32 | CRC of the payload bytes |

The sequence and acquisition fields retain their existing unsigned 64-bit wire layout, but version 1
of the application contract deliberately limits them to the nonnegative signed 64-bit range. This
keeps the wire representation compatible while making every accepted frame exactly representable by
SQLite `INTEGER` and by common downstream signed 64-bit timestamp/sequence types.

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

The receiver enforces:

1. a ZeroMQ `MAXMSGSIZE` limit before payload delivery to the application
2. an exact topic match after the transport's prefix subscription
3. exactly two multipart frames
4. maximum application frame size as defense in depth
5. minimum header size
6. magic and protocol version
7. fixed header length
8. supported sample representation
9. signed 64-bit application limits for sequence and acquisition time
10. nonzero dimensions and sample rate
11. declared payload length
12. payload length implied by shape and sample format
13. CRC-32

Only then is the original frame appended to the durable spool.
