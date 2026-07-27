from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from typing import Any

import numpy as np
from numpy.typing import NDArray

MAGIC = b"IQF1"
VERSION = 1
SAMPLE_FORMAT_COMPLEX64_LE = 1
FLAG_SYNTHETIC_EVENT = 1
SIGNED_INT64_MAX = (1 << 63) - 1
# Header fields are network-byte-order. The payload is explicitly little-endian complex64.
_HEADER = struct.Struct(">4sBBHIQQIIHHB3xII")
_COMPLEX64_LE = np.dtype("<c8")

ComplexArray = NDArray[np.complex64]


class FrameError(ValueError):
    """Raised when a binary frame is malformed or fails an integrity check."""


@dataclass(frozen=True, slots=True)
class FrameHeader:
    flags: int
    source_id: int
    sequence: int
    acquisition_ns: int
    sample_rate_hz: int
    channel_start: int
    channel_count: int
    samples_per_channel: int
    sample_format: int
    payload_length: int
    payload_crc32: int

    @property
    def header_length(self) -> int:
        return _HEADER.size


@dataclass(frozen=True, slots=True)
class IqFrame:
    header: FrameHeader
    samples: ComplexArray


def header_size() -> int:
    return _HEADER.size


def encode_frame(
    samples: NDArray[np.complexfloating[Any, Any]],
    *,
    source_id: int,
    sequence: int,
    acquisition_ns: int,
    sample_rate_hz: int,
    channel_start: int = 0,
    flags: int = 0,
) -> bytes:
    _validate_uint("source_id", source_id, 32)
    _validate_uint("sequence", sequence, 64, maximum=SIGNED_INT64_MAX)
    _validate_uint("acquisition_ns", acquisition_ns, 64, maximum=SIGNED_INT64_MAX)
    _validate_uint("sample_rate_hz", sample_rate_hz, 32, minimum=1)
    _validate_uint("channel_start", channel_start, 32)
    _validate_uint("flags", flags, 8)
    array = np.asarray(samples, dtype=_COMPLEX64_LE, order="C")
    if array.ndim != 2:
        raise FrameError(f"samples must have shape [channels, samples], got {array.shape}")

    channel_count, samples_per_channel = array.shape
    _validate_uint("channel_count", channel_count, 16, minimum=1)
    _validate_uint("samples_per_channel", samples_per_channel, 16, minimum=1)
    payload = array.tobytes(order="C")
    _validate_uint("payload_length", len(payload), 32)
    payload_crc32 = zlib.crc32(payload) & 0xFFFFFFFF
    header = _HEADER.pack(
        MAGIC,
        VERSION,
        flags,
        _HEADER.size,
        source_id,
        sequence,
        acquisition_ns,
        sample_rate_hz,
        channel_start,
        channel_count,
        samples_per_channel,
        SAMPLE_FORMAT_COMPLEX64_LE,
        len(payload),
        payload_crc32,
    )
    return header + payload


def decode_frame(raw: bytes, *, verify_crc: bool = True) -> IqFrame:
    if len(raw) < _HEADER.size:
        raise FrameError(f"frame shorter than {_HEADER.size}-byte header")
    (
        magic,
        version,
        flags,
        declared_header_length,
        source_id,
        sequence,
        acquisition_ns,
        sample_rate_hz,
        channel_start,
        channel_count,
        samples_per_channel,
        sample_format,
        payload_length,
        expected_crc32,
    ) = _HEADER.unpack_from(raw)
    if magic != MAGIC:
        raise FrameError(f"bad magic {magic!r}")
    if version != VERSION:
        raise FrameError(f"unsupported frame version {version}")
    if declared_header_length != _HEADER.size:
        raise FrameError(f"unexpected header length {declared_header_length}")
    if sample_format != SAMPLE_FORMAT_COMPLEX64_LE:
        raise FrameError(f"unsupported sample format {sample_format}")
    if sequence > SIGNED_INT64_MAX:
        raise FrameError(
            f"sequence exceeds signed 64-bit storage limit {SIGNED_INT64_MAX}: {sequence}"
        )
    if acquisition_ns > SIGNED_INT64_MAX:
        raise FrameError(
            "acquisition_ns exceeds signed 64-bit storage limit "
            f"{SIGNED_INT64_MAX}: {acquisition_ns}"
        )
    if sample_rate_hz == 0 or channel_count == 0 or samples_per_channel == 0:
        raise FrameError("sample rate and frame dimensions must be nonzero")
    payload = raw[declared_header_length:]
    if len(payload) != payload_length:
        raise FrameError(f"payload length mismatch: header={payload_length}, actual={len(payload)}")

    expected_length = channel_count * samples_per_channel * _COMPLEX64_LE.itemsize
    if payload_length != expected_length:
        raise FrameError(
            f"payload/shape mismatch: payload={payload_length}, expected={expected_length}"
        )
    if verify_crc:
        actual_crc32 = zlib.crc32(payload) & 0xFFFFFFFF
        if actual_crc32 != expected_crc32:
            raise FrameError(
                f"CRC mismatch: expected=0x{expected_crc32:08x}, actual=0x{actual_crc32:08x}"
            )
    samples = np.frombuffer(payload, dtype=_COMPLEX64_LE).reshape(
        channel_count, samples_per_channel
    )
    header = FrameHeader(
        flags=flags,
        source_id=source_id,
        sequence=sequence,
        acquisition_ns=acquisition_ns,
        sample_rate_hz=sample_rate_hz,
        channel_start=channel_start,
        channel_count=channel_count,
        samples_per_channel=samples_per_channel,
        sample_format=sample_format,
        payload_length=payload_length,
        payload_crc32=expected_crc32,
    )
    return IqFrame(header=header, samples=samples)


def corrupt_payload(raw: bytes) -> bytes:
    if len(raw) <= _HEADER.size:
        raise FrameError("cannot corrupt a frame without a payload")
    mutable = bytearray(raw)
    mutable[-1] ^= 0xFF
    return bytes(mutable)


def _validate_uint(
    name: str,
    value: int,
    bits: int,
    *,
    minimum: int = 0,
    maximum: int | None = None,
) -> None:
    upper_bound = (1 << bits) - 1 if maximum is None else maximum
    if not minimum <= value <= upper_bound:
        raise FrameError(f"{name} must be in [{minimum}, {upper_bound}], got {value}")
