from __future__ import annotations

import struct

import numpy as np
import pytest

from iq_streaming_demo.frame import (
    SIGNED_INT64_MAX,
    FrameError,
    corrupt_payload,
    decode_frame,
    encode_frame,
)


def test_frame_round_trip() -> None:
    rng = np.random.default_rng(7)
    samples = (rng.normal(size=(4, 64)) + 1j * rng.normal(size=(4, 64))).astype(np.complex64)
    raw = encode_frame(
        samples,
        source_id=9,
        sequence=123,
        acquisition_ns=456,
        sample_rate_hz=20_000,
        channel_start=100,
    )
    decoded = decode_frame(raw)

    assert decoded.header.source_id == 9
    assert decoded.header.sequence == 123
    assert decoded.header.channel_start == 100
    assert decoded.header.channel_count == 4
    assert decoded.header.samples_per_channel == 64
    np.testing.assert_array_equal(decoded.samples, samples)


def test_crc_detects_corruption() -> None:
    samples = np.ones((2, 16), dtype=np.complex64)
    raw = encode_frame(
        samples,
        source_id=1,
        sequence=1,
        acquisition_ns=1,
        sample_rate_hz=10_000,
    )
    with pytest.raises(FrameError, match="CRC mismatch"):
        decode_frame(corrupt_payload(raw))


def test_rejects_non_matrix() -> None:
    with pytest.raises(FrameError, match="shape"):
        encode_frame(
            np.ones(4, dtype=np.complex64),
            source_id=1,
            sequence=1,
            acquisition_ns=1,
            sample_rate_hz=1,
        )


def test_rejects_truncated_payload() -> None:
    raw = encode_frame(
        np.ones((2, 16), dtype=np.complex64),
        source_id=1,
        sequence=1,
        acquisition_ns=1,
        sample_rate_hz=10_000,
    )
    with pytest.raises(FrameError, match="payload length mismatch"):
        decode_frame(raw[:-1])


def test_signed_64_bit_storage_boundary_is_accepted() -> None:
    raw = encode_frame(
        np.ones((1, 4), dtype=np.complex64),
        source_id=1,
        sequence=SIGNED_INT64_MAX,
        acquisition_ns=SIGNED_INT64_MAX,
        sample_rate_hz=10_000,
    )
    decoded = decode_frame(raw)
    assert decoded.header.sequence == SIGNED_INT64_MAX
    assert decoded.header.acquisition_ns == SIGNED_INT64_MAX


def test_encode_rejects_values_above_signed_64_bit_storage_boundary() -> None:
    with pytest.raises(FrameError, match="sequence"):
        encode_frame(
            np.ones((1, 4), dtype=np.complex64),
            source_id=1,
            sequence=SIGNED_INT64_MAX + 1,
            acquisition_ns=1,
            sample_rate_hz=10_000,
        )
    with pytest.raises(FrameError, match="acquisition_ns"):
        encode_frame(
            np.ones((1, 4), dtype=np.complex64),
            source_id=1,
            sequence=1,
            acquisition_ns=SIGNED_INT64_MAX + 1,
            sample_rate_hz=10_000,
        )


def test_decode_rejects_unsigned_wire_value_above_storage_boundary() -> None:
    raw = bytearray(
        encode_frame(
            np.ones((1, 4), dtype=np.complex64),
            source_id=1,
            sequence=1,
            acquisition_ns=1,
            sample_rate_hz=10_000,
        )
    )
    sequence_offset = 4 + 1 + 1 + 2 + 4
    struct.pack_into(">Q", raw, sequence_offset, SIGNED_INT64_MAX + 1)
    with pytest.raises(FrameError, match="signed 64-bit storage limit"):
        decode_frame(bytes(raw))
