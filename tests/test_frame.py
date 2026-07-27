from __future__ import annotations

import numpy as np
import pytest

from iq_streaming_demo.frame import FrameError, corrupt_payload, decode_frame, encode_frame


def test_frame_round_trip() -> None:
    rng = np.random.default_rng(7)
    samples = (rng.normal(size=(4, 64)) + 1j * rng.normal(size=(4, 64))).astype(
        np.complex64
    )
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
