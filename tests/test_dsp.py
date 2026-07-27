from __future__ import annotations

import numpy as np

from iq_streaming_demo.dsp import DspConfig, detect_band_energy
from iq_streaming_demo.frame import decode_frame, encode_frame
from iq_streaming_demo.synthetic import generate_iq


def _frame(event_channel: int | None, seed: int = 1):
    samples = generate_iq(
        rng=np.random.default_rng(seed),
        channels=8,
        samples_per_channel=512,
        sample_rate_hz=20_000,
        event_channel=event_channel,
        event_frequency_hz=2_000.0,
        event_amplitude=8.0,
    )
    return decode_frame(
        encode_frame(
            samples,
            source_id=1,
            sequence=5,
            acquisition_ns=0,
            sample_rate_hz=20_000,
            channel_start=100,
        )
    )


def test_detector_finds_injected_tone_channel() -> None:
    result = detect_band_energy(_frame(3), DspConfig(threshold_db=12.0))
    assert result.detected
    assert result.absolute_channel == 103
    assert result.max_score_db > 12.0


def test_noise_frame_is_below_conservative_threshold() -> None:
    result = detect_band_energy(_frame(None, seed=22), DspConfig(threshold_db=18.0))
    assert not result.detected
