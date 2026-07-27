from __future__ import annotations

import math

import numpy as np
import pytest

from iq_streaming_demo.dsp import (
    DspConfig,
    DspConfigurationError,
    DspFrameError,
    clear_dsp_plan_cache,
    detect_band_energy,
    get_dsp_plan,
)
from iq_streaming_demo.frame import decode_frame, encode_frame
from iq_streaming_demo.synthetic import generate_iq


def _frame(
    event_channel: int | None,
    *,
    event_frequency_hz: float = 2_000.0,
    seed: int = 1,
):
    samples = generate_iq(
        rng=np.random.default_rng(seed),
        channels=8,
        samples_per_channel=512,
        sample_rate_hz=20_000,
        event_channel=event_channel,
        event_frequency_hz=event_frequency_hz,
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


def test_detector_finds_positive_frequency_tone_channel() -> None:
    result = detect_band_energy(
        _frame(3, event_frequency_hz=2_000.0),
        DspConfig(band_low_hz=1_500.0, band_high_hz=2_500.0, threshold_db=12.0),
    )
    assert result.detected
    assert result.absolute_channel == 103
    assert result.max_score_db > 12.0


def test_detector_finds_negative_frequency_tone_channel() -> None:
    result = detect_band_energy(
        _frame(5, event_frequency_hz=-2_000.0),
        DspConfig(band_low_hz=-2_500.0, band_high_hz=-1_500.0, threshold_db=12.0),
    )
    assert result.detected
    assert result.absolute_channel == 105
    assert result.max_score_db > 12.0


def test_noise_frame_is_below_conservative_threshold() -> None:
    result = detect_band_energy(_frame(None, seed=22), DspConfig(threshold_db=18.0))
    assert not result.detected


@pytest.mark.parametrize("bad_value", [math.nan, math.inf, -math.inf])
def test_rejects_nonfinite_configuration_values(bad_value: float) -> None:
    with pytest.raises(DspConfigurationError, match="must be finite"):
        DspConfig(band_low_hz=bad_value).validate_static()
    with pytest.raises(DspConfigurationError, match="must be finite"):
        DspConfig(band_high_hz=bad_value).validate_static()
    with pytest.raises(DspConfigurationError, match="must be finite"):
        DspConfig(threshold_db=bad_value).validate_static()


@pytest.mark.parametrize("bad_value", [complex(math.nan, 0.0), complex(math.inf, 0.0)])
def test_rejects_nonfinite_iq_samples(bad_value: complex) -> None:
    valid = _frame(None)
    samples = valid.samples.copy()
    samples[0, 0] = bad_value
    frame = decode_frame(
        encode_frame(
            samples,
            source_id=valid.header.source_id,
            sequence=valid.header.sequence,
            acquisition_ns=valid.header.acquisition_ns,
            sample_rate_hz=valid.header.sample_rate_hz,
            channel_start=valid.header.channel_start,
        )
    )
    with pytest.raises(DspFrameError, match="NaN or infinite"):
        detect_band_energy(frame)


def test_dsp_plan_is_cached_by_shape_rate_and_band() -> None:
    clear_dsp_plan_cache()
    first = get_dsp_plan(20_000, 512, -2_500.0, -1_500.0)
    second = get_dsp_plan(20_000, 512, -2_500.0, -1_500.0)
    different_band = get_dsp_plan(20_000, 512, 1_500.0, 2_500.0)

    assert first is second
    assert first is not different_band
    assert get_dsp_plan.cache_info().hits >= 1
