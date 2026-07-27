from __future__ import annotations

import math

import numpy as np
from numpy.typing import NDArray


def generate_iq(
    *,
    rng: np.random.Generator,
    channels: int,
    samples_per_channel: int,
    sample_rate_hz: int,
    event_channel: int | None = None,
    event_frequency_hz: float = 2_000.0,
    event_amplitude: float = 6.0,
    noise_std: float = 1.0,
) -> NDArray[np.complex64]:
    if channels <= 0 or samples_per_channel <= 0 or sample_rate_hz <= 0:
        raise ValueError("channels, samples_per_channel, and sample_rate_hz must be positive")
    for name, value in {
        "event_frequency_hz": event_frequency_hz,
        "event_amplitude": event_amplitude,
        "noise_std": noise_std,
    }.items():
        if not math.isfinite(value):
            raise ValueError(f"{name} must be finite")
    if noise_std < 0 or event_amplitude < 0:
        raise ValueError("noise_std and event_amplitude must be nonnegative")
    nyquist = sample_rate_hz / 2.0
    if not -nyquist <= event_frequency_hz <= nyquist:
        raise ValueError(f"event_frequency_hz must lie within [-{nyquist}, {nyquist}]")

    real = rng.normal(0.0, noise_std, size=(channels, samples_per_channel))
    imag = rng.normal(0.0, noise_std, size=(channels, samples_per_channel))
    data = (real + 1j * imag).astype(np.complex64)

    if event_channel is not None:
        if not 0 <= event_channel < channels:
            raise ValueError("event_channel is outside the channel range")
        time_axis = np.arange(samples_per_channel, dtype=np.float64) / sample_rate_hz
        tone = event_amplitude * np.exp(2j * np.pi * event_frequency_hz * time_axis)
        data[event_channel] += tone.astype(np.complex64)

    return data
