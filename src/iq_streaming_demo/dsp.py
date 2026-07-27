from __future__ import annotations

import math
import time
from dataclasses import dataclass
from functools import lru_cache

import numpy as np
from numpy.typing import NDArray

from .frame import IqFrame


class DspError(ValueError):
    """Base class for deterministic DSP validation and processing errors."""


class DspConfigurationError(DspError):
    """Raised when the configured detector parameters are invalid."""


class DspFrameError(DspError):
    """Raised when a decoded frame cannot be processed safely."""


@dataclass(frozen=True, slots=True)
class DspConfig:
    band_low_hz: float = 1_500.0
    band_high_hz: float = 2_500.0
    threshold_db: float = 12.0

    def validate_static(self) -> None:
        values = {
            "band_low_hz": self.band_low_hz,
            "band_high_hz": self.band_high_hz,
            "threshold_db": self.threshold_db,
        }
        for name, value in values.items():
            if not math.isfinite(value):
                raise DspConfigurationError(f"{name} must be finite, got {value!r}")
        if self.band_low_hz >= self.band_high_hz:
            raise DspConfigurationError(
                "DSP band must satisfy band_low_hz < band_high_hz; "
                f"got [{self.band_low_hz}, {self.band_high_hz}]"
            )

    def validate_for_sample_rate(self, sample_rate_hz: int) -> None:
        self.validate_static()
        if sample_rate_hz <= 0:
            raise DspFrameError(f"sample_rate_hz must be positive, got {sample_rate_hz}")
        nyquist = sample_rate_hz / 2.0
        if not -nyquist <= self.band_low_hz < self.band_high_hz <= nyquist:
            raise DspFrameError(
                "DSP band must lie within signed Nyquist limits and satisfy low < high; "
                f"got [{self.band_low_hz}, {self.band_high_hz}] with limits "
                f"[-{nyquist}, {nyquist}]"
            )


@dataclass(frozen=True, slots=True)
class DspResult:
    source_id: int
    sequence: int
    absolute_channel: int
    max_score_db: float
    detected: bool
    processing_ns: int


@dataclass(frozen=True, slots=True)
class DspPlan:
    window: NDArray[np.float32]
    in_band: NDArray[np.bool_]
    out_of_band: NDArray[np.bool_]


@lru_cache(maxsize=128)
def get_dsp_plan(
    sample_rate_hz: int,
    samples_per_channel: int,
    band_low_hz: float,
    band_high_hz: float,
) -> DspPlan:
    """Build and cache immutable FFT assets for one frame shape and signed band."""
    config = DspConfig(band_low_hz=band_low_hz, band_high_hz=band_high_hz)
    config.validate_for_sample_rate(sample_rate_hz)
    if samples_per_channel <= 0:
        raise DspFrameError(f"samples_per_channel must be positive, got {samples_per_channel}")

    frequencies = np.fft.fftfreq(samples_per_channel, d=1.0 / sample_rate_hz)
    in_band = (frequencies >= band_low_hz) & (frequencies <= band_high_hz)
    out_of_band = ~in_band
    if np.count_nonzero(in_band) < 2:
        raise DspFrameError("configured band does not contain at least two FFT bins")
    if np.count_nonzero(out_of_band) < 2:
        raise DspFrameError("configured out-of-band reference has fewer than two FFT bins")

    window = np.hanning(samples_per_channel).astype(np.float32)
    window.setflags(write=False)
    in_band.setflags(write=False)
    out_of_band.setflags(write=False)
    return DspPlan(window=window, in_band=in_band, out_of_band=out_of_band)


def clear_dsp_plan_cache() -> None:
    """Clear cached plans; intended for tests and controlled reconfiguration."""
    get_dsp_plan.cache_clear()


def detect_band_energy(frame: IqFrame, config: DspConfig | None = None) -> DspResult:
    selected = config or DspConfig()
    selected.validate_for_sample_rate(frame.header.sample_rate_hz)

    started_ns = time.perf_counter_ns()
    samples = np.asarray(frame.samples, dtype=np.complex64)
    expected_shape = (
        frame.header.channel_count,
        frame.header.samples_per_channel,
    )
    if samples.ndim != 2 or samples.shape != expected_shape:
        raise DspFrameError(
            f"sample shape {samples.shape} does not match frame header {expected_shape}"
        )
    if not bool(np.all(np.isfinite(samples))):
        raise DspFrameError("frame contains NaN or infinite I/Q samples")

    plan = get_dsp_plan(
        frame.header.sample_rate_hz,
        frame.header.samples_per_channel,
        selected.band_low_hz,
        selected.band_high_hz,
    )
    centered = samples - samples.mean(axis=1, keepdims=True)
    spectrum = np.fft.fft(centered * plan.window[None, :], axis=1)
    power = np.square(np.abs(spectrum))

    minimum_power = np.finfo(np.float64).tiny
    signal_power = np.maximum(power[:, plan.in_band].mean(axis=1), minimum_power)
    noise_power = np.maximum(np.median(power[:, plan.out_of_band], axis=1), minimum_power)
    score_db = 10.0 * np.log10(signal_power / noise_power)
    if not bool(np.all(np.isfinite(score_db))):
        raise DspFrameError("DSP produced a non-finite detection score")

    relative_channel = int(np.argmax(score_db))
    max_score_db = float(score_db[relative_channel])
    processing_ns = time.perf_counter_ns() - started_ns
    return DspResult(
        source_id=frame.header.source_id,
        sequence=frame.header.sequence,
        absolute_channel=frame.header.channel_start + relative_channel,
        max_score_db=max_score_db,
        detected=max_score_db >= selected.threshold_db,
        processing_ns=processing_ns,
    )
