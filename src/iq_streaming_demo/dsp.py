from __future__ import annotations

import time
from dataclasses import dataclass

import numpy as np

from .frame import IqFrame


@dataclass(frozen=True, slots=True)
class DspConfig:
    band_low_hz: float = 1_500.0
    band_high_hz: float = 2_500.0
    threshold_db: float = 12.0

    def validate(self, sample_rate_hz: int) -> None:
        nyquist = sample_rate_hz / 2.0
        if not 0 <= self.band_low_hz < self.band_high_hz <= nyquist:
            raise ValueError(
                "DSP band must satisfy 0 <= low < high <= Nyquist; "
                f"got [{self.band_low_hz}, {self.band_high_hz}] and Nyquist {nyquist}"
            )


@dataclass(frozen=True, slots=True)
class DspResult:
    source_id: int
    sequence: int
    absolute_channel: int
    max_score_db: float
    detected: bool
    processing_ns: int


def detect_band_energy(frame: IqFrame, config: DspConfig | None = None) -> DspResult:
    selected = config or DspConfig()
    selected.validate(frame.header.sample_rate_hz)

    started_ns = time.perf_counter_ns()
    samples = np.asarray(frame.samples, dtype=np.complex64)

    centered = samples - samples.mean(axis=1, keepdims=True)
    window = np.hanning(centered.shape[1]).astype(np.float32)
    spectrum = np.fft.fft(centered * window[None, :], axis=1)
    power = np.abs(spectrum) ** 2

    frequencies = np.fft.fftfreq(
        centered.shape[1], d=1.0 / frame.header.sample_rate_hz
    )
    positive = frequencies >= 0
    in_band = positive & (frequencies >= selected.band_low_hz) & (
        frequencies <= selected.band_high_hz
    )
    out_of_band = positive & ~in_band

    if np.count_nonzero(in_band) < 2 or np.count_nonzero(out_of_band) < 2:
        raise ValueError("configured band does not contain enough FFT bins")

    signal_power = power[:, in_band].mean(axis=1)
    noise_power = np.median(power[:, out_of_band], axis=1) + np.finfo(float).eps
    score_db = 10.0 * np.log10(signal_power / noise_power)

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
