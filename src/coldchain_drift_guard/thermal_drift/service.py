"""Sliding-window PSI/JSD and causal CUSUM drift detector with zero-bin protection."""

from __future__ import annotations

import math
from typing import Any, Sequence

from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.unit_harmonizer.contracts import HarmonizedReading

from .contracts import (
    DriftConfig,
    DriftError,
    DriftErrorCode,
    DriftSeverity,
    ThermalDriftReport,
)


def _normalize_smoothed(weights: Sequence[float], smooth_eps: float) -> tuple[float, ...]:
    """Add strictly positive smoothing to every bin and normalize onto the simplex."""
    if not weights:
        raise DriftError(DriftErrorCode.INVALID_HISTOGRAM, "Histogram weights cannot be empty")
    if smooth_eps <= 0.0:
        raise DriftError(DriftErrorCode.INVALID_CONFIG, "smooth_eps must be > 0")
    cleaned = [max(0.0, float(w)) + smooth_eps for w in weights]
    total = math.fsum(cleaned)
    return tuple(val / total for val in cleaned)


def compute_smoothed_psi(
    expected_probs: Sequence[float],
    observed_counts: Sequence[float],
    smooth_eps: float = 1e-4,
) -> float:
    """Compute Population Stability Index safely even when observed bins are empty."""
    if len(expected_probs) != len(observed_counts):
        raise DriftError(
            DriftErrorCode.INVALID_HISTOGRAM,
            "expected_probs and observed_counts must have identical length",
        )
    p = _normalize_smoothed(expected_probs, smooth_eps)
    q = _normalize_smoothed(observed_counts, smooth_eps)
    terms = [(qi - pi) * math.log(qi / pi) for pi, qi in zip(p, q)]
    psi = math.fsum(terms)
    return 0.0 if psi < 0.0 else psi


def compute_smoothed_jsd(
    expected_probs: Sequence[float],
    observed_counts: Sequence[float],
    smooth_eps: float = 1e-4,
) -> float:
    """Compute bounded Jensen-Shannon Divergence in [0, ln(2)] immune to zero bins."""
    if len(expected_probs) != len(observed_counts):
        raise DriftError(
            DriftErrorCode.INVALID_HISTOGRAM,
            "expected_probs and observed_counts must have identical length",
        )
    p = _normalize_smoothed(expected_probs, smooth_eps)
    q = _normalize_smoothed(observed_counts, smooth_eps)
    m = tuple(0.5 * (pi + qi) for pi, qi in zip(p, q))
    kl_pm = math.fsum(pi * math.log(pi / mi) for pi, mi in zip(p, m))
    kl_qm = math.fsum(qi * math.log(qi / mi) for qi, mi in zip(q, m))
    jsd = 0.5 * (kl_pm + kl_qm)
    return 0.0 if jsd < 0.0 else jsd


def _assign_bin(value: float, edges: Sequence[float]) -> int:
    """Map a deviation value into len(edges) fixed histogram bins."""
    num_bins = len(edges)
    for idx in range(num_bins - 1):
        if value < edges[idx + 1]:
            return idx
    return num_bins - 1


def detect_compressor_oscillation(
    window: Sequence[HarmonizedReading],
    config: DriftConfig,
) -> dict[str, Any]:
    """Recognize repeated compressor cycling: alternating swings that hug band edges.

    The pattern is a temperature trace that repeatedly reverses direction between
    points close to the configured low/high limits (zone-normalized deviation near
    +/-1). Such a trace can stay formally inside the band on every sample, so the
    PSI/JSD ``all_normal`` guard and one-sided CUSUM may under-report it; this
    dedicated signature guarantees a WARNING-level drift ruling.
    """
    if len(window) < 3:
        return {
            "oscillation_detected": False,
            "oscillation_reversals": 0,
            "oscillation_cycles": 0,
            "bound_hug_count": 0,
            "oscillation_amplitude_c": 0.0,
        }

    norm = [float(item.normalized_deviation) for item in window]
    temps = [float(item.celsius_calibrated) for item in window]

    bound_hugs = sum(1 for value in norm if abs(value) >= config.oscillation_hug_norm)

    # Count qualified alternating swings and direction reversals.
    qualified_swing: list[bool] = [False] * len(window)
    amplitudes: list[float] = []
    for i in range(1, len(window)):
        swing_norm = abs(norm[i] - norm[i - 1])
        if swing_norm >= config.oscillation_min_swing_norm:
            qualified_swing[i] = True
            amplitudes.append(abs(temps[i] - temps[i - 1]))

    reversals = 0
    for i in range(2, len(window)):
        into_current = norm[i] - norm[i - 1]
        into_previous = norm[i - 1] - norm[i - 2]
        if (
            qualified_swing[i]
            and qualified_swing[i - 1]
            and into_current * into_previous < 0.0
        ):
            reversals += 1

    amplitude_c = max(amplitudes) if amplitudes else 0.0
    detected = (
        reversals >= config.oscillation_min_reversals
        and bound_hugs >= config.oscillation_min_bound_hugs
    )
    return {
        "oscillation_detected": detected,
        "oscillation_reversals": reversals,
        "oscillation_cycles": reversals // 2,
        "bound_hug_count": bound_hugs,
        "oscillation_amplitude_c": amplitude_c,
    }


class ThermalDriftService:
    """Evaluates sliding-window distributional drift and causal CUSUM shifts."""

    def __init__(self, config: DriftConfig | None = None) -> None:
        self._config = config or DriftConfig()

    @property
    def config(self) -> DriftConfig:
        return self._config

    def _prepare_causal_sequence(
        self,
        readings: Sequence[HarmonizedReading],
        enforce_causal_input: bool,
    ) -> list[HarmonizedReading]:
        if enforce_causal_input:
            for idx in range(1, len(readings)):
                if readings[idx].event_ts_ms < readings[idx - 1].event_ts_ms:
                    raise DriftError(
                        DriftErrorCode.CAUSAL_ORDER_VIOLATION,
                        (
                            f"Backward timestamp at index {idx}: "
                            f"{readings[idx].event_ts_ms} < {readings[idx - 1].event_ts_ms}"
                        ),
                    )
            return list(readings)
        return sorted(readings, key=lambda r: (r.event_ts_ms, r.reading_id))

    def detect(
        self,
        readings: Sequence[HarmonizedReading],
        baseline: LaneBaseline,
        enforce_causal_input: bool = False,
    ) -> ThermalDriftReport:
        """Compute PSI, JSD, and two-sided causal CUSUM over the active sliding window."""
        ordered = self._prepare_causal_sequence(readings, enforce_causal_input)
        num_bins = len(baseline.bin_edges)

        if not ordered:
            base_norm = _normalize_smoothed(baseline.bin_probs, self._config.smooth_eps)
            return ThermalDriftReport(
                lane_id=baseline.lane_id,
                baseline_version=baseline.version,
                baseline_revision=baseline.revision,
                window_count=0,
                total_evaluated=0,
                latest_event_ts_ms=0,
                psi=0.0,
                jsd=0.0,
                cusum_pos=0.0,
                cusum_neg=0.0,
                cusum_max=0.0,
                empty_bin_count=num_bins,
                observed_bin_probs=base_norm,
                severity=DriftSeverity.STABLE,
                drift_detected=False,
                causal_verified=True,
            )

        window = ordered[-self._config.window_size :]
        counts = [0.0] * num_bins
        prior_std = math.sqrt(max(baseline.prior_var_c, 1e-6))

        cusum_pos = 0.0
        cusum_neg = 0.0
        max_cusum = 0.0

        for item in window:
            dev_c = item.celsius_calibrated - baseline.prior_mean_c
            b_idx = _assign_bin(dev_c, baseline.bin_edges)
            counts[b_idx] += 1.0

            std_dev = dev_c / prior_std
            cusum_pos = max(0.0, cusum_pos + (std_dev - self._config.cusum_k))
            cusum_neg = max(0.0, cusum_neg + (-std_dev - self._config.cusum_k))
            if cusum_pos > max_cusum:
                max_cusum = cusum_pos
            if cusum_neg > max_cusum:
                max_cusum = cusum_neg

        empty_bins = sum(1 for c in counts if c == 0.0)
        obs_probs = _normalize_smoothed(counts, self._config.smooth_eps)
        psi = compute_smoothed_psi(baseline.bin_probs, counts, self._config.smooth_eps)
        jsd = compute_smoothed_jsd(baseline.bin_probs, counts, self._config.smooth_eps)

        # For tiny windows below minimum histogram support, damp PSI/JSD alarm sensitivity
        # so an all-normal 2-point window doesn't trip histogram alerts while CUSUM still fires.
        sufficient_bins = len(window) >= self._config.min_window_samples_for_psi

        # Check whether the window is entirely inside normal tight bounds (all-normal guard).
        all_normal = all(
            (not item.is_soft_excursion) and (not item.is_hard_excursion)
            for item in window
        )

        if max_cusum >= self._config.cusum_h:
            severity = DriftSeverity.ALERT
        elif sufficient_bins and not all_normal and (
            psi >= self._config.psi_alert or jsd >= self._config.jsd_alert
        ):
            severity = DriftSeverity.ALERT
        elif max_cusum >= (0.65 * self._config.cusum_h) or (
            sufficient_bins
            and not all_normal
            and (psi >= self._config.psi_warn or jsd >= self._config.jsd_warn)
        ):
            severity = DriftSeverity.WARNING
        else:
            severity = DriftSeverity.STABLE

        # Dedicated compressor-cycling signature: repeated edge-hugging swings
        # must surface as at least a WARNING even when every sample is in-band and
        # the distribution/CUSUM guards are dampened by the all-normal guard.
        oscillation = detect_compressor_oscillation(window, self._config)
        if oscillation["oscillation_detected"] and severity == DriftSeverity.STABLE:
            severity = DriftSeverity.WARNING

        return ThermalDriftReport(
            lane_id=baseline.lane_id,
            baseline_version=baseline.version,
            baseline_revision=baseline.revision,
            window_count=len(window),
            total_evaluated=len(ordered),
            latest_event_ts_ms=ordered[-1].event_ts_ms,
            psi=psi,
            jsd=jsd,
            cusum_pos=cusum_pos,
            cusum_neg=cusum_neg,
            cusum_max=max_cusum,
            empty_bin_count=empty_bins,
            observed_bin_probs=obs_probs,
            severity=severity,
            drift_detected=(severity != DriftSeverity.STABLE),
            causal_verified=True,
            oscillation_detected=oscillation["oscillation_detected"],
            oscillation_reversals=oscillation["oscillation_reversals"],
            oscillation_cycles=oscillation["oscillation_cycles"],
            bound_hug_count=oscillation["bound_hug_count"],
            oscillation_amplitude_c=oscillation["oscillation_amplitude_c"],
        )

    def evaluate_causal_prefix(
        self,
        readings: Sequence[HarmonizedReading],
        baseline: LaneBaseline,
        cutoff_ts_ms: int,
    ) -> ThermalDriftReport:
        """Evaluate drift strictly up to cutoff_ts_ms, excluding all future readings."""
        prefix = [r for r in readings if r.event_ts_ms <= cutoff_ts_ms]
        return self.detect(prefix, baseline, enforce_causal_input=False)
