"""Numerically stable thermal excursion probability calibration and OOD detection."""

from __future__ import annotations

import math
from typing import Sequence

from coldchain_drift_guard.unit_harmonizer.contracts import HarmonizedReading

from .contracts import (
    CalibrationConfig,
    CalibrationError,
    CalibrationErrorCode,
    ExcursionCalibration,
    OodTag,
    ReadingRiskScore,
)


def _check_finite(value: float, label: str = "logit") -> float:
    numeric = float(value)
    if not math.isfinite(numeric):
        raise CalibrationError(
            CalibrationErrorCode.NON_FINITE_LOGIT,
            f"{label} must be finite, got {value!r}",
        )
    return numeric


def stable_sigmoid(logit: float) -> float:
    """Overflow/underflow-safe logistic sigmoid valid for arbitrarily large |logit|."""
    z = _check_finite(logit)
    if z >= 0.0:
        if z > 709.0:
            return 1.0
        return 1.0 / (1.0 + math.exp(-z))
    if z < -709.0:
        return 0.0
    ez = math.exp(z)
    return ez / (1.0 + ez)


def stable_log_sigmoid(logit: float) -> float:
    """Overflow/underflow-safe log(sigmoid(logit)) avoiding log(0) or exp overflow."""
    z = _check_finite(logit)
    if z >= 0.0:
        if z > 709.0:
            return 0.0
        return -math.log1p(math.exp(-z))
    if z < -709.0:
        return z
    return z - math.log1p(math.exp(z))


def stable_softmax(logits: Sequence[float]) -> tuple[float, ...]:
    """Max-shifted softmax returning a finite probability simplex summing to 1.0."""
    if not logits:
        raise CalibrationError(
            CalibrationErrorCode.EMPTY_LOGITS,
            "logits sequence cannot be empty",
        )
    vals = [_check_finite(v, "softmax logit") for v in logits]
    peak = max(vals)
    shifted = [v - peak for v in vals]
    exps = [0.0 if s < -745.0 else math.exp(s) for s in shifted]
    denom = math.fsum(exps)
    if denom <= 0.0 or not math.isfinite(denom):
        uniform = 1.0 / float(len(vals))
        return tuple(uniform for _ in vals)
    return tuple(e / denom for e in exps)


class ExcursionProbService:
    """Calibrates cold-chain excursion risk probabilities and tags OOD chambers."""

    def __init__(self, config: CalibrationConfig | None = None) -> None:
        self._config = config or CalibrationConfig()

    @property
    def config(self) -> CalibrationConfig:
        return self._config

    def calibrate_logit(self, raw_logit: float) -> tuple[float, float, float]:
        """Scale a raw logit by temperature and return (scaled_logit, prob, log_prob)."""
        z = _check_finite(raw_logit)
        scaled = z / self._config.temperature_scale
        return scaled, stable_sigmoid(scaled), stable_log_sigmoid(scaled)

    def evaluate_stream(
        self,
        readings: Sequence[HarmonizedReading],
        baseline_version: int,
        baseline_revision: int,
    ) -> ExcursionCalibration:
        """Compute calibrated excursion probabilities and OOD tags for a reading stream."""
        if not readings:
            return ExcursionCalibration(
                baseline_version=baseline_version,
                baseline_revision=baseline_revision,
                sample_count=0,
                max_probability=0.0,
                mean_probability=0.0,
                sustained_probability=0.0,
                max_raw_logit=self._config.intercept,
                severity_distribution=(1.0, 0.0, 0.0),
                ood_detected=False,
                ood_tags=(),
                ood_reading_ids=(),
                reading_scores=(),
            )

        ordered = sorted(readings, key=lambda r: (r.event_ts_ms, r.reading_id))
        last_by_probe: dict[str, HarmonizedReading] = {}
        scores: list[ReadingRiskScore] = []
        all_ood_tags: set[OodTag] = set()
        ood_reading_ids: list[str] = []

        for item in ordered:
            tags: list[OodTag] = []
            if (
                item.celsius_calibrated < self._config.ood_min_c
                or item.celsius_calibrated > self._config.ood_max_c
            ):
                tags.append(OodTag.EXTREME_PHYSICAL_TEMP)

            abs_dev = abs(item.normalized_deviation)
            if abs_dev > self._config.ood_abs_dev_limit:
                tags.append(OodTag.EXTREME_ZONE_DEVIATION)

            gradient_c_per_hr = 0.0
            prev = last_by_probe.get(item.probe_id)
            if prev is not None:
                dt_ms = item.event_ts_ms - prev.event_ts_ms
                d_temp = abs(item.celsius_calibrated - prev.celsius_calibrated)
                if dt_ms > 0:
                    raw_grad = d_temp / (float(dt_ms) / 3_600_000.0)
                    if d_temp >= self._config.gradient_deadband_c:
                        gradient_c_per_hr = max(
                            0.0, raw_grad - self._config.gradient_baseline_c_per_hr
                        )
                    if (
                        dt_ms <= self._config.shock_window_ms
                        and d_temp >= self._config.shock_jump_c
                    ):
                        tags.append(OodTag.THERMAL_SHOCK_GRADIENT)
            last_by_probe[item.probe_id] = item

            # Bound gradient contribution cleanly while preserving extreme sensitivity.
            capped_grad = min(gradient_c_per_hr, 120.0)
            raw_logit = (
                self._config.intercept
                + self._config.weight_abs_dev * abs_dev
                + (self._config.weight_hard_flag if item.is_hard_excursion else 0.0)
                + self._config.weight_gradient_c_per_hr * capped_grad
            )
            if abs(raw_logit) > self._config.extreme_logit_limit:
                tags.append(OodTag.EXTREME_LOGIT_SCALE)

            scaled_logit, prob, log_prob = self.calibrate_logit(raw_logit)
            if tags:
                all_ood_tags.update(tags)
                ood_reading_ids.append(item.reading_id)

            scores.append(
                ReadingRiskScore(
                    reading_id=item.reading_id,
                    event_ts_ms=item.event_ts_ms,
                    raw_logit=raw_logit,
                    scaled_logit=scaled_logit,
                    probability=prob,
                    log_probability=log_prob,
                    ood_tags=tuple(tags),
                )
            )

        probs = [s.probability for s in scores]
        max_prob = max(probs)
        mean_prob = math.fsum(probs) / float(len(probs))
        # Sustained probability: average of top 30% riskiest readings (at least 1).
        top_k = max(1, int(math.ceil(0.30 * len(probs))))
        top_probs = sorted(probs, reverse=True)[:top_k]
        sustained_prob = math.fsum(top_probs) / float(len(top_probs))
        max_raw_logit = max(s.raw_logit for s in scores)

        # 3-class calibrated severity simplex: (normal, elevated, critical).
        severity_logits = (
            1.8 - 2.6 * sustained_prob,
            -0.4 + 2.2 * sustained_prob - 1.0 * max_prob,
            -2.4 + 4.4 * max_prob + (1.5 if all_ood_tags else 0.0),
        )
        severity_dist = stable_softmax(severity_logits)

        return ExcursionCalibration(
            baseline_version=baseline_version,
            baseline_revision=baseline_revision,
            sample_count=len(scores),
            max_probability=max_prob,
            mean_probability=mean_prob,
            sustained_probability=sustained_prob,
            max_raw_logit=max_raw_logit,
            severity_distribution=(
                severity_dist[0],
                severity_dist[1],
                severity_dist[2],
            ),
            ood_detected=bool(all_ood_tags),
            ood_tags=tuple(sorted(all_ood_tags, key=lambda t: t.value)),
            ood_reading_ids=tuple(ood_reading_ids),
            reading_scores=tuple(scores),
        )
