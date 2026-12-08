"""Empirical Bayes shrinkage and causal smoothing for sparse cold-chain lanes."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.stream_stats.contracts import RunningMoments
from coldchain_drift_guard.stream_stats.service import compute_moments, merge_moments

from .contracts import (
    CausalObservation,
    EmpBayesConfig,
    EmpBayesError,
    EmpBayesErrorCode,
    LaneShrinkageEstimate,
)


def causal_ewma_series(
    observations: Sequence[CausalObservation],
    initial_value: float,
    alpha: float,
    enforce_sorted: bool = False,
) -> list[float]:
    """Compute strictly causal EWMA where output[i] uses only observations <= t_i."""
    if not (0.0 < alpha <= 1.0):
        raise EmpBayesError(
            EmpBayesErrorCode.INVALID_CONFIG,
            f"alpha must be in (0, 1], got {alpha}",
        )
    if not observations:
        return []

    if enforce_sorted:
        for idx in range(1, len(observations)):
            if observations[idx].event_ts_ms < observations[idx - 1].event_ts_ms:
                raise EmpBayesError(
                    EmpBayesErrorCode.CAUSAL_ORDER_VIOLATION,
                    (
                        f"Observation timestamp moved backward at index {idx}: "
                        f"{observations[idx].event_ts_ms} < {observations[idx - 1].event_ts_ms}"
                    ),
                )
        ordered = list(observations)
    else:
        ordered = sorted(observations, key=lambda o: (o.event_ts_ms, o.reading_id))

    result: list[float] = []
    ewma = float(initial_value)
    one_minus = 1.0 - alpha
    for obs in ordered:
        if not math.isfinite(obs.temp_c):
            raise EmpBayesError(
                EmpBayesErrorCode.INVALID_OBSERVATION,
                f"Non-finite observation temperature: {obs.temp_c!r}",
            )
        ewma = alpha * obs.temp_c + one_minus * ewma
        result.append(ewma)
    return result


class LaneEmpBayesService:
    """Combines fleet lane priors with observed telemetry via Empirical Bayes shrinkage."""

    def __init__(self, config: EmpBayesConfig | None = None) -> None:
        self._config = config or EmpBayesConfig()

    @property
    def config(self) -> EmpBayesConfig:
        return self._config

    def estimate(
        self,
        observations: Iterable[CausalObservation],
        baseline: LaneBaseline,
        historical_moments: RunningMoments | None = None,
        historical_soft_excursions: int = 0,
    ) -> LaneShrinkageEstimate:
        """Compute Empirical Bayes posterior mean, excursion rate, and causal EWMA."""
        obs_list = sorted(observations, key=lambda o: (o.event_ts_ms, o.reading_id))
        current_moments = compute_moments(o.temp_c for o in obs_list)
        combined = (
            merge_moments(historical_moments, current_moments)
            if historical_moments is not None
            else current_moments
        )

        n = combined.count
        soft_count = historical_soft_excursions + sum(
            1 for o in obs_list if o.is_soft_excursion
        )
        hard_count = sum(1 for o in obs_list if o.is_hard_excursion)

        n0 = baseline.prior_strength_n0
        prior_mean = baseline.prior_mean_c
        prior_var = baseline.prior_var_c
        alpha0 = baseline.prior_alpha0
        beta0 = baseline.prior_beta0

        if n == 0:
            shrinkage_weight = 0.0
            raw_mean = prior_mean
            posterior_mean = prior_mean
            posterior_var = prior_var
            raw_rate = 0.0
        else:
            shrinkage_weight = float(n) / (float(n) + n0)
            raw_mean = combined.mean
            posterior_mean = (
                shrinkage_weight * raw_mean + (1.0 - shrinkage_weight) * prior_mean
            )
            # Combine prior dispersion, within-sample sum of squares, and mean-shift term.
            mean_diff = raw_mean - prior_mean
            prior_ss = n0 * prior_var
            coupling_ss = (n0 * float(n) / (n0 + float(n))) * (mean_diff * mean_diff)
            posterior_var = (prior_ss + combined.m2 + coupling_ss) / (n0 + float(n))
            posterior_var = max(1e-9, posterior_var)
            raw_rate = float(soft_count) / float(n)

        post_alpha = alpha0 + float(soft_count)
        post_beta = beta0 + float(max(0, n - soft_count))
        post_denom = post_alpha + post_beta
        posterior_rate = post_alpha / post_denom
        rate_var = (post_alpha * post_beta) / (
            (post_denom * post_denom) * (post_denom + 1.0)
        )
        rate_std = math.sqrt(max(0.0, rate_var))
        posterior_rate_upper = min(
            1.0,
            posterior_rate + self._config.credible_z * rate_std,
        )

        ewma_values = causal_ewma_series(
            observations=obs_list,
            initial_value=prior_mean,
            alpha=self._config.ewma_alpha,
            enforce_sorted=True,
        )
        causal_ewma_c = ewma_values[-1] if ewma_values else prior_mean

        return LaneShrinkageEstimate(
            lane_id=baseline.lane_id,
            baseline_version=baseline.version,
            baseline_revision=baseline.revision,
            sample_count=n,
            soft_excursion_count=soft_count,
            hard_excursion_count=hard_count,
            is_sparse_lane=(n < self._config.sparse_sample_threshold),
            shrinkage_weight=shrinkage_weight,
            raw_mean_c=raw_mean,
            posterior_mean_c=posterior_mean,
            posterior_var_c=posterior_var,
            raw_excursion_rate=raw_rate,
            posterior_excursion_rate=posterior_rate,
            posterior_rate_upper=posterior_rate_upper,
            causal_ewma_c=causal_ewma_c,
            causal_ewma_series_len=len(ewma_values),
            max_temp_c=combined.max_value if n > 0 else None,
            min_temp_c=combined.min_value if n > 0 else None,
        )

    def estimate_prefix_series(
        self,
        observations: Sequence[CausalObservation],
        baseline: LaneBaseline,
    ) -> list[LaneShrinkageEstimate]:
        """Compute sequential causal prefix estimates without ever reading future timestamps."""
        ordered = sorted(observations, key=lambda o: (o.event_ts_ms, o.reading_id))
        snapshots: list[LaneShrinkageEstimate] = []
        prefix: list[CausalObservation] = []
        for obs in ordered:
            prefix.append(obs)
            snapshots.append(self.estimate(prefix, baseline))
        return snapshots
