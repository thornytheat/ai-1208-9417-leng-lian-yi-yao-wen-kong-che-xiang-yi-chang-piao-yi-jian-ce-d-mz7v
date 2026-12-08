"""Online moment estimator with anchor-shifted Chan merge and zero-variance guards."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from .contracts import (
    MomentSnapshot,
    RunningMoments,
    StatsError,
    StatsErrorCode,
    ZScoreEvaluation,
)


def _validate_sample(value: float) -> float:
    numeric = float(value)
    if not math.isfinite(numeric):
        raise StatsError(
            StatsErrorCode.NON_FINITE_SAMPLE,
            f"Sample value must be finite, got {value!r}",
        )
    return numeric


def update_moments(state: RunningMoments, value: float) -> RunningMoments:
    """Incorporate a single finite sample into an anchor-shifted RunningMoments state."""
    x = _validate_sample(value)
    if state.count == 0:
        return RunningMoments(
            count=1,
            anchor=x,
            mean_offset=0.0,
            m2=0.0,
            min_value=x,
            max_value=x,
        )

    # Compute shifted coordinate relative to the anchor to avoid catastrophic cancellation
    # when observations fluctuate tightly around a large numeric offset.
    shifted = x - state.anchor
    new_count = state.count + 1
    delta = shifted - state.mean_offset
    new_mean_offset = state.mean_offset + delta / float(new_count)
    delta2 = shifted - new_mean_offset
    new_m2 = state.m2 + delta * delta2
    if new_m2 < 0.0 and new_m2 > -1e-12:
        new_m2 = 0.0

    return RunningMoments(
        count=new_count,
        anchor=state.anchor,
        mean_offset=new_mean_offset,
        m2=new_m2,
        min_value=x if x < state.min_value else state.min_value,
        max_value=x if x > state.max_value else state.max_value,
    )


def merge_moments(left: RunningMoments, right: RunningMoments) -> RunningMoments:
    """Merge two RunningMoments blocks using anchor-aligned Chan parallel formulas."""
    if left.count == 0:
        return right
    if right.count == 0:
        return left

    # Choose the anchor of the larger block (or smaller value on tie) for deterministic symmetry.
    if right.count > left.count or (
        right.count == left.count and right.anchor < left.anchor
    ):
        primary, secondary = right, left
    else:
        primary, secondary = left, right

    n_a = primary.count
    n_b = secondary.count
    total = n_a + n_b

    # Express the difference between the two means cleanly without losing precision.
    anchor_gap = secondary.anchor - primary.anchor
    delta = anchor_gap + (secondary.mean_offset - primary.mean_offset)
    new_mean_offset = primary.mean_offset + delta * (float(n_b) / float(total))
    new_m2 = primary.m2 + secondary.m2 + (delta * delta) * (
        float(n_a) * float(n_b) / float(total)
    )
    if new_m2 < 0.0 and new_m2 > -1e-12:
        new_m2 = 0.0

    return RunningMoments(
        count=total,
        anchor=primary.anchor,
        mean_offset=new_mean_offset,
        m2=new_m2,
        min_value=min(primary.min_value, secondary.min_value),
        max_value=max(primary.max_value, secondary.max_value),
    )


def compute_moments(values: Iterable[float]) -> RunningMoments:
    """Compute order-stable moments using pairwise chunked reduction."""
    samples = [_validate_sample(v) for v in values]
    if not samples:
        return RunningMoments()
    if len(samples) == 1:
        x = samples[0]
        return RunningMoments(
            count=1,
            anchor=x,
            mean_offset=0.0,
            m2=0.0,
            min_value=x,
            max_value=x,
        )

    # Sort a local copy of finite samples only inside pairwise reduction? No: to preserve
    # single-pass O(n) streaming without sorting large arrays, accumulate into small blocks
    # and merge pairwise with Chan's algorithm, achieving near-exact permutation invariance.
    block_size = 32
    blocks: list[RunningMoments] = []
    idx = 0
    total = len(samples)
    while idx < total:
        end = min(idx + block_size, total)
        chunk = samples[idx:end]
        anchor = chunk[0]
        shifted = [val - anchor for val in chunk]
        mean_off = math.fsum(shifted) / float(len(chunk))
        m2 = math.fsum((val - mean_off) * (val - mean_off) for val in shifted)
        blocks.append(
            RunningMoments(
                count=len(chunk),
                anchor=anchor,
                mean_offset=mean_off,
                m2=0.0 if m2 <= 1e-18 else m2,
                min_value=min(chunk),
                max_value=max(chunk),
            )
        )
        idx = end

    while len(blocks) > 1:
        next_level: list[RunningMoments] = []
        for i in range(0, len(blocks), 2):
            if i + 1 < len(blocks):
                next_level.append(merge_moments(blocks[i], blocks[i + 1]))
            else:
                next_level.append(blocks[i])
        blocks = next_level
    return blocks[0]


def safe_zscore(
    value: float,
    moments: RunningMoments,
    use_sample_std: bool = True,
    cap: float = 12.0,
    zero_tol: float = 1e-12,
) -> ZScoreEvaluation:
    """Compute a bounded, division-by-zero-safe z-score against RunningMoments."""
    x = _validate_sample(value)
    if cap <= 0.0 or not math.isfinite(cap):
        raise StatsError(
            StatsErrorCode.INVALID_ZSCORE_CAP,
            f"cap must be a finite positive float, got {cap!r}",
        )
    if moments.count == 0:
        return ZScoreEvaluation(
            value=x,
            mean=0.0,
            std=0.0,
            zscore=0.0,
            zero_variance_fallback=True,
            exact_match=False,
        )

    mean = moments.mean
    std = moments.sample_std if use_sample_std and moments.count > 1 else moments.population_std
    diff = x - mean
    if std <= zero_tol:
        if abs(diff) <= zero_tol:
            return ZScoreEvaluation(
                value=x,
                mean=mean,
                std=0.0,
                zscore=0.0,
                zero_variance_fallback=True,
                exact_match=True,
            )
        signed_cap = cap if diff > 0.0 else -cap
        return ZScoreEvaluation(
            value=x,
            mean=mean,
            std=0.0,
            zscore=signed_cap,
            zero_variance_fallback=True,
            exact_match=False,
        )

    raw_z = diff / std
    clamped = max(-cap, min(cap, raw_z))
    return ZScoreEvaluation(
        value=x,
        mean=mean,
        std=std,
        zscore=clamped,
        zero_variance_fallback=False,
        exact_match=abs(diff) <= zero_tol,
    )


class StreamStatsService:
    """Manages per-shipment and per-lane online statistical accumulators."""

    def __init__(self) -> None:
        self._states: dict[str, RunningMoments] = {}

    def ingest_value(self, stream_key: str, value: float) -> RunningMoments:
        current = self._states.get(stream_key, RunningMoments())
        updated = update_moments(current, value)
        self._states[stream_key] = updated
        return updated

    def ingest_batch(self, stream_key: str, values: Sequence[float]) -> RunningMoments:
        block = compute_moments(values)
        current = self._states.get(stream_key, RunningMoments())
        merged = merge_moments(current, block)
        self._states[stream_key] = merged
        return merged

    def merge_into(self, target_key: str, other_state: RunningMoments) -> RunningMoments:
        current = self._states.get(target_key, RunningMoments())
        merged = merge_moments(current, other_state)
        self._states[target_key] = merged
        return merged

    def rebuild_stream(self, stream_key: str, active_values: Iterable[float]) -> RunningMoments:
        """Recompute exact moments for a key after reading retractions or baseline updates."""
        rebuilt = compute_moments(active_values)
        self._states[stream_key] = rebuilt
        return rebuilt

    def get_moments(self, stream_key: str) -> RunningMoments:
        return self._states.get(stream_key, RunningMoments())

    def snapshot(self, stream_key: str) -> MomentSnapshot:
        return self.get_moments(stream_key).to_snapshot(stream_key)

    def evaluate_zscore(
        self,
        stream_key: str,
        value: float,
        use_sample_std: bool = True,
        cap: float = 12.0,
    ) -> ZScoreEvaluation:
        return safe_zscore(
            value=value,
            moments=self.get_moments(stream_key),
            use_sample_std=use_sample_std,
            cap=cap,
        )
