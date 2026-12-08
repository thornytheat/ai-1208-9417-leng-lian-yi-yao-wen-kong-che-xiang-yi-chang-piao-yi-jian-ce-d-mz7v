"""Contracts for single-pass online statistical moment estimation."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import math
from typing import Any


class StatsErrorCode(str, Enum):
    """Typed errors raised by online statistical routines."""

    NON_FINITE_SAMPLE = "NON_FINITE_SAMPLE"
    INVALID_STATE = "INVALID_STATE"
    INVALID_ZSCORE_CAP = "INVALID_ZSCORE_CAP"


class StatsError(ValueError):
    """Structured exception for invalid numerical inputs or state."""

    def __init__(self, code: StatsErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class RunningMoments:
    """Anchor-shifted sufficient statistics supporting exact parallel merges."""

    count: int = 0
    anchor: float = 0.0
    mean_offset: float = 0.0
    m2: float = 0.0
    min_value: float = math.inf
    max_value: float = -math.inf

    def __post_init__(self) -> None:
        if self.count < 0:
            raise StatsError(StatsErrorCode.INVALID_STATE, "count cannot be negative")
        if self.count > 0:
            if not (
                math.isfinite(self.anchor)
                and math.isfinite(self.mean_offset)
                and math.isfinite(self.m2)
            ):
                raise StatsError(
                    StatsErrorCode.INVALID_STATE,
                    "moment state fields must be finite",
                )
            if self.m2 < -1e-12:
                raise StatsError(
                    StatsErrorCode.INVALID_STATE,
                    f"m2 cannot be materially negative: {self.m2}",
                )

    @property
    def mean(self) -> float:
        if self.count == 0:
            return 0.0
        return self.anchor + self.mean_offset

    @property
    def population_variance(self) -> float:
        if self.count == 0:
            return 0.0
        raw = self.m2 / float(self.count)
        return 0.0 if raw <= 1e-15 else raw

    @property
    def sample_variance(self) -> float:
        if self.count <= 1:
            return 0.0
        raw = self.m2 / float(self.count - 1)
        return 0.0 if raw <= 1e-15 else raw

    @property
    def population_std(self) -> float:
        return math.sqrt(self.population_variance)

    @property
    def sample_std(self) -> float:
        return math.sqrt(self.sample_variance)

    @property
    def is_constant(self) -> bool:
        return self.count > 0 and self.population_variance == 0.0

    def to_snapshot(self, stream_key: str) -> "MomentSnapshot":
        return MomentSnapshot(
            stream_key=stream_key,
            count=self.count,
            mean=self.mean,
            population_variance=self.population_variance,
            sample_variance=self.sample_variance,
            population_std=self.population_std,
            sample_std=self.sample_std,
            min_value=self.min_value if self.count > 0 else None,
            max_value=self.max_value if self.count > 0 else None,
            is_constant=self.is_constant,
        )


@dataclass(frozen=True)
class MomentSnapshot:
    """Serializable summary of online stream statistics."""

    stream_key: str
    count: int
    mean: float
    population_variance: float
    sample_variance: float
    population_std: float
    sample_std: float
    min_value: float | None
    max_value: float | None
    is_constant: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream_key": self.stream_key,
            "count": self.count,
            "mean": round(self.mean, 9),
            "population_variance": round(self.population_variance, 12),
            "sample_variance": round(self.sample_variance, 12),
            "population_std": round(self.population_std, 9),
            "sample_std": round(self.sample_std, 9),
            "min_value": None if self.min_value is None else round(self.min_value, 9),
            "max_value": None if self.max_value is None else round(self.max_value, 9),
            "is_constant": self.is_constant,
        }


@dataclass(frozen=True)
class ZScoreEvaluation:
    """Safe standardized deviation result even for zero-variance probe series."""

    value: float
    mean: float
    std: float
    zscore: float
    zero_variance_fallback: bool
    exact_match: bool
