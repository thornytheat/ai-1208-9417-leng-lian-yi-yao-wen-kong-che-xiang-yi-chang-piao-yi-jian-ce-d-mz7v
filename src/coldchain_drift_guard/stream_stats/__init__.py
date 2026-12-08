"""Single-pass online moments with anchor-shifted Chan merge and zero-variance guards."""

from .contracts import (
    MomentSnapshot,
    RunningMoments,
    StatsError,
    StatsErrorCode,
    ZScoreEvaluation,
)
from .service import (
    StreamStatsService,
    compute_moments,
    merge_moments,
    safe_zscore,
    update_moments,
)

__all__ = [
    "MomentSnapshot",
    "RunningMoments",
    "StatsError",
    "StatsErrorCode",
    "StreamStatsService",
    "ZScoreEvaluation",
    "compute_moments",
    "merge_moments",
    "safe_zscore",
    "update_moments",
]
