"""Low-sample lane Empirical Bayes shrinkage and causal EWMA smoothing."""

from .contracts import (
    CausalObservation,
    EmpBayesConfig,
    EmpBayesError,
    EmpBayesErrorCode,
    LaneShrinkageEstimate,
)
from .service import LaneEmpBayesService, causal_ewma_series

__all__ = [
    "CausalObservation",
    "EmpBayesConfig",
    "EmpBayesError",
    "EmpBayesErrorCode",
    "LaneEmpBayesService",
    "LaneShrinkageEstimate",
    "causal_ewma_series",
]
