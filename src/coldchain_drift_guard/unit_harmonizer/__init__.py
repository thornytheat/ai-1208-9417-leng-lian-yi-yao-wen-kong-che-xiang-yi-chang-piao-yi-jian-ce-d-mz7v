"""Temperature unit harmonization (C/F/K), zone scaling, and mixed-unit guards."""

from .contracts import (
    ChamberZoneProfile,
    HarmonizationBatch,
    HarmonizedReading,
    TemperatureUnit,
    UnitAnomaly,
    UnitError,
    UnitErrorCode,
)
from .service import (
    DEFAULT_ZONE_PROFILES,
    UnitHarmonizerService,
    convert_to_celsius,
)

__all__ = [
    "ChamberZoneProfile",
    "DEFAULT_ZONE_PROFILES",
    "HarmonizationBatch",
    "HarmonizedReading",
    "TemperatureUnit",
    "UnitAnomaly",
    "UnitError",
    "UnitErrorCode",
    "UnitHarmonizerService",
    "convert_to_celsius",
]
