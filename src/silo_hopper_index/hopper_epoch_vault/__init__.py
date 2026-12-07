"""Public interface for atomic hopper epoch switching, optimistic locking, and config_hash propagation."""

from .contracts import (
    ConfigPropagationReport,
    EpochPointerState,
    EpochRecord,
    StaleEpochConflictError,
)
from .service import HopperEpochVaultService, compute_policy_config_hash

__all__ = [
    "ConfigPropagationReport",
    "EpochPointerState",
    "EpochRecord",
    "HopperEpochVaultService",
    "StaleEpochConflictError",
    "compute_policy_config_hash",
]
