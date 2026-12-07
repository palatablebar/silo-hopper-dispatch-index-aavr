"""Public interface for moisture-proof and discharge-rate inverted slot index."""

from .contracts import (
    HopperIndexDoc,
    InvertedSegment,
    MoistureIndexPolicy,
    PostingEntry,
    SegmentLookupResult,
)
from .service import (
    MoistureSlotIndexService,
    classify_flow_bucket,
    classify_moisture_tier,
)

__all__ = [
    "HopperIndexDoc",
    "InvertedSegment",
    "MoistureIndexPolicy",
    "MoistureSlotIndexService",
    "PostingEntry",
    "SegmentLookupResult",
    "classify_flow_bucket",
    "classify_moisture_tier",
]
