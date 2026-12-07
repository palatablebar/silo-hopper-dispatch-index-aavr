"""Hopper delta intake service with Disjoint-Set grade alias canonicalization."""

from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Tuple

from .contracts import (
    DEFAULT_NULL_SENTINELS,
    DeltaOp,
    DeltaQuarantineItem,
    HopperDeltaRecord,
    IntakeBatchSummary,
    MetricState,
    RawDeltaPayload,
)

_GRADE_TOKEN_RE = re.compile(r"(?<!\d)[·.\s_\-]+|[·.\s_\-]+(?!\d)")
_STANDARD_GRADE_RE = re.compile(r"^(PO|PC|PSA|PF|PP)(32\.5|42\.5|52\.5|62\.5)$")
_VALID_OPS: FrozenSet[str] = frozenset({"INSERT", "UPSERT", "REVOKE"})


def normalize_alias_key(raw_token: str) -> str:
    """Normalize whitespace, middle dots, and case for alias lookup keys."""
    compact = _GRADE_TOKEN_RE.sub("", raw_token.strip().upper())
    if compact.endswith("R") and _STANDARD_GRADE_RE.match(compact[:-1]):
        compact = compact[:-1]
    return compact


def parse_nullable_metric(
    value: Any,
    sentinels: FrozenSet[str] = DEFAULT_NULL_SENTINELS,
) -> Tuple[MetricState, Optional[float]]:
    """Classify a numeric telemetry field into VALID, MISSING_SENTINEL, or MALFORMED."""
    if value is None:
        return "MISSING_SENTINEL", None
    if isinstance(value, bool):
        return "MALFORMED", None
    if isinstance(value, (int, float)):
        numeric = float(value)
        if not math.isfinite(numeric):
            return "MALFORMED", None
        return "VALID", numeric
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.upper() in sentinels:
            return "MISSING_SENTINEL", None
        cleaned = stripped.replace(",", "")
        try:
            numeric = float(cleaned)
        except ValueError:
            return "MALFORMED", None
        if not math.isfinite(numeric):
            return "MALFORMED", None
        return "VALID", numeric
    return "MALFORMED", None


class GradeAliasDisjointSet:
    """Order-invariant Union-Find structure for cement grade alias canonicalization."""

    def __init__(self, alias_groups: Optional[Sequence[Sequence[str]]] = None) -> None:
        self._parent: Dict[str, str] = {}
        self._surface_by_key: Dict[str, str] = {}
        self._priority_by_key: Dict[str, Tuple[int, str]] = {}
        self._merge_count = 0
        if alias_groups:
            for group in alias_groups:
                self.register_group(group)

    @property
    def merge_count(self) -> int:
        """Return total distinct union merges applied."""
        return self._merge_count

    def _compute_priority(self, key: str, raw_surface: str) -> Tuple[int, str]:
        if _STANDARD_GRADE_RE.match(key):
            return (0, key)
        if key.isascii() and key.isalnum():
            return (1, key)
        return (2, raw_surface.strip().upper())

    def add_term(self, term: str) -> str:
        """Register an alias term and initialize its singleton set."""
        key = normalize_alias_key(term)
        if not key:
            return ""
        if key not in self._parent:
            self._parent[key] = key
            self._surface_by_key[key] = key if _STANDARD_GRADE_RE.match(key) else term.strip().upper()
            self._priority_by_key[key] = self._compute_priority(key, term)
        return key

    def find(self, term: str) -> str:
        """Find internal union-find root with path compression."""
        key = self.add_term(term)
        if not key:
            return ""
        root = key
        while self._parent[root] != root:
            root = self._parent[root]
        curr = key
        while self._parent[curr] != root:
            nxt = self._parent[curr]
            self._parent[curr] = root
            curr = nxt
        return root

    def union(self, left: str, right: str) -> str:
        """Merge two alias equivalence classes deterministically regardless of call order."""
        r_left = self.find(left)
        r_right = self.find(right)
        if not r_left or not r_right:
            return r_left or r_right
        if r_left == r_right:
            return r_left
        # Always attach higher priority-tuple under lower priority-tuple so root is order-invariant.
        if self._priority_by_key[r_left] <= self._priority_by_key[r_right]:
            winner, loser = r_left, r_right
        else:
            winner, loser = r_right, r_left
        self._parent[loser] = winner
        self._merge_count += 1
        return winner

    def register_group(self, terms: Sequence[str]) -> str:
        """Merge an entire list of synonymous cement grade expressions."""
        cleaned = [t for t in terms if normalize_alias_key(t)]
        if not cleaned:
            return ""
        anchor = cleaned[0]
        for term in cleaned[1:]:
            self.union(anchor, term)
        return self.canonical(anchor)

    def canonical(self, term: str) -> str:
        """Return the order-invariant canonical grade token for an input expression."""
        root = self.find(term)
        if not root:
            return "UNKNOWN_GRADE"
        return self._surface_by_key.get(root, root)


class HopperDeltaIntakeService:
    """Stateful intake pipeline validating, deduplicating, and normalizing delta streams."""

    def __init__(
        self,
        alias_groups: Optional[Sequence[Sequence[str]]] = None,
        null_sentinels: FrozenSet[str] = DEFAULT_NULL_SENTINELS,
    ) -> None:
        default_groups: Tuple[Tuple[str, ...], ...] = (
            ("PO42.5", "P.O 42.5", "P·O42.5", "PO 42.5R", "普硅42.5", "42.5普通硅酸盐"),
            ("PO52.5", "P.O 52.5", "P·O52.5", "PO 52.5R", "高标号52.5", "普硅52.5"),
            ("PC42.5", "P.C 42.5", "P·C42.5", "复合42.5", "42.5复合硅酸盐"),
            ("PSA32.5", "P.S.A 32.5", "矿渣32.5", "32.5矿渣硅酸盐"),
        )
        self._alias_dsu = GradeAliasDisjointSet(alias_groups or default_groups)
        self._null_sentinels = null_sentinels
        self._seen_digests: Dict[str, str] = {}

    @property
    def alias_dsu(self) -> GradeAliasDisjointSet:
        """Expose Disjoint-Set alias resolver for testing and inspection."""
        return self._alias_dsu

    def register_alias_pair(self, left: str, right: str) -> str:
        """Register an additional synonymous grade pair."""
        return self._alias_dsu.union(left, right)

    def reset_dedup_cache(self) -> None:
        """Clear seen event digests for isolated replay."""
        self._seen_digests.clear()

    def _compute_digest(self, payload: RawDeltaPayload, canonical_grade: str) -> str:
        canonical_map = {
            "event_id": payload.event_id,
            "seq_no": payload.seq_no,
            "op": payload.op,
            "hopper_id": payload.hopper_id,
            "silo_id": payload.silo_id,
            "spout_code": payload.spout_code,
            "berth_lane": payload.berth_lane,
            "canonical_grade": canonical_grade,
            "moisture_pct": str(payload.moisture_pct),
            "dew_margin_c": str(payload.dew_margin_c),
            "discharge_tph": str(payload.discharge_tph),
            "window_start": payload.window_start,
            "window_end": payload.window_end,
        }
        encoded = json.dumps(canonical_map, sort_keys=True, ensure_ascii=False).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()[:20]

    def ingest_batch(self, raw_events: Iterable[Mapping[str, Any] | RawDeltaPayload]) -> IntakeBatchSummary:
        """Validate, normalize, and deduplicate a batch of hopper loading schedule deltas."""
        accepted: List[HopperDeltaRecord] = []
        quarantined: List[DeltaQuarantineItem] = []
        duplicates: List[str] = []
        sentinel_missing = 0
        merges_before = self._alias_dsu.merge_count

        for raw in raw_events:
            payload = raw if isinstance(raw, RawDeltaPayload) else RawDeltaPayload.from_mapping(raw)
            if not payload.event_id or not payload.hopper_id:
                quarantined.append(
                    DeltaQuarantineItem(
                        event_id=payload.event_id or "<MISSING>",
                        hopper_id=payload.hopper_id or "<MISSING>",
                        reason_code="ERR_MISSING_KEY",
                        detail="event_id and hopper_id are required",
                    )
                )
                continue
            if payload.op not in _VALID_OPS:
                quarantined.append(
                    DeltaQuarantineItem(
                        event_id=payload.event_id,
                        hopper_id=payload.hopper_id,
                        reason_code="ERR_INVALID_OP",
                        detail=f"unsupported delta op '{payload.op}'",
                    )
                )
                continue
            if payload.window_end <= payload.window_start:
                quarantined.append(
                    DeltaQuarantineItem(
                        event_id=payload.event_id,
                        hopper_id=payload.hopper_id,
                        reason_code="ERR_INVALID_WINDOW",
                        detail=f"window [{payload.window_start}, {payload.window_end}) must satisfy end > start",
                    )
                )
                continue

            canonical_grade = self._alias_dsu.canonical(payload.cement_grade_raw)
            digest = self._compute_digest(payload, canonical_grade)
            prior_digest = self._seen_digests.get(payload.event_id)
            if prior_digest is not None:
                if prior_digest == digest:
                    duplicates.append(payload.event_id)
                else:
                    quarantined.append(
                        DeltaQuarantineItem(
                            event_id=payload.event_id,
                            hopper_id=payload.hopper_id,
                            reason_code="ERR_CONFLICTING_DELTA",
                            detail="duplicate event_id carries conflicting payload digest",
                        )
                    )
                continue

            m_state, moisture_val = parse_nullable_metric(payload.moisture_pct, self._null_sentinels)
            d_state, dew_val = parse_nullable_metric(payload.dew_margin_c, self._null_sentinels)
            t_state, tph_val = parse_nullable_metric(payload.discharge_tph, self._null_sentinels)
            b_state, dp_val = parse_nullable_metric(payload.baghouse_dp_kpa, self._null_sentinels)
            h_state, head_val = parse_nullable_metric(payload.silo_head_m, self._null_sentinels)

            if any(st == "MALFORMED" for st in (m_state, d_state, t_state, b_state, h_state)):
                quarantined.append(
                    DeltaQuarantineItem(
                        event_id=payload.event_id,
                        hopper_id=payload.hopper_id,
                        reason_code="ERR_MALFORMED_METRIC",
                        detail="one or more numeric telemetry fields failed validation",
                    )
                )
                continue

            if tph_val is None or tph_val < 0.0:
                quarantined.append(
                    DeltaQuarantineItem(
                        event_id=payload.event_id,
                        hopper_id=payload.hopper_id,
                        reason_code="ERR_MISSING_DISCHARGE_TPH",
                        detail="discharge_tph must be a non-negative finite number",
                    )
                )
                continue

            missing_fields: List[str] = []
            if m_state == "MISSING_SENTINEL":
                missing_fields.append("moisture_pct")
                sentinel_missing += 1
            if d_state == "MISSING_SENTINEL":
                missing_fields.append("dew_margin_c")
                sentinel_missing += 1

            self._seen_digests[payload.event_id] = digest
            op_typed: DeltaOp = payload.op  # type: ignore[assignment]
            accepted.append(
                HopperDeltaRecord(
                    event_id=payload.event_id,
                    seq_no=payload.seq_no,
                    op=op_typed,
                    hopper_id=payload.hopper_id,
                    silo_id=payload.silo_id or "SILO-UNKNOWN",
                    spout_code=payload.spout_code or "SP-UNKNOWN",
                    berth_lane=payload.berth_lane or "BERTH-UNKNOWN",
                    canonical_grade=canonical_grade,
                    raw_grade=payload.cement_grade_raw,
                    moisture_pct=moisture_val,
                    dew_margin_c=dew_val,
                    discharge_tph=tph_val,
                    baghouse_dp_kpa=dp_val if dp_val is not None else 1.3,
                    silo_head_m=head_val if head_val is not None else 15.0,
                    window_start=payload.window_start,
                    window_end=payload.window_end,
                    historical_rank=max(1, payload.historical_rank),
                    historical_completion=max(0.0, min(1.0, payload.historical_completion)),
                    content_digest=digest,
                    missing_fields=tuple(missing_fields),
                )
            )

        return IntakeBatchSummary(
            accepted=tuple(accepted),
            quarantined=tuple(quarantined),
            duplicate_event_ids=tuple(duplicates),
            sentinel_missing_count=sentinel_missing,
            alias_merges_applied=self._alias_dsu.merge_count - merges_before,
        )
