"""Incremental inverted segment builder for cement grade, moisture-proof tier, and flow rate."""

from __future__ import annotations

import math
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from silo_hopper_index.hopper_delta_intake.contracts import HopperDeltaRecord

from .contracts import (
    HopperIndexDoc,
    InvertedSegment,
    MoistureIndexPolicy,
    PostingEntry,
    SegmentLookupResult,
)


def classify_moisture_tier(
    moisture_pct: Optional[float],
    dew_margin_c: Optional[float],
    policy: MoistureIndexPolicy,
) -> str:
    """Assign moisture-proof grade based on moisture percentage and dew-point margin."""
    if moisture_pct is None or dew_margin_c is None:
        return "SENSOR_UNKNOWN"
    if dew_margin_c < policy.min_dew_margin_c or moisture_pct > policy.humid_warn_max_pct:
        return "REJECT_WET"
    if moisture_pct <= policy.dry_seal_max_pct and dew_margin_c >= policy.min_dew_margin_c + 2.0:
        return "DRY_SEAL"
    if moisture_pct <= policy.guard_a_max_pct:
        return "GUARD_A"
    return "HUMID_WARN"


def classify_flow_bucket(discharge_tph: float, policy: MoistureIndexPolicy) -> str:
    """Bucket hopper discharge velocity in tons/hour."""
    if discharge_tph >= policy.high_tph_min:
        return "HIGH_TPH"
    if discharge_tph >= policy.mid_tph_min:
        return "MID_TPH"
    return "LOW_TPH"


def build_efficiency_vector(
    discharge_tph: float,
    moisture_pct: Optional[float],
    dew_margin_c: Optional[float],
    baghouse_dp_kpa: float,
    silo_head_m: float,
) -> Tuple[float, float, float, float]:
    """Compute normalized 4D operational efficiency vector for vector recall path."""
    tph_norm = min(1.5, max(0.0, discharge_tph / 240.0))
    if moisture_pct is None or dew_margin_c is None:
        dry_score = 0.25
    else:
        dry_score = max(0.0, min(1.2, (1.2 - moisture_pct) * 0.6 + (dew_margin_c / 10.0) * 0.4))
    baghouse_headroom = max(0.0, min(1.2, (3.0 - baghouse_dp_kpa) / 2.5))
    head_norm = max(0.0, min(1.2, silo_head_m / 24.0))
    return (
        round(tph_norm, 6),
        round(dry_score, 6),
        round(baghouse_headroom, 6),
        round(head_norm, 6),
    )


class MoistureSlotIndexService:
    """Maintains epoch-scoped incremental inverted segments and handles config_hash invalidation."""

    def __init__(self, policy: Optional[MoistureIndexPolicy] = None) -> None:
        self._policy = policy or MoistureIndexPolicy()
        self._segments_by_epoch: Dict[int, List[InvertedSegment]] = {}
        self._latest_records: Dict[str, HopperIndexDoc] = {}
        self._invalidated_hashes: set[str] = set()
        self._rebuild_count = 0

    @property
    def policy(self) -> MoistureIndexPolicy:
        """Return currently active moisture index policy."""
        return self._policy

    @property
    def rebuild_count(self) -> int:
        """Return count of full/incremental segment rebuilds."""
        return self._rebuild_count

    def invalidate_on_config_change(self, new_policy: MoistureIndexPolicy, reason: str = "config_hash_changed") -> int:
        """Invalidate cached segments whose config_hash differs from new_policy.config_hash."""
        old_hash = self._policy.config_hash
        self._policy = new_policy
        if old_hash == new_policy.config_hash:
            return 0
        self._invalidated_hashes.add(old_hash)
        invalidated_segments = 0
        for segments in self._segments_by_epoch.values():
            for seg in segments:
                if seg.config_hash != new_policy.config_hash and not seg.invalidated:
                    seg.invalidated = True
                    seg.invalidation_reason = f"{reason}:{old_hash}->{new_policy.config_hash}"
                    invalidated_segments += 1
        return invalidated_segments

    def seed_hoppers(self, seed_items: Iterable[Mapping[str, object]], epoch_id: int = 1) -> InvertedSegment:
        """Load initial hopper state into base segment for epoch_id."""
        docs: List[HopperIndexDoc] = []
        for item in seed_items:
            moisture_raw = item.get("moisture_pct")
            dew_raw = item.get("dew_margin_c")
            moisture_val = float(moisture_raw) if moisture_raw is not None else None
            dew_val = float(dew_raw) if dew_raw is not None else None
            tph = float(item.get("discharge_tph", 150.0))
            dp = float(item.get("baghouse_dp_kpa", 1.3))
            head = float(item.get("silo_head_m", 16.0))
            raw_windows = item.get("booked_windows", [])
            windows = tuple((int(w[0]), int(w[1])) for w in raw_windows)  # type: ignore[index]
            doc = HopperIndexDoc(
                hopper_id=str(item["hopper_id"]).upper(),
                silo_id=str(item.get("silo_id", "SILO-01")).upper(),
                spout_code=str(item.get("spout_code", "SP-01")).upper(),
                berth_lane=str(item.get("berth_lane", "NORTH-1")).upper(),
                canonical_grade=str(item.get("cement_grade", "PO42.5")).upper(),
                moisture_pct=moisture_val,
                dew_margin_c=dew_val,
                moisture_tier=classify_moisture_tier(moisture_val, dew_val, self._policy),
                flow_bucket=classify_flow_bucket(tph, self._policy),
                discharge_tph=tph,
                baghouse_dp_kpa=dp,
                silo_head_m=head,
                booked_windows=windows,
                efficiency_vector=build_efficiency_vector(tph, moisture_val, dew_val, dp, head),
                historical_rank=int(item.get("historical_rank", 5)),
                historical_completion=float(item.get("historical_completion", 0.90)),
                epoch_id=epoch_id,
                config_hash=self._policy.config_hash,
            )
            docs.append(doc)
        return self._commit_segment(epoch_id, f"seg-e{epoch_id}-base", docs)

    def apply_deltas(self, deltas: Sequence[HopperDeltaRecord], epoch_id: int) -> InvertedSegment:
        """Apply normalized delta records to produce an incremental inverted segment for epoch_id."""
        # Carry forward prior healthy docs so each epoch holds a complete queryable snapshot via segments.
        merged: Dict[str, HopperIndexDoc] = dict(self._latest_records)
        changed_docs: List[HopperIndexDoc] = []

        for delta in deltas:
            if delta.op == "REVOKE":
                merged.pop(delta.hopper_id, None)
                continue
            existing = merged.get(delta.hopper_id)
            prev_windows = list(existing.booked_windows) if existing else []
            new_win = (delta.window_start, delta.window_end)
            if new_win not in prev_windows:
                prev_windows.append(new_win)
            prev_windows.sort()
            tier = classify_moisture_tier(delta.moisture_pct, delta.dew_margin_c, self._policy)
            bucket = classify_flow_bucket(delta.discharge_tph, self._policy)
            doc = HopperIndexDoc(
                hopper_id=delta.hopper_id,
                silo_id=delta.silo_id,
                spout_code=delta.spout_code,
                berth_lane=delta.berth_lane,
                canonical_grade=delta.canonical_grade,
                moisture_pct=delta.moisture_pct,
                dew_margin_c=delta.dew_margin_c,
                moisture_tier=tier,
                flow_bucket=bucket,
                discharge_tph=delta.discharge_tph,
                baghouse_dp_kpa=delta.baghouse_dp_kpa,
                silo_head_m=delta.silo_head_m,
                booked_windows=tuple(prev_windows),
                efficiency_vector=build_efficiency_vector(
                    delta.discharge_tph,
                    delta.moisture_pct,
                    delta.dew_margin_c,
                    delta.baghouse_dp_kpa,
                    delta.silo_head_m,
                ),
                historical_rank=delta.historical_rank,
                historical_completion=delta.historical_completion,
                epoch_id=epoch_id,
                config_hash=self._policy.config_hash,
            )
            merged[delta.hopper_id] = doc
            changed_docs.append(doc)

        self._latest_records = merged
        seg_id = f"seg-e{epoch_id}-delta-{len(self._segments_by_epoch.get(epoch_id, ())) + 1}"
        return self._commit_segment(epoch_id, seg_id, merged.values())

    def rebuild_epoch_from_current(self, epoch_id: int) -> InvertedSegment:
        """Re-tier and rebuild all active hopper documents under the current policy config_hash."""
        self._rebuild_count += 1
        rebuilt_docs: List[HopperIndexDoc] = []
        for doc in self._latest_records.values():
            updated = self._retier_doc(doc, epoch_id)
            rebuilt_docs.append(updated)
            self._latest_records[updated.hopper_id] = updated
        return self._commit_segment(epoch_id, f"seg-e{epoch_id}-rebuild-{self._rebuild_count}", rebuilt_docs)

    def epoch_snapshot_docs(self, epoch_id: int) -> Dict[str, HopperIndexDoc]:
        """Return the full document snapshot of the newest segment of one epoch.

        Segments retain their docs even after config-hash invalidation, so impact
        analysis and epoch-isolated rebuilds can inspect the exact generation the
        epoch was staged/published with.
        """
        segments = self._segments_by_epoch.get(epoch_id, [])
        if not segments:
            return {}
        return dict(segments[-1].docs)

    def rebuild_epoch_from_snapshot(
        self,
        epoch_id: int,
        docs: Optional[Mapping[str, HopperIndexDoc]] = None,
    ) -> InvertedSegment:
        """Rebuild ONE epoch from its OWN snapshot under the current moisture policy.

        This is the rule-update path used by the receipt/trial governance flow. It
        deliberately never reads the process-global ``_latest_records`` carry-forward
        map: otherwise deltas belonging to a rolled-back (or a different staged) epoch
        could leak into the rebuilt active epoch and re-enter online ranking after a
        moisture-rule update.
        """
        source: Mapping[str, HopperIndexDoc] = (
            docs if docs is not None else self.epoch_snapshot_docs(epoch_id)
        )
        self._rebuild_count += 1
        rebuilt_docs: List[HopperIndexDoc] = [self._retier_doc(doc, epoch_id) for doc in source.values()]
        # Epoch-isolated rebuilds must not mutate the global carry-forward snapshot.
        return self._commit_segment(
            epoch_id,
            f"seg-e{epoch_id}-snapshot-rebuild-{self._rebuild_count}",
            rebuilt_docs,
            update_latest=False,
        )

    def _retier_doc(self, doc: HopperIndexDoc, epoch_id: int) -> HopperIndexDoc:
        """Re-classify one document's moisture tier/flow bucket under current policy."""
        tier = classify_moisture_tier(doc.moisture_pct, doc.dew_margin_c, self._policy)
        bucket = classify_flow_bucket(doc.discharge_tph, self._policy)
        return HopperIndexDoc(
            hopper_id=doc.hopper_id,
            silo_id=doc.silo_id,
            spout_code=doc.spout_code,
            berth_lane=doc.berth_lane,
            canonical_grade=doc.canonical_grade,
            moisture_pct=doc.moisture_pct,
            dew_margin_c=doc.dew_margin_c,
            moisture_tier=tier,
            flow_bucket=bucket,
            discharge_tph=doc.discharge_tph,
            baghouse_dp_kpa=doc.baghouse_dp_kpa,
            silo_head_m=doc.silo_head_m,
            booked_windows=doc.booked_windows,
            efficiency_vector=doc.efficiency_vector,
            historical_rank=doc.historical_rank,
            historical_completion=doc.historical_completion,
            epoch_id=epoch_id,
            config_hash=self._policy.config_hash,
        )

    def _commit_segment(
        self,
        epoch_id: int,
        segment_id: str,
        docs: Iterable[HopperIndexDoc],
        update_latest: bool = True,
    ) -> InvertedSegment:
        seg = InvertedSegment(
            segment_id=segment_id,
            epoch_id=epoch_id,
            config_hash=self._policy.config_hash,
        )
        for doc in docs:
            seg.docs[doc.hopper_id] = doc
            if update_latest:
                self._latest_records[doc.hopper_id] = doc
            for term in doc.terms():
                weight = self._term_weight(term, doc)
                seg.postings.setdefault(term, {})[doc.hopper_id] = PostingEntry(
                    hopper_id=doc.hopper_id,
                    term_weight=weight,
                    epoch_id=epoch_id,
                )
        self._segments_by_epoch.setdefault(epoch_id, []).append(seg)
        return seg

    def _term_weight(self, term: str, doc: HopperIndexDoc) -> float:
        if term.startswith("grade:"):
            return 3.0
        if term.startswith("moisture:"):
            return {"DRY_SEAL": 2.6, "GUARD_A": 2.0, "HUMID_WARN": 1.1, "SENSOR_UNKNOWN": 0.7}.get(
                doc.moisture_tier, 0.2
            )
        if term.startswith("flow:"):
            return 1.2 + min(1.5, math.log1p(max(0.0, doc.discharge_tph)) / 5.0)
        if term.startswith("berth:"):
            return 1.8
        return 1.0

    def lookup_epoch(self, epoch_id: int, terms: Optional[Sequence[str]] = None) -> SegmentLookupResult:
        """Fetch active valid docs and postings for an epoch, rejecting invalidated config_hash segments."""
        segments = self._segments_by_epoch.get(epoch_id, [])
        valid_segments = [s for s in segments if not s.invalidated and s.config_hash == self._policy.config_hash]
        stale_count = len(segments) - len(valid_segments)
        if not valid_segments:
            status = "STALE_CONFIG_HASH" if stale_count > 0 else "EMPTY_EPOCH"
            return SegmentLookupResult(
                status=status,
                epoch_id=epoch_id,
                config_hash=self._policy.config_hash,
                docs={},
                postings={},
                stale_segments_skipped=stale_count,
            )

        # Latest valid segment for this epoch serves authoritative snapshot.
        active = valid_segments[-1]
        selected_terms = tuple(terms) if terms is not None else tuple(active.postings.keys())
        postings_out: Dict[str, Tuple[PostingEntry, ...]] = {}
        for term in selected_terms:
            entries = active.postings.get(term, {})
            if entries:
                postings_out[term] = tuple(
                    sorted(entries.values(), key=lambda p: (-p.term_weight, p.hopper_id))
                )
        return SegmentLookupResult(
            status="OK",
            epoch_id=epoch_id,
            config_hash=self._policy.config_hash,
            docs=dict(active.docs),
            postings=postings_out,
            stale_segments_skipped=stale_count,
        )
