"""Multi-path RRF retrieval, IPS debiasing, and half-open conflict filtering."""

from __future__ import annotations

import math
from typing import Dict, List, Optional, Sequence, Tuple

from silo_hopper_index.clog_abort_revoker.contracts import HalfOpenSlot
from silo_hopper_index.clog_abort_revoker.service import ClogAbortRevokerService, validate_half_open_slot
from silo_hopper_index.moisture_slot_idx.contracts import HopperIndexDoc, SegmentLookupResult

from .contracts import (
    BerthSearchQuery,
    BerthSearchResult,
    ExclusionRecord,
    RRFSearchConfig,
    RetrievedHopperHit,
)


def cosine_similarity(vec_a: Sequence[float], vec_b: Sequence[float]) -> float:
    """Compute cosine similarity between two operational efficiency vectors safely."""
    if len(vec_a) != len(vec_b) or not vec_a:
        return 0.0
    dot = sum(a * b for a, b in zip(vec_a, vec_b))
    norm_a = math.sqrt(sum(a * a for a in vec_a))
    norm_b = math.sqrt(sum(b * b for b in vec_b))
    if norm_a <= 1e-12 or norm_b <= 1e-12:
        return 0.0
    return max(-1.0, min(1.0, dot / (norm_a * norm_b)))


def inverse_propensity_weight(historical_rank: int, propensity_floor: float = 0.15) -> float:
    """Compute clipped IPS weight counteracting berth display position exposure bias."""
    rank = max(1, historical_rank)
    propensity = max(propensity_floor, 1.0 / (1.0 + 0.35 * (rank - 1)))
    return 1.0 / propensity


class SpoutBerthSearchService:
    """Executes RRF-fused multi-path retrieval and enforces config_hash cache invalidation."""

    def __init__(self, config: Optional[RRFSearchConfig] = None) -> None:
        self._config = config or RRFSearchConfig()
        self._query_cache: Dict[Tuple[int, str, str], BerthSearchResult] = {}
        self._invalidated_count = 0

    @property
    def config(self) -> RRFSearchConfig:
        """Return active RRF search configuration."""
        return self._config

    @property
    def invalidated_count(self) -> int:
        """Return number of cached query results evicted due to config_hash changes."""
        return self._invalidated_count

    def invalidate_on_config_change(self, new_config: RRFSearchConfig) -> int:
        """Invalidate cached search results whenever config_hash or epoch binding changes."""
        old_hash = self._config.config_hash
        self._config = new_config
        if old_hash == new_config.config_hash:
            return 0
        evicted = 0
        for key in list(self._query_cache.keys()):
            if key[1] != new_config.config_hash:
                self._query_cache.pop(key, None)
                evicted += 1
        self._invalidated_count += evicted
        return evicted

    def clear_cache(self) -> None:
        """Evict all cached retrieval responses (e.g. after tombstone mutation)."""
        self._query_cache.clear()

    def _query_vector(self, query: BerthSearchQuery) -> Tuple[float, float, float, float]:
        tph_target = min(1.5, max(0.2, query.min_tph / 240.0))
        dry_target = max(0.3, min(1.2, 1.2 - query.max_moisture_pct * 0.5))
        return (tph_target, dry_target, 0.9, 0.8)

    def _lexical_score(
        self,
        doc: HopperIndexDoc,
        query: BerthSearchQuery,
        lookup: SegmentLookupResult,
    ) -> float:
        grade_term = f"grade:{query.canonical_grade}"
        berth_term = f"berth:{query.preferred_berth.upper()}"
        score = 0.0
        for term, entries in lookup.postings.items():
            for entry in entries:
                if entry.hopper_id != doc.hopper_id:
                    continue
                if term == grade_term:
                    score += entry.term_weight * 2.5
                elif term == berth_term:
                    score += entry.term_weight * 1.4
                elif term.startswith("moisture:") and doc.moisture_tier in {"DRY_SEAL", "GUARD_A"}:
                    score += entry.term_weight * 0.8
                elif term.startswith("flow:") and doc.discharge_tph >= query.min_tph:
                    score += entry.term_weight * 0.9
        return score * self._config.lexical_scale_multiplier

    def search(
        self,
        query: BerthSearchQuery,
        lookup: SegmentLookupResult,
        revoker: ClogAbortRevokerService,
        use_cache: bool = True,
    ) -> BerthSearchResult:
        """Run 3-path RRF retrieval + IPS debiasing + half-open loading slot conflict filter."""
        if lookup.status != "OK":
            return BerthSearchResult(
                query_id=query.query_id,
                status=f"INDEX_{lookup.status}",
                epoch_id=lookup.epoch_id,
                config_hash=self._config.config_hash,
                cache_hit=False,
            )

        if lookup.config_hash != self._config.config_hash:
            return BerthSearchResult(
                query_id=query.query_id,
                status="STALE_CONFIG_HASH",
                epoch_id=lookup.epoch_id,
                config_hash=self._config.config_hash,
                cache_hit=False,
            )

        try:
            req_slot: HalfOpenSlot = validate_half_open_slot(
                query.window_start, query.window_end, label=query.query_id
            )
        except ValueError as exc:
            return BerthSearchResult(
                query_id=query.query_id,
                status="INVALID_WINDOW",
                epoch_id=lookup.epoch_id,
                config_hash=self._config.config_hash,
                cache_hit=False,
                excluded=(ExclusionRecord(hopper_id="*", reason_code="ERR_INVALID_WINDOW", detail=str(exc)),),
            )

        cache_sig = (
            f"{query.query_id}:{query.canonical_grade}:{query.preferred_berth}:"
            f"{query.min_tph}:{query.max_moisture_pct}:{query.window_start}:{query.window_end}:{query.top_k}"
        )
        cache_key = (lookup.epoch_id, self._config.config_hash, cache_sig)
        if use_cache and cache_key in self._query_cache:
            cached = self._query_cache[cache_key]
            return BerthSearchResult(
                query_id=cached.query_id,
                status=cached.status,
                epoch_id=cached.epoch_id,
                config_hash=cached.config_hash,
                cache_hit=True,
                hits=cached.hits,
                excluded=cached.excluded,
            )

        eligible: List[HopperIndexDoc] = []
        excluded: List[ExclusionRecord] = []

        for hopper_id in sorted(lookup.docs.keys()):
            doc = lookup.docs[hopper_id]
            if doc.canonical_grade != query.canonical_grade:
                excluded.append(
                    ExclusionRecord(
                        hopper_id=hopper_id,
                        reason_code="EXCLUDED_GRADE_MISMATCH",
                        detail=f"expected {query.canonical_grade}, got {doc.canonical_grade}",
                    )
                )
                continue
            if doc.moisture_tier == "REJECT_WET":
                excluded.append(
                    ExclusionRecord(
                        hopper_id=hopper_id,
                        reason_code="EXCLUDED_WET_MOISTURE",
                        detail="moisture or dew margin violated dry-seal policy",
                    )
                )
                continue
            if doc.moisture_pct is not None and doc.moisture_pct > query.max_moisture_pct:
                excluded.append(
                    ExclusionRecord(
                        hopper_id=hopper_id,
                        reason_code="EXCLUDED_MOISTURE_LIMIT",
                        detail=f"moisture_pct={doc.moisture_pct} > max={query.max_moisture_pct}",
                    )
                )
                continue
            if doc.discharge_tph < query.min_tph:
                excluded.append(
                    ExclusionRecord(
                        hopper_id=hopper_id,
                        reason_code="EXCLUDED_LOW_FLOW",
                        detail=f"discharge_tph={doc.discharge_tph} < min={query.min_tph}",
                    )
                )
                continue
            conflicts = revoker.check_window_conflicts(hopper_id, req_slot, doc.booked_windows)
            if conflicts:
                first = conflicts[0]
                excluded.append(
                    ExclusionRecord(
                        hopper_id=hopper_id,
                        reason_code=first.reason_code,
                        detail=f"conflict [{first.overlap_start}, {first.overlap_end}) from {first.source_id}",
                    )
                )
                continue
            eligible.append(doc)

        if not eligible:
            result = BerthSearchResult(
                query_id=query.query_id,
                status="EMPTY_CANDIDATE_POOL",
                epoch_id=lookup.epoch_id,
                config_hash=self._config.config_hash,
                cache_hit=False,
                hits=(),
                excluded=tuple(excluded),
            )
            if use_cache:
                self._query_cache[cache_key] = result
            return result

        q_vec = self._query_vector(query)
        lex_scores: Dict[str, float] = {}
        vec_scores: Dict[str, float] = {}
        ips_scores: Dict[str, float] = {}
        for doc in eligible:
            lex_scores[doc.hopper_id] = self._lexical_score(doc, query, lookup)
            vec_scores[doc.hopper_id] = cosine_similarity(q_vec, doc.efficiency_vector)
            ips_w = inverse_propensity_weight(doc.historical_rank, self._config.propensity_floor)
            ips_scores[doc.hopper_id] = doc.historical_completion * ips_w

        lex_order = sorted(eligible, key=lambda d: (-lex_scores[d.hopper_id], d.hopper_id))
        vec_order = sorted(eligible, key=lambda d: (-vec_scores[d.hopper_id], d.hopper_id))
        ips_order = sorted(eligible, key=lambda d: (-ips_scores[d.hopper_id], d.hopper_id))

        lex_ranks = {d.hopper_id: idx + 1 for idx, d in enumerate(lex_order)}
        vec_ranks = {d.hopper_id: idx + 1 for idx, d in enumerate(vec_order)}
        ips_ranks = {d.hopper_id: idx + 1 for idx, d in enumerate(ips_order)}

        k_rrf = self._config.rrf_k
        fused_hits: List[RetrievedHopperHit] = []
        for doc in eligible:
            hid = doc.hopper_id
            r_lex = lex_ranks[hid]
            r_vec = vec_ranks[hid]
            r_ips = ips_ranks[hid]
            rrf_val = (
                self._config.lexical_weight / (k_rrf + r_lex)
                + self._config.vector_weight / (k_rrf + r_vec)
                + self._config.ips_weight / (k_rrf + r_ips)
            )
            fused_hits.append(
                RetrievedHopperHit(
                    hopper_id=hid,
                    silo_id=doc.silo_id,
                    spout_code=doc.spout_code,
                    berth_lane=doc.berth_lane,
                    canonical_grade=doc.canonical_grade,
                    moisture_tier=doc.moisture_tier,
                    discharge_tph=doc.discharge_tph,
                    rrf_score=rrf_val,
                    lexical_raw_score=lex_scores[hid],
                    vector_cosine_score=vec_scores[hid],
                    ips_debiased_score=ips_scores[hid],
                    lexical_rank=r_lex,
                    vector_rank=r_vec,
                    ips_rank=r_ips,
                    epoch_id=lookup.epoch_id,
                )
            )

        fused_hits.sort(key=lambda h: (-h.rrf_score, h.hopper_id))
        result = BerthSearchResult(
            query_id=query.query_id,
            status="OK",
            epoch_id=lookup.epoch_id,
            config_hash=self._config.config_hash,
            cache_hit=False,
            hits=tuple(fused_hits[: max(1, query.top_k)]),
            excluded=tuple(excluded),
        )
        if use_cache:
            self._query_cache[cache_key] = result
        return result
