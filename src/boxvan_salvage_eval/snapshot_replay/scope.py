"""Deterministic fingerprints and the explicit impact dependency graph.

The scope decision is not a guess ("only the touched region") nor a blunt full
invalidation ("every region gets republished").  It is the closure of a small,
explicit DAG over materialized nodes::

    shard:<id> ──contributes──> cohort:<scope-key> ──stats──> shard:<id>
        │                                                            │
        └── partial ──────────────────────────────> ranking:global ──> region-view:<r> ──> publish:<r>

The cohort edge is the only cross-shard coupling inside feature scoring:

* ``shard``  scope: a shard's mileage cohort is itself (closure = target shard).
* ``region`` scope: all shards of one 片区 share the regional cohort stats
  (closure = every shard in the touched 片区 — the operational unit).
* ``global`` scope: one global cohort, identical to the coordinator pipeline
  (closure = every shard; the conservative legacy-compatible mode).

The global ranking merge (stable max-shift softmax) is always re-run over the
cumulative cached partials, so cross-片区 rank movement can never be missed.
Whether a 片区's *published version* actually bumps is decided afterwards by
comparing its local artifact fingerprint; the cross-region slice fingerprint
feeds the audit of which regions' global ranks moved.
"""

import hashlib
import json
import time
from dataclasses import asdict
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple

from boxvan_salvage_eval.fleet_lot_ingest.contracts import MaskedLotSlot
from boxvan_salvage_eval.salvage_shard_fold.contracts import RankedLotResult, SalvageFoldResult

from .contracts import (
    COHORT_GLOBAL,
    COHORT_REGION,
    COHORT_SHARD,
    OP_BACKFILL,
    OP_BASELINE,
    OP_RULE_ROLLBACK,
    OP_SNAPSHOT_ROLLBACK,
    OP_WITHDRAW,
    PlannedScope,
    REASON_BASELINE_BOOTSTRAP,
    REASON_COHORT_STATS_INVALIDATED,
    REASON_GLOBAL_RANKING_REMERGE,
    REASON_RULE_VERSION_CHANGED,
    REASON_SNAPSHOT_ROLLBACK_RESTORE,
    REASON_TARGET_DATA_CHANGED,
)


def canonical_json(payload: Any) -> str:
    """Deterministic JSON encoding with sorted keys and compact separators."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def slot_content_fingerprint(slots: Sequence[MaskedLotSlot]) -> str:
    """Fingerprint the canonical sanitized slot set of one shard."""
    ordered = sorted(slots, key=lambda s: s.canonical_key)
    return sha256_hex(canonical_json([asdict(s) for s in ordered]))


def rows_fingerprint(rows: Sequence[RankedLotResult]) -> str:
    """Fingerprint fixed-point row contributions in canonical lot-key order."""
    payload = [
        [r.lot_id, r.region_code, r.shard_id, int(r.mask), int(r.weight_fp), int(r.score_fp)]
        for r in sorted(rows, key=lambda r: (r.region_code, r.shard_id, r.lot_id))
    ]
    return sha256_hex(canonical_json(payload))


def region_local_fingerprint(local_fold: SalvageFoldResult, region_code: str) -> str:
    """Fingerprint of a region-local fold (the 片区's own published artifact)."""
    rows = [r for r in local_fold.ranked_lots if r.region_code == region_code]
    return rows_fingerprint(rows)


def region_cross_slice_fingerprint(global_fold: SalvageFoldResult, region_code: str) -> str:
    """Fingerprint of a region's rows inside the global cross-region snapshot."""
    rows = [r for r in global_fold.ranked_lots if r.region_code == region_code]
    return rows_fingerprint(rows)


def cross_region_rank_order(global_fold: SalvageFoldResult) -> Tuple[Tuple[str, int], ...]:
    """Deterministic cross-region ranking order by fixed-point weight desc, lot id tie-break."""
    active = [r for r in global_fold.ranked_lots if r.mask == 1]
    ordered = sorted(active, key=lambda r: (-int(r.weight_fp), r.lot_id))
    return tuple((r.lot_id, int(r.weight_fp)) for r in ordered)


def cross_rank_fingerprint(global_fold: SalvageFoldResult) -> str:
    return sha256_hex(canonical_json(cross_region_rank_order(global_fold)))


def snapshot_content_fingerprint(
    rule_version: str,
    cohort_scope: str,
    fold: SalvageFoldResult,
    region_local_fps: Mapping[str, str],
) -> str:
    """Whole-snapshot content fingerprint including every ranked fixed-point row."""
    return sha256_hex(
        canonical_json(
            {
                "rule_version": rule_version,
                "cohort_scope": cohort_scope,
                "digest": fold.digest_sha256,
                "rows": [
                    [r.lot_id, int(r.mask), int(r.weight_fp), int(r.score_fp)]
                    for r in fold.ranked_lots
                ],
                "region_local_fps": dict(sorted(region_local_fps.items())),
            }
        )
    )


def cohort_key(cohort_scope: str, shard_id: str, region_code: str) -> str:
    """Return the cohort node key whose statistics feed a shard's features."""
    if cohort_scope == COHORT_SHARD:
        return f"shard:{shard_id}"
    if cohort_scope == COHORT_REGION:
        return f"region:{region_code}"
    if cohort_scope == COHORT_GLOBAL:
        return "global:all"
    raise ValueError(f"Unknown cohort scope: {cohort_scope!r}")


class ImpactDependencyGraph:
    """Explicit DAG over shard data, cohort stats, global ranking, and region publishes."""

    def __init__(self, cohort_scope: str = COHORT_REGION) -> None:
        if cohort_scope not in (COHORT_SHARD, COHORT_REGION, COHORT_GLOBAL):
            raise ValueError(f"Unknown cohort scope: {cohort_scope!r}")
        self._scope = cohort_scope
        self._shard_region: Dict[str, str] = {}
        self._cohort_members: Dict[str, list[str]] = {}

    def build(self, shard_region: Mapping[str, str]) -> "ImpactDependencyGraph":
        """Index shard -> region membership and cohort node -> member shards."""
        self._shard_region = dict(shard_region)
        self._cohort_members: Dict[str, list[str]] = {}
        for shard_id, region in sorted(shard_region.items()):
            key = cohort_key(self._scope, shard_id, region)
            self._cohort_members.setdefault(key, []).append(shard_id)
        return self

    def closure(self, target_shards: Sequence[str]) -> Tuple[Tuple[str, ...], Tuple[str, ...], Tuple[str, ...]]:
        """Return ``(recompute_shards, recompute_regions, reason_hints)`` closure.

        The closure follows data dependencies forward from the mutated shards:
        mutated shard -> its cohort stats node -> every shard consuming that cohort.
        """
        targets = tuple(dict.fromkeys(s for s in target_shards if s in self._shard_region))
        recompute: set[str] = set(targets)
        affected_regions: set[str] = set()
        for sid in targets:
            region = self._shard_region[sid]
            affected_regions.add(region)
            key = cohort_key(self._scope, sid, region)
            recompute.update(self._cohort_members.get(key, [sid]))
        recompute_regions = {self._shard_region[s] for s in recompute if s in self._shard_region}
        return tuple(sorted(recompute)), tuple(sorted(recompute_regions)), tuple(sorted(affected_regions))

    @property
    def cohort_scope(self) -> str:
        return self._scope


class ScopePlanner:
    """Pure planner producing the pre-materialization :class:`PlannedScope`."""

    def __init__(self, cohort_scope: str = COHORT_REGION) -> None:
        self._graph = ImpactDependencyGraph(cohort_scope)

    def plan(
        self,
        *,
        operation_id: str,
        op_type: str,
        target_shard_ids: Sequence[str],
        shard_region_before: Mapping[str, str],
        cached_partial_ids: Sequence[str],
        shard_total: int,
    ) -> PlannedScope:
        """Compute the impact closure and cache reuse set for one operation."""
        self._graph.build(shard_region_before)
        target_tuple = tuple(dict.fromkeys(str(s) for s in target_shard_ids))

        if op_type == OP_BASELINE:
            recompute = tuple(sorted(shard_region_before))
            recompute_regions = tuple(sorted(set(shard_region_before.values())))
            reasons = (REASON_BASELINE_BOOTSTRAP, REASON_GLOBAL_RANKING_REMERGE)
        elif op_type == OP_RULE_ROLLBACK:
            # Every feature is bound to the rule parameters -> all partials rebuild.
            recompute = tuple(sorted(shard_region_before))
            recompute_regions = tuple(sorted(set(shard_region_before.values())))
            reasons = (REASON_RULE_VERSION_CHANGED, REASON_GLOBAL_RANKING_REMERGE)
        elif op_type == OP_SNAPSHOT_ROLLBACK:
            # Catalog is restored wholesale; the full kernel rebuilds every partial.
            recompute = tuple(sorted(shard_region_before))
            recompute_regions = tuple(sorted(set(shard_region_before.values())))
            reasons = (REASON_SNAPSHOT_ROLLBACK_RESTORE, REASON_GLOBAL_RANKING_REMERGE)
        else:
            recompute, recompute_regions, target_regions = self._graph.closure(target_tuple)
            reasons = [REASON_TARGET_DATA_CHANGED, REASON_COHORT_STATS_INVALIDATED]
            if op_type in (OP_WITHDRAW, OP_BACKFILL):
                reasons.append(REASON_GLOBAL_RANKING_REMERGE)
            reasons = tuple(reasons)

        cached = set(cached_partial_ids)
        recompute_set = set(recompute)
        reused = tuple(sorted(s for s in shard_region_before if s in cached and s not in recompute_set))
        # Any shard in the closure that lacks a cached partial is obviously recomputed.
        recompute = tuple(sorted(recompute_set | {s for s in recompute if s in shard_region_before}))
        target_regions = tuple(
            sorted({shard_region_before[s] for s in target_tuple if s in shard_region_before})
        )

        return PlannedScope(
            operation_id=operation_id,
            op_type=op_type,
            target_shard_ids=target_tuple,
            target_region_codes=target_regions,
            cohort_scope=self._graph.cohort_scope,
            changed_shard_ids=target_tuple if op_type in (OP_WITHDRAW, OP_BACKFILL) else (),
            recompute_shard_ids=recompute,
            reused_shard_ids=reused,
            recompute_region_codes=recompute_regions,
            ranking_remerge=True,
            reason_codes=reasons,
            shards_total=shard_total,
        )

    def dry_run(
        self,
        *,
        op_type: str,
        shard_id: str,
        shard_region: Mapping[str, str],
    ) -> PlannedScope:
        """Plan a hypothetical single-shard mutation without touching state."""
        return self.plan(
            operation_id="DRY-RUN",
            op_type=op_type if op_type in (OP_WITHDRAW, OP_BACKFILL) else OP_WITHDRAW,
            target_shard_ids=(shard_id,),
            shard_region_before=shard_region,
            cached_partial_ids=tuple(shard_region),
            shard_total=len(shard_region),
        )


def build_scope_hash(decision_core: Mapping[str, Any]) -> str:
    """Tamper-evident hash over the canonical scope decision core."""
    return sha256_hex(canonical_json(decision_core))


def now_ts() -> float:
    return time.time()
