"""Impact-scoped cumulative snapshot engine.

The engine is a materialized-view coordinator over the regional shard catalog:

* the catalog stores sanitized :class:`MaskedLotSlot` tuples per shard;
* each shard's fold partial is content/cohort-cacheable;
* every operation produces an immutable :class:`CumulativeSnapshot` whose global
  fold is produced by the same canonical :class:`SalvageShardFolder` kernel as a
  from-scratch full recomputation;
* the impact scope is planned through :class:`ScopePlanner`, finalized after the
  artifact diff, and persisted as an audit record;
* the append-only event log makes every historical snapshot reproducible.
"""

import json
import threading
import time
from dataclasses import asdict, replace
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from boxvan_salvage_eval.auction_wal_db.contracts import DepreciationRule
from boxvan_salvage_eval.fleet_lot_ingest.contracts import (
    AuctionLotRecord,
    MaskedLotSlot,
)
from boxvan_salvage_eval.fleet_lot_ingest.service import FleetLotIngestor
from boxvan_salvage_eval.odometer_pad_mask.service import OdometerPadScaler
from boxvan_salvage_eval.salvage_shard_fold.contracts import (
    RankedLotResult,
    SalvageFoldResult,
    ShardFoldPartial,
)
from boxvan_salvage_eval.salvage_shard_fold.service import SalvageShardFolder

from .contracts import (
    COHORT_REGION,
    COHORT_SCOPES,
    OP_BACKFILL,
    OP_BASELINE,
    OP_RULE_ROLLBACK,
    OP_SNAPSHOT_ROLLBACK,
    OP_WITHDRAW,
    CumulativeSnapshot,
    ConsistencyReport,
    RegionArtifact,
    ReproduceReport,
    ScopeDecision,
    SnapshotApplyResult,
    SnapshotConflictError,
    SnapshotNotFoundError,
    SnapshotScopeError,
    SnapshotVersionMeta,
)
from .scope import (
    ScopePlanner,
    build_scope_hash,
    cohort_key,
    cross_rank_fingerprint,
    cross_region_rank_order,
    region_cross_slice_fingerprint,
    region_local_fingerprint,
    snapshot_content_fingerprint,
    slot_content_fingerprint,
    now_ts,
)
from .store import SnapshotStore

DEFAULT_RULE = DepreciationRule(
    version_id="dep-v1",
    base_salvage_ratio=0.72,
    mileage_decay_rate=0.0018,
    axle_age_penalty=0.0065,
    skew_threshold=3.5,
    clip_norm=2.5,
    lr_step=0.04,
    lr_decay=0.02,
)
DEFAULT_CUTOFF_TS = 2_000_000_000


class _MutationOutcome:
    """Internal description of a catalog mutation."""

    __slots__ = ("changed_shards", "removed_shards", "region_codes", "quarantined")

    def __init__(
        self,
        changed_shards: Sequence[str] = (),
        removed_shards: Sequence[str] = (),
        region_codes: Sequence[str] = (),
        quarantined: Sequence[str] = (),
    ) -> None:
        self.changed_shards = tuple(changed_shards)
        self.removed_shards = tuple(removed_shards)
        self.region_codes = tuple(region_codes)
        self.quarantined = tuple(quarantined)


class CumulativeSnapshotEngine:
    """Scoped incremental maintenance of order-invariant cumulative snapshots."""

    def __init__(
        self,
        db_path: str = ":memory:",
        rule: Optional[DepreciationRule] = None,
        cohort_scope: str = COHORT_REGION,
        variance_epsilon: float = 1e-12,
    ) -> None:
        if cohort_scope not in COHORT_SCOPES:
            raise SnapshotScopeError(f"cohort_scope must be one of {COHORT_SCOPES}, got {cohort_scope!r}")
        self._db_path = db_path
        self._cohort_scope = cohort_scope
        self._ingestor = FleetLotIngestor()
        self._scaler = OdometerPadScaler(variance_epsilon=float(variance_epsilon))
        self._folder = SalvageShardFolder()
        self._store = SnapshotStore(db_path)
        self._planner = ScopePlanner(cohort_scope)
        self._lock = threading.RLock()

        self._rule = rule or DEFAULT_RULE
        self._lock_rev = 1
        self._store.register_rule(self._rule)
        self._cutoff_ts = DEFAULT_CUTOFF_TS

        # Live materialized catalog and caches.
        self._catalog: Dict[str, Tuple[MaskedLotSlot, ...]] = {}
        self._region_of_shard: Dict[str, str] = {}
        self._partial_cache: Dict[str, ShardFoldPartial] = {}
        self._region_fold_cache: Dict[str, SalvageFoldResult] = {}
        self._region_artifacts: Dict[str, RegionArtifact] = {}
        self._current: Optional[CumulativeSnapshot] = None
        self._current_seq = 0
        self._recover_from_store()

    def _recover_from_store(self) -> None:
        """Replay the event log so a file-backed engine resumes with warm caches."""
        max_seq = self._store.max_seq()
        if max_seq <= 0:
            return
        catalog, rule, scope_mode, _ = self._replay_prefix(max_seq)
        self._catalog = catalog
        self._region_of_shard = {
            sid: slots[0].region_code for sid, slots in catalog.items() if slots
        }
        self._rule = rule
        if scope_mode in COHORT_SCOPES:
            self._cohort_scope = scope_mode
        current_row = self._store.get_current_version_row()
        if current_row is not None:
            self._lock_rev = int(current_row["lock_rev"])
            self._current = self._snapshot_from_row(current_row)
            self._current_seq = int(current_row["seq"])
            self._region_artifacts = {a.region_code: a for a in self._current.region_artifacts}
        partials = self._compute_all_partials(
            self._catalog, self._rule, self._lock_rev, self._cohort_scope, self._region_of_shard
        )
        self._partial_cache = dict(partials)
        fold = self._merge_global(partials, self._rule, self._lock_rev)
        self._region_fold_cache = dict(
            self._merge_region_folds(
                partials, self._rule, self._lock_rev, self._region_of_shard
            )
        )
        # Keep the recovered in-memory current bound to the live fold for fast verification.
        if self._current is not None:
            self._current = replace(self._current, fold=fold, ranked_lots=tuple(fold.ranked_lots))

    # ------------------------------------------------------------------
    # Lifecycle / persistence helpers
    # ------------------------------------------------------------------

    def close(self) -> None:
        self._store.close()

    def __enter__(self) -> "CumulativeSnapshotEngine":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @property
    def cohort_scope(self) -> str:
        return self._cohort_scope

    @property
    def rule(self) -> DepreciationRule:
        return self._rule

    @property
    def lock_rev(self) -> int:
        return self._lock_rev

    def store(self) -> SnapshotStore:
        """Expose the persistence store for read-only diagnostics."""
        return self._store

    def current_snapshot(self) -> CumulativeSnapshot:
        """Return the current cumulative snapshot (memory object or loaded from store)."""
        if self._current is not None:
            return self._current
        row = self._store.get_current_version_row()
        if row is None:
            raise SnapshotNotFoundError("No snapshot has been bootstrapped yet")
        return self._snapshot_from_row(row)

    def list_snapshots(self) -> Tuple[SnapshotVersionMeta, ...]:
        """List all immutable snapshot versions in sequence order."""
        return self._store.list_version_meta()

    def list_scope_decisions(self, limit: int = 100) -> Tuple[Dict[str, Any], ...]:
        """Return persisted scope audit decisions (newest first) as JSON-safe dicts."""
        out: List[Dict[str, Any]] = []
        for row in self._store.list_audits(limit=limit):
            item = json.loads(row["decision_json"])
            item["operation_id"] = row["operation_id"]
            item["snapshot_seq"] = int(row["snapshot_seq"])
            item["scope_hash"] = row["scope_hash"]
            out.append(item)
        return tuple(out)

    def region_publish_state(self) -> Tuple[Dict[str, Any], ...]:
        """Return the current per-片区 published version chain heads."""
        return tuple(dict(r) for r in self._store.list_region_publish_current())

    def region_publish_history(self, region_code: Optional[str] = None) -> Tuple[Dict[str, Any], ...]:
        """Return per-片区 publish-version history (the versions the old system churned)."""
        return tuple(dict(r) for r in self._store.list_region_publish_history(region_code))

    def get_snapshot(
        self,
        seq: Optional[int] = None,
        version_id: Optional[str] = None,
        include_rows: bool = True,
    ) -> CumulativeSnapshot:
        """Load a historical snapshot version from the version store."""
        row = self._store.get_version_row(seq=seq, version_id=version_id)
        if row is None:
            raise SnapshotNotFoundError(f"Snapshot not found: seq={seq} version_id={version_id}")
        snap = self._snapshot_from_row(row)
        if not include_rows:
            snap = replace(snap, ranked_lots=())
        return snap

    def _snapshot_from_row(self, row: Any) -> CumulativeSnapshot:
        ranked_raw = json.loads(row["ranked_json"])
        ranked = tuple(
            RankedLotResult(*item) if isinstance(item, (list, tuple)) else RankedLotResult(**item)
            for item in ranked_raw
        )
        views_raw = json.loads(row["region_views_json"])
        artifacts = tuple(RegionArtifact(**item) for item in views_raw)
        return CumulativeSnapshot(
            seq=int(row["seq"]),
            version_id=str(row["version_id"]),
            parent_seq=int(row["parent_seq"]) if row["parent_seq"] is not None else None,
            operation_id=str(row["operation_id"]),
            op_type=str(row["op_type"]),
            rule_version=str(row["rule_version"]),
            lock_rev=int(row["lock_rev"]),
            created_at=float(row["created_at"]),
            digest_sha256=str(row["digest_sha256"]),
            content_fp=str(row["content_fp"]),
            cohort_scope=str(row["cohort_scope"]),
            active_count=int(row["active_count"]),
            masked_count=int(row["masked_count"]),
            total_salvage_fp=int(row["total_salvage_fp"]),
            region_artifacts=artifacts,
            ranked_lots=ranked,
        )

    # ------------------------------------------------------------------
    # Catalog installation and deterministic kernel
    # ------------------------------------------------------------------

    def _install_catalog_from_slots(self, slots: Sequence[MaskedLotSlot]) -> None:
        buckets: Dict[str, List[MaskedLotSlot]] = {}
        region_of: Dict[str, str] = {}
        for slot in slots:
            buckets.setdefault(slot.shard_id, []).append(slot)
            region_of.setdefault(slot.shard_id, slot.region_code)
        self._catalog = {
            sid: tuple(sorted(items, key=lambda s: s.canonical_key))
            for sid, items in sorted(buckets.items())
        }
        self._region_of_shard = region_of

    def _cohort_stats_map(
        self,
        catalog: Mapping[str, Tuple[MaskedLotSlot, ...]],
        region_map: Mapping[str, str],
        scope_mode: str,
        needed_keys: Optional[set[str]] = None,
    ) -> Dict[str, Any]:
        """Compute cohort mileage stats once per cohort key.

        Without this grouping, region/global scope would recompute the same cohort
        statistics once per shard, turning a 10k-shard fold into O(N^2) work.
        """
        if scope_mode == "shard":
            keys = needed_keys if needed_keys is not None else {
                cohort_key(scope_mode, sid, region_map.get(sid, "UNKNOWN_REGION")) for sid in catalog
            }
            stats_map: Dict[str, Any] = {}
            for key in keys:
                sid = key.split(":", 1)[1] if ":" in key else key
                if sid in catalog:
                    stats_map[key] = self._scaler.compute_cohort_stats(catalog[sid])
            return stats_map

        buckets: Dict[str, List[MaskedLotSlot]] = {}
        if needed_keys is not None:
            for key in needed_keys:
                buckets.setdefault(key, [])
        for sid, slots in catalog.items():
            region = region_map.get(sid, "UNKNOWN_REGION")
            key = cohort_key(scope_mode, sid, region)
            if needed_keys is None or key in buckets:
                buckets.setdefault(key, []).extend(slots)
        return {
            key: self._scaler.compute_cohort_stats(tuple(slot_list))
            for key, slot_list in buckets.items()
        }

    def _compute_all_partials(
        self,
        catalog: Mapping[str, Tuple[MaskedLotSlot, ...]],
        rule: DepreciationRule,
        lock_rev: int,
        scope_mode: str,
        region_map: Optional[Mapping[str, str]] = None,
    ) -> Dict[str, ShardFoldPartial]:
        """Full deterministic shard materialization (the 整批重核 kernel)."""
        region_map = region_map or self._region_of_shard
        stats_map = self._cohort_stats_map(catalog, region_map, scope_mode)
        partials: Dict[str, ShardFoldPartial] = {}
        for sid in sorted(catalog):
            slots = catalog[sid]
            region = region_map.get(sid, "UNKNOWN_REGION")
            key = cohort_key(scope_mode, sid, region)
            scaled = self._scaler.scale_lots(
                slots, rule=rule, lock_rev=lock_rev, stats_override=stats_map[key]
            )
            partials[sid] = self._folder.fold_partial(scaled.features, shard_tag=sid)
        return partials

    def _merge_global(
        self,
        partials: Mapping[str, ShardFoldPartial],
        rule: DepreciationRule,
        lock_rev: int,
    ) -> SalvageFoldResult:
        ordered = tuple(partials[sid] for sid in sorted(partials))
        return self._folder.merge_partials(
            ordered, rule_version=rule.version_id, lock_rev=lock_rev
        )

    def _merge_region_folds(
        self,
        partials: Mapping[str, ShardFoldPartial],
        rule: DepreciationRule,
        lock_rev: int,
        region_map: Mapping[str, str],
    ) -> Dict[str, SalvageFoldResult]:
        buckets: Dict[str, List[ShardFoldPartial]] = {}
        for sid in sorted(partials):
            region = region_map.get(sid)
            if region is None:
                features = partials[sid].active_features + partials[sid].masked_features
                region = features[0].region_code if features else "UNKNOWN_REGION"
            buckets.setdefault(region, []).append(partials[sid])
        folds: Dict[str, SalvageFoldResult] = {}
        for region in sorted(buckets):
            folds[region] = self._folder.merge_partials(
                tuple(buckets[region]), rule_version=rule.version_id, lock_rev=lock_rev
            )
        return folds

    def full_recompute(self) -> CumulativeSnapshot:
        """Run the authoritative from-scratch full-batch recomputation on the current catalog.

        This is the oracle every scoped snapshot is compared against.  It never reads
        or mutates the incremental partial/region caches.
        """
        with self._lock:
            if not self._catalog:
                raise SnapshotNotFoundError("Engine catalog is empty; call bootstrap() first")
            now = now_ts()
            partials = self._compute_all_partials(
                self._catalog, self._rule, self._lock_rev, self._cohort_scope
            )
            fold = self._merge_global(partials, self._rule, self._lock_rev)
            region_folds = self._merge_region_folds(
                partials, self._rule, self._lock_rev, self._region_of_shard
            )
            artifacts, _, _ = self._build_artifacts(
                seq=0,
                fold=fold,
                region_folds=region_folds,
                prev_artifacts={},
                now=now,
            )
            return self._make_snapshot(
                seq=0,
                op_type="FULL_RECOMPUTE",
                operation_id="FULL-RECOMPUTE",
                parent_seq=None,
                fold=fold,
                artifacts=artifacts,
                now=now,
            )

    def verify_current_against_full(self) -> ConsistencyReport:
        """Compare the delivered current snapshot with a fresh full recompute."""
        with self._lock:
            current = self.current_snapshot()
            truth = self.full_recompute()
            current_rows = {r.lot_id: r for r in current.ranked_lots}
            truth_rows = {r.lot_id: r for r in truth.ranked_lots}
            mismatched: List[str] = []
            max_w = 0
            max_s = 0
            for lot_id, tr in truth_rows.items():
                cr = current_rows.get(lot_id)
                if cr is None:
                    mismatched.append(lot_id)
                    continue
                dw = abs(int(cr.weight_fp) - int(tr.weight_fp))
                ds = abs(int(cr.score_fp) - int(tr.score_fp))
                max_w = max(max_w, dw)
                max_s = max(max_s, ds)
                if dw or ds or cr.mask != tr.mask:
                    mismatched.append(lot_id)
            if set(current_rows) != set(truth_rows):
                mismatched.extend(sorted(set(current_rows) ^ set(truth_rows)))
            return ConsistencyReport(
                current_seq=current.seq,
                current_digest=current.digest_sha256,
                full_digest=truth.digest_sha256,
                digest_matched=current.digest_sha256 == truth.digest_sha256,
                row_count_match=len(current_rows) == len(truth_rows),
                max_weight_fp_diff=max_w,
                max_score_fp_diff=max_s,
                mismatched_lot_ids=tuple(sorted(set(mismatched))),
            )

    # ------------------------------------------------------------------
    # Artifact / scope construction
    # ------------------------------------------------------------------

    def _build_artifacts(
        self,
        *,
        seq: int,
        fold: SalvageFoldResult,
        region_folds: Mapping[str, SalvageFoldResult],
        prev_artifacts: Mapping[str, RegionArtifact],
        now: float,
        region_map: Optional[Mapping[str, str]] = None,
        rule: Optional[DepreciationRule] = None,
        lock_rev: Optional[int] = None,
    ) -> Tuple[Tuple[RegionArtifact, ...], Tuple[str, ...], Tuple[str, ...]]:
        region_map = region_map if region_map is not None else self._region_of_shard
        rule = rule or self._rule
        lock_rev = self._lock_rev if lock_rev is None else int(lock_rev)
        regions = sorted(set(region_map.values()) | set(region_folds))
        artifacts: List[RegionArtifact] = []
        bumped: List[str] = []
        cross_changed: List[str] = []
        for region in regions:
            local_fold = region_folds.get(region)
            if local_fold is None:
                local_fold = self._folder.merge_partials(
                    (), rule_version=rule.version_id, lock_rev=lock_rev
                )
            local_fp = region_local_fingerprint(local_fold, region)
            cross_fp = region_cross_slice_fingerprint(fold, region)
            prev = prev_artifacts.get(region)
            local_changed = prev is None or local_fp != prev.local_artifact_fp
            cross_ch = prev is None or cross_fp != prev.cross_slice_fp
            if local_changed:
                # Allocate from the durable chain max so a region that vanished and
                # reappeared via rollback never reuses an existing (region, publish_seq).
                prev_seq = int(prev.publish_seq) if prev is not None else 0
                publish_seq = max(prev_seq, self._store.max_region_publish_seq(region)) + 1
                version_id = f"REG-{region}-P{publish_seq:06d}"
                bumped.append(region)
            else:
                publish_seq = int(prev.publish_seq)
                version_id = str(prev.version_id)
            global_rows = [r for r in fold.ranked_lots if r.region_code == region]
            artifacts.append(
                RegionArtifact(
                    region_code=region,
                    publish_seq=publish_seq,
                    snapshot_seq=seq,
                    version_id=version_id,
                    local_digest=local_fold.digest_sha256,
                    local_artifact_fp=local_fp,
                    cross_slice_fp=cross_fp,
                    lot_count=len(global_rows),
                    active_count=sum(1 for r in global_rows if r.mask == 1),
                    total_salvage_fp=sum(int(r.score_fp) for r in global_rows),
                )
            )
            if cross_ch:
                cross_changed.append(region)
        return tuple(artifacts), tuple(sorted(bumped)), tuple(sorted(cross_changed))

    @staticmethod
    def _ranked_row_payload(r: RankedLotResult) -> List[Any]:
        """Compact positional row payload (keeps snapshot JSON/peak memory small at 10k shards)."""
        return [
            r.lot_id,
            r.region_code,
            r.shard_id,
            int(r.mask),
            r.salvage_logit,
            r.ranking_weight,
            int(r.weight_fp),
            r.estimated_salvage_cny,
            int(r.score_fp),
        ]

    def _make_snapshot(
        self,
        *,
        seq: int,
        op_type: str,
        operation_id: str,
        parent_seq: Optional[int],
        fold: SalvageFoldResult,
        artifacts: Sequence[RegionArtifact],
        now: float,
        quarantined: Sequence[str] = (),
        scope: Optional[ScopeDecision] = None,
    ) -> CumulativeSnapshot:
        content_fp = snapshot_content_fingerprint(
            self._rule.version_id,
            self._cohort_scope,
            fold,
            {a.region_code: a.local_artifact_fp for a in artifacts},
        )
        version_id = f"SNAP-{seq:06d}" if seq > 0 else "FULL-RECOMPUTE"
        return CumulativeSnapshot(
            seq=seq,
            version_id=version_id,
            parent_seq=parent_seq,
            operation_id=operation_id,
            op_type=op_type,
            rule_version=self._rule.version_id,
            lock_rev=self._lock_rev,
            created_at=now,
            digest_sha256=fold.digest_sha256,
            content_fp=content_fp,
            cohort_scope=self._cohort_scope,
            active_count=fold.active_count,
            masked_count=fold.masked_count,
            total_salvage_fp=fold.total_salvage_fp,
            region_artifacts=tuple(artifacts),
            quarantined_lot_ids=tuple(quarantined),
            scope=scope,
            fold=fold,
            ranked_lots=tuple(fold.ranked_lots),
        )

    def _finalize_scope(
        self,
        planned,
        *,
        before_digest: str,
        after_digest: str,
        artifacts_before: Mapping[str, RegionArtifact],
        artifacts_after: Sequence[RegionArtifact],
        bumped_regions: Sequence[str],
        cross_changed_regions: Sequence[str],
        now: float,
        extra_reasons: Sequence[str] = (),
        details: Optional[Mapping[str, Any]] = None,
    ) -> ScopeDecision:
        after_map = {a.region_code: a for a in artifacts_after}
        current_regions = set(after_map)
        vanished = tuple(sorted(set(artifacts_before) - current_regions))
        local_changed = tuple(sorted(set(bumped_regions) | set(vanished)))
        unchanged = tuple(sorted(r for r in after_map if r not in set(local_changed)))
        cross_changed = tuple(sorted(set(cross_changed_regions) | set(vanished)))

        reasons: List[str] = list(planned.reason_codes)
        if local_changed:
            reasons.append("REGION_LOCAL_PUBLISH_CHANGED")
        if cross_changed:
            reasons.append("CROSS_REGION_SLICE_CHANGED")
        if before_digest and before_digest == after_digest:
            reasons.append("MUTATION_NO_EFFECT")
        for reason in extra_reasons:
            if reason not in reasons:
                reasons.append(reason)
        # Deduplicate while preserving order.
        deduped_reasons: List[str] = []
        for reason in reasons:
            if reason not in deduped_reasons:
                deduped_reasons.append(reason)
        reason_tuple = tuple(deduped_reasons)

        core = {
            "operation_id": planned.operation_id,
            "op_type": planned.op_type,
            "cohort_scope": planned.cohort_scope,
            "target_shard_ids": list(planned.target_shard_ids),
            "target_region_codes": list(planned.target_region_codes),
            "changed_shard_ids": list(planned.changed_shard_ids),
            "recompute_shard_ids": list(planned.recompute_shard_ids),
            "reused_shard_ids": list(planned.reused_shard_ids),
            "recompute_region_codes": list(planned.recompute_region_codes),
            "local_publish_changed_regions": list(local_changed),
            "local_publish_unchanged_regions": list(unchanged),
            "cross_rank_changed_regions": list(cross_changed),
            "republished_region_codes": list(local_changed),
            "global_digest_before": before_digest,
            "global_digest_after": after_digest,
            "cross_region_rank_changed": before_digest != after_digest or bool(cross_changed),
        }
        scope_hash = build_scope_hash(core)
        merged_details: Dict[str, Any] = dict(details or {})
        merged_details.setdefault("scope_graph", "shard->cohort-stats->shard->partial->global-ranking->region-view->publish")
        merged_details["shards_total"] = planned.shards_total
        return ScopeDecision(
            operation_id=planned.operation_id,
            op_type=planned.op_type,
            target_shard_ids=planned.target_shard_ids,
            target_region_codes=planned.target_region_codes,
            cohort_scope=planned.cohort_scope,
            changed_shard_ids=planned.changed_shard_ids,
            recompute_shard_ids=planned.recompute_shard_ids,
            reused_shard_ids=planned.reused_shard_ids,
            recompute_region_codes=planned.recompute_region_codes,
            ranking_remerge=planned.ranking_remerge,
            local_publish_changed_regions=local_changed,
            local_publish_unchanged_regions=unchanged,
            cross_rank_changed_regions=cross_changed,
            republished_region_codes=local_changed,
            global_digest_before=before_digest,
            global_digest_after=after_digest,
            cross_region_rank_changed=bool(cross_changed),
            shards_total=planned.shards_total,
            shards_recomputed=len(planned.recompute_shard_ids),
            shards_reused=len(planned.reused_shard_ids),
            lots_total=sum(len(slots) for slots in self._catalog.values()),
            reason_codes=reason_tuple,
            scope_hash=scope_hash,
            created_at=now,
            details=merged_details,
        )

    # ------------------------------------------------------------------
    # Persistent commit
    # ------------------------------------------------------------------

    def _commit_snapshot(
        self,
        *,
        op_type: str,
        operation_id: str,
        planned,
        fold: SalvageFoldResult,
        region_folds: Mapping[str, SalvageFoldResult],
        event_payload: Mapping[str, Any],
        event_target_shards: Sequence[str],
        event_target_regions: Sequence[str],
        quarantined: Sequence[str] = (),
        details: Optional[Mapping[str, Any]] = None,
        now: Optional[float] = None,
    ) -> SnapshotApplyResult:
        now = now or now_ts()
        seq = self._current_seq + 1
        parent_seq = self._current_seq if self._current is not None else None
        artifacts, bumped, cross_changed = self._build_artifacts(
            seq=seq,
            fold=fold,
            region_folds=region_folds,
            prev_artifacts=self._region_artifacts,
            now=now,
        )
        before_digest = self._current.digest_sha256 if self._current is not None else ""
        scope = self._finalize_scope(
            planned,
            before_digest=before_digest,
            after_digest=fold.digest_sha256,
            artifacts_before=self._region_artifacts,
            artifacts_after=artifacts,
            bumped_regions=bumped,
            cross_changed_regions=cross_changed,
            now=now,
            details=details,
        )
        snap = self._make_snapshot(
            seq=seq,
            op_type=op_type,
            operation_id=operation_id,
            parent_seq=parent_seq,
            fold=fold,
            artifacts=artifacts,
            now=now,
            quarantined=quarantined,
            scope=scope,
        )

        event = {
            "operation_id": operation_id,
            "op_type": op_type,
            "target_shard_ids": tuple(event_target_shards),
            "target_region_codes": tuple(event_target_regions),
            "rule_version": self._rule.version_id,
            "lock_rev": self._lock_rev,
            "cohort_scope": self._cohort_scope,
            "payload": dict(event_payload),
        }
        version_row = {
            "operation_id": operation_id,
            "op_type": op_type,
            "rule_version": self._rule.version_id,
            "lock_rev": self._lock_rev,
            "cohort_scope": self._cohort_scope,
            "created_at": now,
            "active_count": snap.active_count,
            "masked_count": snap.masked_count,
            "total_salvage_fp": snap.total_salvage_fp,
            "digest_sha256": snap.digest_sha256,
            "content_fp": snap.content_fp,
            "ranked_rows": [self._ranked_row_payload(r) for r in fold.ranked_lots],
        }
        self._store.persist_apply(
            seq=seq,
            version_id=snap.version_id,
            parent_seq=parent_seq,
            event=event,
            version_row=version_row,
            decision=scope,
            region_views=[asdict(a) for a in artifacts],
            bumped_regions=bumped,
        )

        self._current_seq = seq
        self._current = snap
        self._region_artifacts = {a.region_code: a for a in artifacts}
        return SnapshotApplyResult(
            operation_id=operation_id,
            op_type=op_type,
            snapshot=snap,
            scope=scope,
            persisted=True,
            quarantined_lot_ids=tuple(quarantined),
            recomputed_shard_count=scope.shards_recomputed,
            reused_shard_count=scope.shards_reused,
            republished_regions=scope.republished_region_codes,
            cross_rank_changed_regions=scope.cross_rank_changed_regions,
        )

    def _check_expected_seq(self, expected: Optional[int]) -> None:
        if expected is not None and int(expected) != self._current_seq:
            raise SnapshotConflictError(
                f"Snapshot sequence conflict: expected current_seq={expected}, actual={self._current_seq}"
            )

    def region_of_shard(self, shard_id: str) -> Optional[str]:
        """Return the 片区 code owning a shard in the live catalog."""
        return self._region_of_shard.get(shard_id)

    def _decision_from_row(self, audit_row: Any) -> ScopeDecision:
        data = json.loads(audit_row["decision_json"])
        tuple_keys = {
            "target_shard_ids",
            "target_region_codes",
            "changed_shard_ids",
            "recompute_shard_ids",
            "reused_shard_ids",
            "recompute_region_codes",
            "local_publish_changed_regions",
            "local_publish_unchanged_regions",
            "cross_rank_changed_regions",
            "republished_region_codes",
            "reason_codes",
        }
        for key in tuple_keys:
            if key in data and data[key] is not None:
                data[key] = tuple(data[key])
        return ScopeDecision(**data)

    def _existing_result(self, operation_id: str) -> Optional[SnapshotApplyResult]:
        event_row = self._store.find_event_by_operation(operation_id)
        if event_row is None:
            return None
        seq = int(event_row["seq"])
        snap = self.get_snapshot(seq=seq)
        audit = self._store.get_audit(operation_id)
        scope = self._decision_from_row(audit) if audit is not None else None
        return SnapshotApplyResult(
            operation_id=operation_id,
            op_type=str(event_row["op_type"]),
            snapshot=snap,
            scope=scope,  # type: ignore[arg-type]
            persisted=True,
            idempotent_replay=True,
            republished_regions=scope.republished_region_codes if scope else (),
            cross_rank_changed_regions=scope.cross_rank_changed_regions if scope else (),
        )

    # ------------------------------------------------------------------
    # Bootstrap
    # ------------------------------------------------------------------

    def bootstrap(
        self,
        lots: Sequence[AuctionLotRecord],
        valuation_cutoff_ts: int = DEFAULT_CUTOFF_TS,
        operation_id: Optional[str] = None,
    ) -> CumulativeSnapshot:
        """Ingest the full initial catalog and publish cumulative snapshot SNAP-000001."""
        with self._lock:
            op_id = operation_id or "OP-000001-BASELINE"
            existing = self._existing_result(op_id)
            if existing is not None:
                return existing.snapshot
            self._cutoff_ts = int(valuation_cutoff_ts)
            parsed_lots = self._coerce_lots(lots)
            ingest = self._ingestor.ingest(parsed_lots, valuation_cutoff_ts=self._cutoff_ts)
            self._install_catalog_from_slots(ingest.slots)

            now = now_ts()
            partials = self._compute_all_partials(
                self._catalog, self._rule, self._lock_rev, self._cohort_scope
            )
            fold = self._merge_global(partials, self._rule, self._lock_rev)
            region_folds = self._merge_region_folds(
                partials, self._rule, self._lock_rev, self._region_of_shard
            )
            self._partial_cache = dict(partials)
            self._region_fold_cache = dict(region_folds)

            artifacts, bumped, cross_changed = self._build_artifacts(
                seq=1,
                fold=fold,
                region_folds=region_folds,
                prev_artifacts={},
                now=now,
            )
            planned = self._planner.plan(
                operation_id=op_id,
                op_type=OP_BASELINE,
                target_shard_ids=(),
                shard_region_before=self._region_of_shard,
                cached_partial_ids=(),
                shard_total=len(self._catalog),
            )
            scope = self._finalize_scope(
                planned,
                before_digest="",
                after_digest=fold.digest_sha256,
                artifacts_before={},
                artifacts_after=artifacts,
                bumped_regions=bumped,
                cross_changed_regions=cross_changed,
                now=now,
                details={"quarantined_lot_ids": list(ingest.quarantined_lot_ids)},
            )
            snap = self._make_snapshot(
                seq=1,
                op_type=OP_BASELINE,
                operation_id=op_id,
                parent_seq=None,
                fold=fold,
                artifacts=artifacts,
                now=now,
                quarantined=ingest.quarantined_lot_ids,
                scope=scope,
            )
            payload_shards = {
                sid: [asdict(s) for s in slots] for sid, slots in sorted(self._catalog.items())
            }
            event = {
                "operation_id": op_id,
                "op_type": OP_BASELINE,
                "target_shard_ids": (),
                "target_region_codes": tuple(sorted(set(self._region_of_shard.values()))),
                "rule_version": self._rule.version_id,
                "lock_rev": self._lock_rev,
                "cohort_scope": self._cohort_scope,
                "payload": {
                    "kind": OP_BASELINE,
                    "rule": self._rule.__dict__,
                    "cutoff": self._cutoff_ts,
                    "shards": payload_shards,
                },
            }
            version_row = {
                "operation_id": op_id,
                "op_type": OP_BASELINE,
                "rule_version": self._rule.version_id,
                "lock_rev": self._lock_rev,
                "cohort_scope": self._cohort_scope,
                "created_at": now,
                "active_count": snap.active_count,
                "masked_count": snap.masked_count,
                "total_salvage_fp": snap.total_salvage_fp,
                "digest_sha256": snap.digest_sha256,
                "content_fp": snap.content_fp,
                "ranked_rows": [self._ranked_row_payload(r) for r in fold.ranked_lots],
            }
            self._store.persist_apply(
                seq=1,
                version_id=snap.version_id,
                parent_seq=None,
                event=event,
                version_row=version_row,
                decision=scope,
                region_views=[asdict(a) for a in artifacts],
                bumped_regions=bumped,
            )
            self._current_seq = 1
            self._current = snap
            self._region_artifacts = {a.region_code: a for a in artifacts}
            return snap

    # ------------------------------------------------------------------
    # Withdraw (撤单 / 撤回分片)
    # ------------------------------------------------------------------

    def apply_withdraw(
        self,
        shard_id: str,
        lot_ids: Optional[Sequence[str]] = None,
        *,
        expected_current_seq: Optional[int] = None,
        operation_id: Optional[str] = None,
    ) -> SnapshotApplyResult:
        """Withdraw a whole shard (lot_ids=None) or specific lots of one shard."""
        with self._lock:
            op_id = operation_id or f"OP-{self._current_seq + 1:06d}-WITHDRAW-{shard_id}"
            replay = self._existing_result(op_id)
            if replay is not None:
                return replay
            if self._current is None:
                raise SnapshotNotFoundError("Engine not bootstrapped; call bootstrap() first")
            self._check_expected_seq(expected_current_seq)

            region_before = dict(self._region_of_shard)
            cached_ids = tuple(self._partial_cache)
            target = str(shard_id)
            planned = self._planner.plan(
                operation_id=op_id,
                op_type=OP_WITHDRAW,
                target_shard_ids=(target,),
                shard_region_before=region_before,
                cached_partial_ids=cached_ids,
                shard_total=len(region_before),
            )

            outcome = self._mutate_withdraw(target, tuple(lot_ids) if lot_ids else None)
            self._invalidate_for_planned(planned)
            fold, region_folds = self._run_scoped_kernel(planned, self._rule, self._lock_rev)

            payload = {
                "kind": OP_WITHDRAW,
                "shard_id": target,
                "lot_ids": list(lot_ids) if lot_ids else None,
                "removed_shards": list(outcome.removed_shards),
            }
            target_regions = tuple(
                sorted({region_before.get(target, self._region_of_shard.get(target, ""))} - {""})
            )
            return self._commit_snapshot(
                op_type=OP_WITHDRAW,
                operation_id=op_id,
                planned=planned,
                fold=fold,
                region_folds=region_folds,
                event_payload=payload,
                event_target_shards=(target,),
                event_target_regions=target_regions,
                details={"mutation": "WITHDRAW", "removed_lot_ids": list(lot_ids or ())},
            )

    def _mutate_withdraw(
        self, shard_id: str, lot_ids: Optional[Tuple[str, ...]]
    ) -> _MutationOutcome:
        if shard_id not in self._catalog:
            return _MutationOutcome()
        region = self._region_of_shard.get(shard_id)
        if lot_ids is None:
            self._catalog.pop(shard_id, None)
            self._region_of_shard.pop(shard_id, None)
            return _MutationOutcome(
                changed_shards=(shard_id,), removed_shards=(shard_id,), region_codes=(region,) if region else ()
            )
        wanted = set(lot_ids)
        old_slots = self._catalog[shard_id]
        kept = tuple(s for s in old_slots if s.lot_id not in wanted)
        if not kept:
            self._catalog.pop(shard_id, None)
            self._region_of_shard.pop(shard_id, None)
            return _MutationOutcome(
                changed_shards=(shard_id,), removed_shards=(shard_id,), region_codes=(region,) if region else ()
            )
        self._catalog[shard_id] = kept
        return _MutationOutcome(changed_shards=(shard_id,), region_codes=(region,) if region else ())

    # ------------------------------------------------------------------
    # Backfill (补录 / 重传分片)
    # ------------------------------------------------------------------

    def apply_backfill(
        self,
        shard_id: Optional[str],
        lots: Sequence[AuctionLotRecord | Mapping[str, Any]],
        *,
        valuation_cutoff_ts: Optional[int] = None,
        mode: str = "REPLACE",
        expected_current_seq: Optional[int] = None,
        operation_id: Optional[str] = None,
    ) -> SnapshotApplyResult:
        """Ingest a supplementary batch for one 片区 shard and deliver a new snapshot.

        ``mode="REPLACE"`` replaces the target shard's sanitized slot set with the
        newly ingested batch; ``mode="APPEND"`` merges by ``lot_id`` (new record wins).
        """
        with self._lock:
            if mode not in ("REPLACE", "APPEND"):
                raise SnapshotScopeError(f"backfill mode must be REPLACE or APPEND, got {mode!r}")
            op_id = operation_id or f"OP-{self._current_seq + 1:06d}-BACKFILL-{shard_id or 'BATCH'}"
            replay = self._existing_result(op_id)
            if replay is not None:
                return replay
            if self._current is None:
                raise SnapshotNotFoundError("Engine not bootstrapped; call bootstrap() first")
            self._check_expected_seq(expected_current_seq)

            cutoff = self._cutoff_ts if valuation_cutoff_ts is None else int(valuation_cutoff_ts)
            parsed = self._coerce_lots(lots)
            ingest = self._ingestor.ingest(parsed, valuation_cutoff_ts=cutoff)
            groups = self._ingestor.group_by_shard(ingest.slots)
            target_shards = tuple(sorted(groups))
            primary = shard_id if shard_id in groups else (target_shards[0] if len(target_shards) == 1 else (shard_id or target_shards[0] if target_shards else shard_id))
            if shard_id is not None and shard_id not in groups and not groups:
                # Empty supplement explicitly targeting a shard: no data.
                target_shards = (shard_id,)

            region_before = dict(self._region_of_shard)
            planned = self._planner.plan(
                operation_id=op_id,
                op_type=OP_BACKFILL,
                target_shard_ids=target_shards if groups else (shard_id or "",),
                shard_region_before=region_before,
                cached_partial_ids=tuple(self._partial_cache),
                shard_total=len(region_before),
            )

            outcome = self._mutate_backfill(groups, mode)
            self._invalidate_for_planned(planned)
            fold, region_folds = self._run_scoped_kernel(planned, self._rule, self._lock_rev)

            payload_groups = {sid: [asdict(s) for s in slots] for sid, slots in sorted(groups.items())}
            payload = {
                "kind": OP_BACKFILL,
                "mode": mode,
                "primary_shard": primary,
                "groups": payload_groups,
            }
            target_regions = tuple(
                sorted({self._region_of_shard.get(sid) or region_before.get(sid) for sid in target_shards if (self._region_of_shard.get(sid) or region_before.get(sid))})
            )
            return self._commit_snapshot(
                op_type=OP_BACKFILL,
                operation_id=op_id,
                planned=planned,
                fold=fold,
                region_folds=region_folds,
                event_payload=payload,
                event_target_shards=tuple(s for s in target_shards if s),
                event_target_regions=target_regions,
                quarantined=ingest.quarantined_lot_ids,
                details={
                    "mutation": "BACKFILL",
                    "mode": mode,
                    "primary_shard": primary,
                    "quarantined_lot_ids": list(ingest.quarantined_lot_ids),
                },
            )

    @staticmethod
    def _coerce_lots(lots: Sequence[Any]) -> Tuple[AuctionLotRecord, ...]:
        if not lots:
            return ()
        if isinstance(lots[0], AuctionLotRecord):
            return tuple(lots)  # type: ignore[return-value]
        return FleetLotIngestor().parse_lot_dicts(lots)  # type: ignore[arg-type]

    def _mutate_backfill(
        self,
        groups: Mapping[str, Tuple[MaskedLotSlot, ...]],
        mode: str,
    ) -> _MutationOutcome:
        changed: List[str] = []
        regions: List[str] = []
        for sid, new_slots in groups.items():
            region = new_slots[0].region_code if new_slots else self._region_of_shard.get(sid, "UNKNOWN_REGION")
            if mode == "REPLACE" or sid not in self._catalog:
                merged = tuple(sorted(new_slots, key=lambda s: s.canonical_key))
            else:
                by_lot = {s.lot_id: s for s in self._catalog[sid]}
                for slot in new_slots:
                    by_lot[slot.lot_id] = slot
                merged = tuple(sorted(by_lot.values(), key=lambda s: s.canonical_key))
            self._catalog[sid] = merged
            self._region_of_shard[sid] = region
            changed.append(sid)
            regions.append(region)
        return _MutationOutcome(changed_shards=tuple(changed), region_codes=tuple(sorted(set(regions))))

    # ------------------------------------------------------------------
    # Rule generation change (version rollback linkage)
    # ------------------------------------------------------------------

    def apply_rule_change(
        self,
        rule: DepreciationRule,
        lock_rev: Optional[int] = None,
        *,
        operation_id: Optional[str] = None,
    ) -> SnapshotApplyResult:
        """Bind a new depreciation rule generation and rebuild a cumulative snapshot.

        Used both for publishing a rule and for rolling the rule version back.
        Previous snapshots stay pinned to their stored rule JSON and remain reproducible.
        """
        with self._lock:
            op_id = operation_id or f"OP-{self._current_seq + 1:06d}-RULE-{rule.version_id}"
            replay = self._existing_result(op_id)
            if replay is not None:
                return replay
            if self._current is None:
                raise SnapshotNotFoundError("Engine not bootstrapped; call bootstrap() first")
            rule.validate()
            self._store.register_rule(rule)
            self._rule = rule
            self._lock_rev = int(lock_rev if lock_rev is not None else self._lock_rev + 1)
            self._partial_cache.clear()
            self._region_fold_cache.clear()

            planned = self._planner.plan(
                operation_id=op_id,
                op_type=OP_RULE_ROLLBACK,
                target_shard_ids=(),
                shard_region_before=self._region_of_shard,
                cached_partial_ids=(),
                shard_total=len(self._catalog),
            )
            partials = self._compute_all_partials(
                self._catalog, self._rule, self._lock_rev, self._cohort_scope
            )
            self._partial_cache = dict(partials)
            fold = self._merge_global(partials, self._rule, self._lock_rev)
            region_folds = self._merge_region_folds(
                partials, self._rule, self._lock_rev, self._region_of_shard
            )
            self._region_fold_cache = dict(region_folds)
            return self._commit_snapshot(
                op_type=OP_RULE_ROLLBACK,
                operation_id=op_id,
                planned=planned,
                fold=fold,
                region_folds=region_folds,
                event_payload={"kind": OP_RULE_ROLLBACK, "rule": rule.__dict__},
                event_target_shards=(),
                event_target_regions=tuple(sorted(set(self._region_of_shard.values()))),
                details={"rule_version": rule.version_id, "lock_rev": self._lock_rev},
            )

    # ------------------------------------------------------------------
    # Snapshot rollback and historical reproduction
    # ------------------------------------------------------------------

    def rollback_snapshot(
        self,
        target_seq: Optional[int] = None,
        target_version_id: Optional[str] = None,
        *,
        expected_current_seq: Optional[int] = None,
        operation_id: Optional[str] = None,
    ) -> SnapshotApplyResult:
        """Restore the catalog+rule state of a historical snapshot and publish a new version.

        History is never rewritten: the rollback itself becomes a new cumulative snapshot
        whose digest equals the target snapshot's digest.
        """
        with self._lock:
            row = self._store.get_version_row(seq=target_seq, version_id=target_version_id)
            if row is None:
                raise SnapshotNotFoundError(
                    f"Rollback target not found: seq={target_seq} version_id={target_version_id}"
                )
            target = int(row["seq"])
            op_id = operation_id or f"OP-{self._current_seq + 1:06d}-ROLLBACK-{row['version_id']}"
            replay = self._existing_result(op_id)
            if replay is not None:
                return replay
            if self._current is None:
                raise SnapshotNotFoundError("Engine not bootstrapped")
            self._check_expected_seq(expected_current_seq)
            if target == self._current_seq:
                raise SnapshotScopeError("Rollback target is already the current snapshot")

            catalog, rule, scope_mode, _ = self._replay_prefix(target)
            self._catalog = catalog
            self._region_of_shard = {
                sid: slots[0].region_code for sid, slots in catalog.items() if slots
            }
            self._rule = rule
            self._lock_rev = int(row["lock_rev"])
            self._cohort_scope = scope_mode if scope_mode in COHORT_SCOPES else self._cohort_scope
            self._store.register_rule(rule)
            self._partial_cache.clear()
            self._region_fold_cache.clear()

            planned = self._planner.plan(
                operation_id=op_id,
                op_type=OP_SNAPSHOT_ROLLBACK,
                target_shard_ids=(),
                shard_region_before=self._region_of_shard,
                cached_partial_ids=(),
                shard_total=len(self._catalog),
            )
            partials = self._compute_all_partials(
                self._catalog, self._rule, self._lock_rev, self._cohort_scope, self._region_of_shard
            )
            self._partial_cache = dict(partials)
            fold = self._merge_global(partials, self._rule, self._lock_rev)
            region_folds = self._merge_region_folds(
                partials, self._rule, self._lock_rev, self._region_of_shard
            )
            self._region_fold_cache = dict(region_folds)
            result = self._commit_snapshot(
                op_type=OP_SNAPSHOT_ROLLBACK,
                operation_id=op_id,
                planned=planned,
                fold=fold,
                region_folds=region_folds,
                event_payload={"kind": OP_SNAPSHOT_ROLLBACK, "target_seq": target, "target_version_id": str(row["version_id"])},
                event_target_shards=(),
                event_target_regions=tuple(sorted(set(self._region_of_shard.values()))),
                details={
                    "rollback_target_seq": target,
                    "rollback_target_version": str(row["version_id"]),
                    "restored_digest_matches": fold.digest_sha256 == str(row["digest_sha256"]),
                },
            )
            return result

    def reproduce_snapshot(
        self,
        seq: Optional[int] = None,
        version_id: Optional[str] = None,
    ) -> ReproduceReport:
        """Rebuild a historical snapshot purely from the append-only event log and verify it."""
        with self._lock:
            row = self._store.get_version_row(seq=seq, version_id=version_id)
            if row is None:
                raise SnapshotNotFoundError(f"Snapshot not found: seq={seq} version_id={version_id}")
            target_seq = int(row["seq"])
            catalog, rule, scope_mode, replayed = self._replay_prefix(target_seq)
            lock_rev = int(row["lock_rev"])
            replay_region_map = {
                sid: slots[0].region_code for sid, slots in catalog.items() if slots
            }
            partials = self._compute_all_partials(
                catalog, rule, lock_rev, scope_mode, replay_region_map
            )
            fold = self._merge_global(partials, rule, lock_rev)
            region_folds = self._merge_region_folds(
                partials, rule, lock_rev, replay_region_map
            )
            artifacts, _, _ = self._build_artifacts(
                seq=target_seq,
                fold=fold,
                region_folds=region_folds,
                prev_artifacts={},
                now=float(row["created_at"]),
                region_map=replay_region_map,
                rule=rule,
                lock_rev=lock_rev,
            )
            content_fp = snapshot_content_fingerprint(
                rule.version_id, scope_mode, fold, {a.region_code: a.local_artifact_fp for a in artifacts}
            )
            stored_digest = str(row["digest_sha256"])
            stored_content = str(row["content_fp"])
            return ReproduceReport(
                seq=target_seq,
                version_id=str(row["version_id"]),
                stored_digest=stored_digest,
                reproduced_digest=fold.digest_sha256,
                matched=fold.digest_sha256 == stored_digest,
                content_fp_matched=content_fp == stored_content,
                replayed_events=replayed,
                rule_version=rule.version_id,
                cohort_scope=scope_mode,
            )

    def _replay_prefix(self, target_seq: int) -> Tuple[Dict[str, Tuple[MaskedLotSlot, ...]], DepreciationRule, str, int]:
        """Replay events 1..target_seq into a catalog, rule, and cohort scope."""
        rows = list(self._store.list_events())
        memo: Dict[int, Tuple[Dict[str, Tuple[MaskedLotSlot, ...]], DepreciationRule, str, int]] = {}

        def replay(upto: int) -> Tuple[Dict[str, Tuple[MaskedLotSlot, ...]], DepreciationRule, str, int]:
            if upto in memo:
                return memo[upto]
            catalog: Dict[str, Tuple[MaskedLotSlot, ...]] = {}
            rule = self._rule
            scope_mode = self._cohort_scope
            count = 0
            for r in rows:
                event_seq = int(r["seq"])
                if event_seq > upto:
                    break
                count += 1
                payload = json.loads(r["payload_json"])
                kind = str(payload.get("kind", r["op_type"]))
                if kind == OP_BASELINE:
                    rule = DepreciationRule(**payload["rule"])
                    scope_mode = str(r["cohort_scope"])
                    catalog = self._catalog_from_payload(payload.get("shards", {}))
                elif kind == OP_RULE_ROLLBACK:
                    rule = DepreciationRule(**payload["rule"])
                elif kind == OP_WITHDRAW:
                    self._replay_withdraw(catalog, payload)
                elif kind == OP_BACKFILL:
                    self._replay_backfill(catalog, payload)
                elif kind == OP_SNAPSHOT_ROLLBACK:
                    sub_catalog, sub_rule, sub_scope, _ = replay(int(payload["target_seq"]))
                    catalog = dict(sub_catalog)
                    rule = sub_rule
                    scope_mode = sub_scope
                else:
                    raise SnapshotScopeError(f"Unknown replay event kind: {kind}")
            state = (catalog, rule, scope_mode, count)
            memo[upto] = state
            return state

        return replay(target_seq)

    @staticmethod
    def _catalog_from_payload(shards: Mapping[str, Any]) -> Dict[str, Tuple[MaskedLotSlot, ...]]:
        catalog: Dict[str, Tuple[MaskedLotSlot, ...]] = {}
        for sid, slot_dicts in shards.items():
            catalog[str(sid)] = tuple(MaskedLotSlot(**item) for item in slot_dicts)
        return catalog

    @staticmethod
    def _replay_withdraw(catalog: Dict[str, Tuple[MaskedLotSlot, ...]], payload: Mapping[str, Any]) -> None:
        sid = str(payload["shard_id"])
        lot_ids = payload.get("lot_ids")
        if lot_ids is None:
            catalog.pop(sid, None)
            return
        wanted = {str(x) for x in lot_ids}
        if sid in catalog:
            kept = tuple(s for s in catalog[sid] if s.lot_id not in wanted)
            if kept:
                catalog[sid] = kept
            else:
                catalog.pop(sid, None)

    @staticmethod
    def _replay_backfill(catalog: Dict[str, Tuple[MaskedLotSlot, ...]], payload: Mapping[str, Any]) -> None:
        mode = str(payload.get("mode", "REPLACE"))
        groups = payload.get("groups", {})
        for sid, slot_dicts in groups.items():
            new_slots = tuple(MaskedLotSlot(**item) for item in slot_dicts)
            sid = str(sid)
            if mode == "APPEND" and sid in catalog:
                by_lot = {s.lot_id: s for s in catalog[sid]}
                for slot in new_slots:
                    by_lot[slot.lot_id] = slot
                catalog[sid] = tuple(sorted(by_lot.values(), key=lambda s: s.canonical_key))
            else:
                catalog[sid] = tuple(sorted(new_slots, key=lambda s: s.canonical_key))

    # ------------------------------------------------------------------
    # Scoped kernel cache maintenance
    # ------------------------------------------------------------------

    def _invalidate_for_planned(self, planned) -> None:
        for sid in planned.recompute_shard_ids:
            self._partial_cache.pop(sid, None)
        for region in planned.recompute_region_codes:
            self._region_fold_cache.pop(region, None)

    def _run_scoped_kernel(
        self,
        planned,
        rule: DepreciationRule,
        lock_rev: int,
    ) -> Tuple[SalvageFoldResult, Dict[str, SalvageFoldResult]]:
        """Re-materialize only the closure shards, then merge the cumulative partials."""
        scope_mode = planned.cohort_scope
        needed_keys = set()
        for sid in planned.recompute_shard_ids:
            if sid in self._catalog:
                region = self._region_of_shard.get(sid, "UNKNOWN_REGION")
                needed_keys.add(cohort_key(scope_mode, sid, region))
        stats_map = self._cohort_stats_map(
            self._catalog, self._region_of_shard, scope_mode, needed_keys
        )
        for sid in sorted(planned.recompute_shard_ids):
            if sid not in self._catalog:
                continue
            region = self._region_of_shard.get(sid, "UNKNOWN_REGION")
            key = cohort_key(scope_mode, sid, region)
            scaled = self._scaler.scale_lots(
                self._catalog[sid], rule=rule, lock_rev=lock_rev, stats_override=stats_map[key]
            )
            self._partial_cache[sid] = self._folder.fold_partial(scaled.features, shard_tag=sid)

        partials = {
            sid: self._partial_cache[sid]
            for sid in sorted(self._catalog)
            if sid in self._partial_cache
        }
        fold = self._merge_global(partials, rule, lock_rev)

        for region in planned.recompute_region_codes:
            region_shard_ids = [
                sid for sid in sorted(self._catalog) if self._region_of_shard.get(sid) == region
            ]
            region_partials = [self._partial_cache[sid] for sid in region_shard_ids if sid in self._partial_cache]
            if region_partials:
                self._region_fold_cache[region] = self._folder.merge_partials(
                    tuple(region_partials), rule_version=rule.version_id, lock_rev=lock_rev
                )
            else:
                self._region_fold_cache.pop(region, None)
        region_folds = dict(self._region_fold_cache)
        return fold, region_folds

    # ------------------------------------------------------------------
    # Diagnostics
    # ------------------------------------------------------------------

    def dry_run_scope(
        self,
        op_type: str,
        shard_id: str,
    ) -> Dict[str, Any]:
        """Return the planned impact closure for a hypothetical single-shard operation."""
        with self._lock:
            planned = self._planner.dry_run(
                op_type=op_type,
                shard_id=shard_id,
                shard_region=self._region_of_shard,
            )
            from .contracts import to_jsonable

            return to_jsonable(planned)

    def ranking_order(self, snapshot: Optional[CumulativeSnapshot] = None) -> Tuple[Tuple[str, int], ...]:
        """Return the deterministic cross-region ranking order for a snapshot."""
        snap = snapshot or self.current_snapshot()
        fold = snap.fold
        if fold is None:
            # Loaded snapshot: reconstruct a lightweight fold-like rows view.
            class _Rows:
                ranked_lots = snap.ranked_lots

            return cross_region_rank_order(_Rows())  # type: ignore[arg-type]
        return cross_region_rank_order(fold)

    def scope_audit_summary(self) -> Dict[str, Any]:
        """High-level audit summary for health/debug endpoints."""
        metas = self.list_snapshots()
        audits = self.list_scope_decisions(limit=1000)
        return {
            "snapshot_count": len(metas),
            "current_seq": self._current_seq,
            "audit_count": len(audits),
            "shard_count": len(self._catalog),
            "region_count": len(set(self._region_of_shard.values())),
            "cohort_scope": self._cohort_scope,
            "rule_version": self._rule.version_id,
            "lock_rev": self._lock_rev,
            "region_publish_heads": self.region_publish_state(),
        }

    # ------------------------------------------------------------------
    # Readable API aliases (withdraw/retract, backfill/supplement, replay)
    # ------------------------------------------------------------------

    def retract_shard(self, shard_id: str, *args: Any, **kwargs: Any) -> SnapshotApplyResult:
        """Alias for :meth:`apply_withdraw` (撤单 / 迟到分片撤回)."""
        return self.apply_withdraw(shard_id, *args, **kwargs)

    def withdraw(self, shard_id: str, *args: Any, **kwargs: Any) -> SnapshotApplyResult:
        """Alias for :meth:`apply_withdraw`."""
        return self.apply_withdraw(shard_id, *args, **kwargs)

    def backfill_shard(self, shard_id: Optional[str], lots: Sequence[Any], *args: Any, **kwargs: Any) -> SnapshotApplyResult:
        """Alias for :meth:`apply_backfill` (补录 / 重传分片)."""
        return self.apply_backfill(shard_id, lots, *args, **kwargs)

    def supplement_shard(self, shard_id: Optional[str], lots: Sequence[Any], *args: Any, **kwargs: Any) -> SnapshotApplyResult:
        """Alias for :meth:`apply_backfill`."""
        return self.apply_backfill(shard_id, lots, *args, **kwargs)

    def recompute_full(self) -> CumulativeSnapshot:
        """Alias for :meth:`full_recompute` (整批重核)."""
        return self.full_recompute()

    def batch_full_recompute(self) -> CumulativeSnapshot:
        """Alias for :meth:`full_recompute`."""
        return self.full_recompute()

    def snapshot_at(self, seq: Optional[int] = None, version_id: Optional[str] = None) -> CumulativeSnapshot:
        """Alias for :meth:`get_snapshot`."""
        return self.get_snapshot(seq=seq, version_id=version_id)

    def history(self) -> Tuple[SnapshotVersionMeta, ...]:
        """Alias for :meth:`list_snapshots`."""
        return self.list_snapshots()

    def versions(self) -> Tuple[SnapshotVersionMeta, ...]:
        """Alias for :meth:`list_snapshots`."""
        return self.list_snapshots()

    def rollback(
        self,
        target_seq: Optional[int] = None,
        target_version_id: Optional[str] = None,
        *args: Any,
        **kwargs: Any,
    ) -> SnapshotApplyResult:
        """Alias for :meth:`rollback_snapshot`."""
        return self.rollback_snapshot(target_seq, target_version_id, *args, **kwargs)

    def replay_snapshot(
        self, seq: Optional[int] = None, version_id: Optional[str] = None
    ) -> ReproduceReport:
        """Alias for :meth:`reproduce_snapshot`."""
        return self.reproduce_snapshot(seq=seq, version_id=version_id)

    def analyze_scope(self, op_type: str, shard_id: str) -> Dict[str, Any]:
        """Alias for :meth:`dry_run_scope`."""
        return self.dry_run_scope(op_type, shard_id)
