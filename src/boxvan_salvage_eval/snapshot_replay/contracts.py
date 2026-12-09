"""Contracts for impact-scoped cumulative snapshot replay.

The snapshot engine turns every withdraw (撤单/撤回分片) or backfill (补录/重传分片)
into an immutable *cumulative snapshot* that is numerically identical to a from-scratch
full-batch recomputation (整批重核).  The scope of a mutation is judged by an explicit
impact dependency graph, persisted as an auditable ``ScopeDecision`` (留痕), and every
snapshot version is replayable from the append-only event log (历史版本可复现).
"""

from dataclasses import dataclass, field
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple

from boxvan_salvage_eval.salvage_shard_fold.contracts import RankedLotResult, SalvageFoldResult

# ---------------------------------------------------------------------------
# Operation vocabulary
# ---------------------------------------------------------------------------

OP_BASELINE = "BASELINE"
OP_WITHDRAW = "WITHDRAW"  # 撤单 / 迟到分片撤回
OP_BACKFILL = "BACKFILL"  # 补录 / 瑕疵分片重传
OP_SNAPSHOT_ROLLBACK = "SNAPSHOT_ROLLBACK"  # 回退到某个历史累计快照
OP_RULE_ROLLBACK = "RULE_ROLLBACK"  # 折旧规则版本回退触发的重建

# ---------------------------------------------------------------------------
# Cohort statistics scope (the only thing that couples shard features)
# ---------------------------------------------------------------------------

COHORT_SHARD = "shard"  # each shard normalizes mileage against its own cohort
COHORT_REGION = "region"  # each 片区 normalizes against its regional cohort (default)
COHORT_GLOBAL = "global"  # one global cohort, byte-compatible with coordinator pipeline

COHORT_SCOPES: Tuple[str, ...] = (COHORT_SHARD, COHORT_REGION, COHORT_GLOBAL)

# ---------------------------------------------------------------------------
# Scope reason codes (audit trail vocabulary)
# ---------------------------------------------------------------------------

REASON_BASELINE_BOOTSTRAP = "BASELINE_BOOTSTRAP"
REASON_TARGET_DATA_CHANGED = "TARGET_SHARD_DATA_CHANGED"
REASON_COHORT_STATS_INVALIDATED = "COHORT_STATS_INVALIDATED"
REASON_RULE_VERSION_CHANGED = "RULE_VERSION_CHANGED"
REASON_GLOBAL_RANKING_REMERGE = "GLOBAL_CROSS_REGION_RANKING_REMERGE"
REASON_REGION_LOCAL_PUBLISH_CHANGED = "REGION_LOCAL_PUBLISH_CHANGED"
REASON_CROSS_SLICE_CHANGED = "CROSS_REGION_SLICE_CHANGED"
REASON_SNAPSHOT_ROLLBACK_RESTORE = "SNAPSHOT_ROLLBACK_RESTORE"
REASON_NO_EFFECT = "MUTATION_NO_EFFECT"


class SnapshotConflictError(RuntimeError):
    """Raised when a mutation carries a stale expected snapshot sequence."""


class SnapshotNotFoundError(KeyError):
    """Raised when referencing an unknown snapshot version or audit record."""


class SnapshotScopeError(ValueError):
    """Raised when a requested scope configuration or mutation is invalid."""


@dataclass(frozen=True)
class RegionArtifact:
    """Per-片区 published artifact bound to a cumulative snapshot.

    A region carries two fingerprints:

    * ``local_artifact_fp`` — the region-local fold (intra-片区 ranking/scores).
      Only a change here bumps the region's own published version, which fixes the
      over-broad republish problem (撤一个片区不再翻新所有片区发布版本).
    * ``cross_slice_fp`` — the region's rows as they appear inside the global
      cross-region cumulative ranking.  This is how cross-片区 rank movement is
      detected and audited even when the regional publish version stays put.
    """

    region_code: str
    publish_seq: int
    snapshot_seq: int
    version_id: str
    local_digest: str
    local_artifact_fp: str
    cross_slice_fp: str
    lot_count: int
    active_count: int
    total_salvage_fp: int


@dataclass(frozen=True)
class PlannedScope:
    """Dependency-graph closure computed before materialization."""

    operation_id: str
    op_type: str
    target_shard_ids: Tuple[str, ...]
    target_region_codes: Tuple[str, ...]
    cohort_scope: str
    changed_shard_ids: Tuple[str, ...]
    recompute_shard_ids: Tuple[str, ...]
    reused_shard_ids: Tuple[str, ...]
    recompute_region_codes: Tuple[str, ...]
    ranking_remerge: bool
    reason_codes: Tuple[str, ...]
    shards_total: int


@dataclass(frozen=True)
class ScopeDecision:
    """Final, audited impact scope for one operation (范围判定 + 留痕)."""

    operation_id: str
    op_type: str
    target_shard_ids: Tuple[str, ...]
    target_region_codes: Tuple[str, ...]
    cohort_scope: str
    changed_shard_ids: Tuple[str, ...]
    recompute_shard_ids: Tuple[str, ...]
    reused_shard_ids: Tuple[str, ...]
    recompute_region_codes: Tuple[str, ...]
    ranking_remerge: bool
    local_publish_changed_regions: Tuple[str, ...]
    local_publish_unchanged_regions: Tuple[str, ...]
    cross_rank_changed_regions: Tuple[str, ...]
    republished_region_codes: Tuple[str, ...]
    global_digest_before: str
    global_digest_after: str
    cross_region_rank_changed: bool
    shards_total: int
    shards_recomputed: int
    shards_reused: int
    lots_total: int
    reason_codes: Tuple[str, ...]
    scope_hash: str
    created_at: float
    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CumulativeSnapshot:
    """An immutable cumulative snapshot of the whole regional catalog."""

    seq: int
    version_id: str
    parent_seq: Optional[int]
    operation_id: str
    op_type: str
    rule_version: str
    lock_rev: int
    created_at: float
    digest_sha256: str
    content_fp: str
    cohort_scope: str
    active_count: int
    masked_count: int
    total_salvage_fp: int
    region_artifacts: Tuple[RegionArtifact, ...]
    quarantined_lot_ids: Tuple[str, ...] = ()
    scope: Optional[ScopeDecision] = None
    fold: Optional[SalvageFoldResult] = None
    ranked_lots: Tuple[RankedLotResult, ...] = ()
    idempotent_replay: bool = False


@dataclass(frozen=True)
class SnapshotApplyResult:
    """Receipt returned after a withdraw/backfill/rollback operation."""

    operation_id: str
    op_type: str
    snapshot: CumulativeSnapshot
    scope: ScopeDecision
    persisted: bool
    idempotent_replay: bool = False
    quarantined_lot_ids: Tuple[str, ...] = ()
    recomputed_shard_count: int = 0
    reused_shard_count: int = 0
    republished_regions: Tuple[str, ...] = ()
    cross_rank_changed_regions: Tuple[str, ...] = ()


@dataclass(frozen=True)
class SnapshotVersionMeta:
    """Lightweight history row for a cumulative snapshot version."""

    seq: int
    version_id: str
    parent_seq: Optional[int]
    operation_id: str
    op_type: str
    rule_version: str
    lock_rev: int
    cohort_scope: str
    created_at: float
    active_count: int
    masked_count: int
    total_salvage_fp: int
    digest_sha256: str
    content_fp: str
    current: bool


@dataclass(frozen=True)
class ReproduceReport:
    """Result of rebuilding one historical snapshot from the event log."""

    seq: int
    version_id: str
    stored_digest: str
    reproduced_digest: str
    matched: bool
    content_fp_matched: bool
    replayed_events: int
    rule_version: str
    cohort_scope: str


@dataclass(frozen=True)
class ConsistencyReport:
    """Comparison between the current delivered snapshot and a fresh full recompute."""

    current_seq: int
    current_digest: str
    full_digest: str
    digest_matched: bool
    row_count_match: bool
    max_weight_fp_diff: int
    max_score_fp_diff: int
    mismatched_lot_ids: Tuple[str, ...]


@dataclass(frozen=True)
class SnapshotPerfReport:
    """Time/peak-memory ratio gate against a full-batch recomputation at scale."""

    shards: int
    lots: int
    regions: int
    op_type: str
    full_elapsed_sec: float
    scoped_elapsed_sec: float
    time_ratio: float
    full_peak_kb: float
    scoped_peak_kb: float
    memory_ratio: float
    digest_matched: bool
    scope_recomputed_shards: int
    scope_reused_shards: int
    passed_two_x: bool
    notes: Tuple[str, ...] = ()


def to_jsonable(value: Any) -> Any:
    """Convert dataclasses/tuples recursively into JSON-safe plain structures."""
    import dataclasses

    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {k: to_jsonable(v) for k, v in dataclasses.asdict(value).items()}
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [to_jsonable(v) for v in value]
    return value
