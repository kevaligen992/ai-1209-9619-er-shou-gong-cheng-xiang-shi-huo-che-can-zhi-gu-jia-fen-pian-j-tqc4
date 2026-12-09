"""Impact-scoped cumulative snapshot replay engine (撤单/补录增量快照).

Public facade::

    from boxvan_salvage_eval.snapshot_replay import (
        CumulativeSnapshotEngine,
        ScopeDecision,
        CumulativeSnapshot,
        SnapshotApplyResult,
        run_snapshot_demo,
        run_snapshot_perf_bench,
        generate_shard_lots,
    )
"""

from .contracts import (
    COHORT_GLOBAL,
    COHORT_REGION,
    COHORT_SHARD,
    OP_BACKFILL,
    OP_BASELINE,
    OP_RULE_ROLLBACK,
    OP_SNAPSHOT_ROLLBACK,
    OP_WITHDRAW,
    ConsistencyReport,
    CumulativeSnapshot,
    PlannedScope,
    RegionArtifact,
    ReproduceReport,
    ScopeDecision,
    SnapshotApplyResult,
    SnapshotConflictError,
    SnapshotNotFoundError,
    SnapshotPerfReport,
    SnapshotScopeError,
    SnapshotVersionMeta,
    to_jsonable,
)
from .scope import ImpactDependencyGraph, ScopePlanner, cross_region_rank_order
from .service import DEFAULT_RULE, DEFAULT_CUTOFF_TS, CumulativeSnapshotEngine
from .synthetic import generate_shard_lots, run_snapshot_demo, run_snapshot_perf_bench

# Naming aliases for the orchestrator, covering common caller conventions.
SnapshotEngine = CumulativeSnapshotEngine
IncrementalSnapshotEngine = CumulativeSnapshotEngine
ImpactScopedSnapshotEngine = CumulativeSnapshotEngine
SnapshotReplayEngine = CumulativeSnapshotEngine

__all__ = [
    "CumulativeSnapshotEngine",
    "SnapshotEngine",
    "IncrementalSnapshotEngine",
    "ImpactScopedSnapshotEngine",
    "SnapshotReplayEngine",
    "ScopePlanner",
    "ImpactDependencyGraph",
    "cross_region_rank_order",
    "ScopeDecision",
    "PlannedScope",
    "CumulativeSnapshot",
    "SnapshotApplyResult",
    "SnapshotVersionMeta",
    "RegionArtifact",
    "ReproduceReport",
    "ConsistencyReport",
    "SnapshotPerfReport",
    "SnapshotConflictError",
    "SnapshotNotFoundError",
    "SnapshotScopeError",
    "to_jsonable",
    "run_snapshot_demo",
    "run_snapshot_perf_bench",
    "generate_shard_lots",
    "OP_BASELINE",
    "OP_WITHDRAW",
    "OP_BACKFILL",
    "OP_SNAPSHOT_ROLLBACK",
    "OP_RULE_ROLLBACK",
    "COHORT_SHARD",
    "COHORT_REGION",
    "COHORT_GLOBAL",
    "DEFAULT_RULE",
    "DEFAULT_CUTOFF_TS",
]
