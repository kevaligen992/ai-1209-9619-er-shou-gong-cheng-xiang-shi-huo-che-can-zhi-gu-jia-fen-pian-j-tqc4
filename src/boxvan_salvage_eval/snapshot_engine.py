"""Convenience top-level alias for the cumulative snapshot engine.

The canonical implementation lives in
``boxvan_salvage_eval.snapshot_replay``; this module re-exports the public
surface for callers that import the engine by the ``snapshot_engine`` name.
"""

from boxvan_salvage_eval.snapshot_replay.contracts import (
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
    RegionArtifact,
    ReproduceReport,
    ScopeDecision,
    SnapshotApplyResult,
    SnapshotConflictError,
    SnapshotNotFoundError,
    SnapshotPerfReport,
    SnapshotScopeError,
    SnapshotVersionMeta,
)
from boxvan_salvage_eval.snapshot_replay.scope import ImpactDependencyGraph, ScopePlanner
from boxvan_salvage_eval.snapshot_replay.service import CumulativeSnapshotEngine

# Semantic aliases for the same engine.
SnapshotScopeEngine = CumulativeSnapshotEngine
IncrementalSnapshotEngine = CumulativeSnapshotEngine
ImpactScopedSnapshotEngine = CumulativeSnapshotEngine
CumulativeSnapshotStore = CumulativeSnapshotEngine

__all__ = [
    "CumulativeSnapshotEngine",
    "SnapshotScopeEngine",
    "IncrementalSnapshotEngine",
    "ImpactScopedSnapshotEngine",
    "CumulativeSnapshotStore",
    "ScopePlanner",
    "ImpactDependencyGraph",
    "ScopeDecision",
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
    "OP_BASELINE",
    "OP_WITHDRAW",
    "OP_BACKFILL",
    "OP_SNAPSHOT_ROLLBACK",
    "OP_RULE_ROLLBACK",
    "COHORT_SHARD",
    "COHORT_REGION",
    "COHORT_GLOBAL",
]
