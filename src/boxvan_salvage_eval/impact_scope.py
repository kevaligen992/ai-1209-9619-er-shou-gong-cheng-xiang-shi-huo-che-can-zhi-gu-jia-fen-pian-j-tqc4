"""Impact-scope analysis facade for the cumulative snapshot subsystem.

Re-exports the scope planner, dependency graph, and scope contracts so the
"系统判断实际影响后给出并留痕" capability is importable as ``impact_scope``.
"""

from boxvan_salvage_eval.snapshot_replay.contracts import (
    PlannedScope,
    ScopeDecision,
    SnapshotScopeError,
)
from boxvan_salvage_eval.snapshot_replay.scope import (
    ImpactDependencyGraph,
    ScopePlanner,
    build_scope_hash,
    cross_region_rank_order,
    slot_content_fingerprint,
)
from boxvan_salvage_eval.snapshot_replay.service import CumulativeSnapshotEngine

# Alias naming the orchestrator by its impact-scope responsibility.
ImpactScopeAnalyzer = ScopePlanner
ImpactScopeEngine = CumulativeSnapshotEngine

__all__ = [
    "ScopePlanner",
    "ImpactScopeAnalyzer",
    "ImpactDependencyGraph",
    "ImpactScopeEngine",
    "CumulativeSnapshotEngine",
    "ScopeDecision",
    "PlannedScope",
    "SnapshotScopeError",
    "build_scope_hash",
    "cross_region_rank_order",
    "slot_content_fingerprint",
]
