"""Alias module for impact-scope planning and audit trail.

Canonical implementation: :mod:`boxvan_salvage_eval.snapshot_replay`.
"""

from boxvan_salvage_eval.snapshot_replay.contracts import PlannedScope, ScopeDecision
from boxvan_salvage_eval.snapshot_replay.scope import (
    ImpactDependencyGraph,
    ScopePlanner,
    build_scope_hash,
)
from boxvan_salvage_eval.snapshot_replay.service import CumulativeSnapshotEngine

ImpactScopeAnalyzer = ScopePlanner
ScopeAnalyzer = ScopePlanner
ImpactScopeEngine = CumulativeSnapshotEngine
ScopeEngine = CumulativeSnapshotEngine

__all__ = [
    "ScopePlanner",
    "ImpactScopeAnalyzer",
    "ScopeAnalyzer",
    "ImpactDependencyGraph",
    "ImpactScopeEngine",
    "ScopeEngine",
    "CumulativeSnapshotEngine",
    "ScopeDecision",
    "PlannedScope",
    "build_scope_hash",
]
