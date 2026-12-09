"""Alias module for the incremental impact-scoped snapshot engine.

Canonical implementation: :mod:`boxvan_salvage_eval.snapshot_replay`.
"""

from boxvan_salvage_eval.snapshot_replay.contracts import (
    ScopeDecision,
    CumulativeSnapshot,
    SnapshotApplyResult,
    SnapshotConflictError,
    SnapshotNotFoundError,
    SnapshotPerfReport,
    SnapshotScopeError,
)
from boxvan_salvage_eval.snapshot_replay.scope import ImpactDependencyGraph, ScopePlanner
from boxvan_salvage_eval.snapshot_replay.service import CumulativeSnapshotEngine

IncrementalSnapshotEngine = CumulativeSnapshotEngine
SnapshotManager = CumulativeSnapshotEngine
SnapshotCoordinator = CumulativeSnapshotEngine
ScopeAnalyzer = ScopePlanner

__all__ = [
    "CumulativeSnapshotEngine",
    "IncrementalSnapshotEngine",
    "SnapshotManager",
    "SnapshotCoordinator",
    "ScopePlanner",
    "ScopeAnalyzer",
    "ImpactDependencyGraph",
    "ScopeDecision",
    "CumulativeSnapshot",
    "SnapshotApplyResult",
    "SnapshotPerfReport",
    "SnapshotConflictError",
    "SnapshotNotFoundError",
    "SnapshotScopeError",
]
