"""Alias module for cumulative snapshot versioning and historical replay.

Canonical implementation: :mod:`boxvan_salvage_eval.snapshot_replay`.
"""

from boxvan_salvage_eval.snapshot_replay.contracts import (
    CumulativeSnapshot,
    ReproduceReport,
    ScopeDecision,
    SnapshotApplyResult,
    SnapshotVersionMeta,
)
from boxvan_salvage_eval.snapshot_replay.service import CumulativeSnapshotEngine
from boxvan_salvage_eval.snapshot_replay.synthetic import run_snapshot_demo, run_snapshot_perf_bench

CumulativeSnapshotStore = CumulativeSnapshotEngine
SnapshotReplayEngine = CumulativeSnapshotEngine
SnapshotVersionStore = CumulativeSnapshotEngine

__all__ = [
    "CumulativeSnapshotEngine",
    "CumulativeSnapshotStore",
    "SnapshotReplayEngine",
    "SnapshotVersionStore",
    "CumulativeSnapshot",
    "SnapshotVersionMeta",
    "ScopeDecision",
    "SnapshotApplyResult",
    "ReproduceReport",
    "run_snapshot_demo",
    "run_snapshot_perf_bench",
]
