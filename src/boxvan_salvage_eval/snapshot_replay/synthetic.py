"""Deterministic 10k-shard dataset generator, narrative demo, and 2x budget bench."""

import gc
import random
import time
import tracemalloc
from dataclasses import asdict
from typing import Any, Dict, List, Optional, Sequence, Tuple

from boxvan_salvage_eval.auction_wal_db.contracts import DepreciationRule
from boxvan_salvage_eval.fleet_lot_ingest.contracts import AuctionLotRecord

from .contracts import (
    COHORT_REGION,
    OP_BACKFILL,
    OP_WITHDRAW,
    SnapshotPerfReport,
    to_jsonable,
)
from .service import CumulativeSnapshotEngine


def generate_shard_lots(
    num_shards: int = 10_000,
    lots_per_shard: int = 1,
    num_regions: int = 8,
    seed: int = 2611,
    base_ts: int = 1_750_000_000,
    pad_every: int = 23,
) -> List[AuctionLotRecord]:
    """Generate a deterministic catalog with ``num_shards`` distinct shards.

    Shards cycle across ``num_regions`` 片区 so each region owns
    ``num_shards / num_regions`` shards (when divisible).  A deterministic fraction
    of lots are ``UNSOLD_PAD`` slots to exercise zero-contribution masking.
    """
    if num_shards <= 0:
        raise ValueError("num_shards must be positive")
    rng = random.Random(seed)
    regions = [f"片区R{i:02d}" for i in range(num_regions)]
    lots: List[AuctionLotRecord] = []
    lot_index = 0
    for shard_index in range(num_shards):
        region = regions[shard_index % num_regions]
        shard_id = f"SHARD-{shard_index:06d}"
        for _ in range(lots_per_shard):
            is_pad = (lot_index % pad_every == pad_every - 1)
            odometer = (
                None
                if is_pad
                else round(28_000.0 + (lot_index % 700) * 190.0 + rng.uniform(0.0, 800.0), 2)
            )
            status = "UNSOLD_PAD" if is_pad else "ACTIVE"
            reserve = 0.0 if is_pad else 90_000.0 + (lot_index % 15) * 7_200.0
            lots.append(
                AuctionLotRecord(
                    lot_id=f"LOT-{lot_index:08d}",
                    region_code=region,
                    shard_id=shard_id,
                    axle_count=2 + (lot_index % 2),
                    box_volume_m3=26.0 + (lot_index % 6) * 4.0,
                    odometer_km=odometer,
                    age_months=16 + (lot_index % 52),
                    reserve_price_cny=reserve,
                    auction_ts=base_ts + lot_index * 7,
                    slot_status=status,
                )
            )
            lot_index += 1
    return lots


def _traced_call(fn):
    """Run ``fn`` under tracemalloc and return ``(result, elapsed, peak_kb)``."""
    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    result = fn()
    elapsed = max(1e-6, time.perf_counter() - t0)
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return result, elapsed, peak_bytes / 1024.0


def run_snapshot_perf_bench(
    num_shards: int = 10_000,
    lots_per_shard: int = 1,
    num_regions: int = 8,
    seed: int = 2611,
    op_type: str = OP_WITHDRAW,
    db_path: str = ":memory:",
    cohort_scope: str = COHORT_REGION,
    budget_ratio: float = 2.0,
) -> SnapshotPerfReport:
    """Compare scoped withdraw/backfill delivery against a full-batch recompute.

    The gate required by the task: at 10k shards both elapsed time and tracemalloc
    peak memory of the scoped path must be no more than ``budget_ratio`` (default 2x)
    of the from-scratch full recomputation, and the scoped snapshot digest must equal
    the post-mutation full recompute digest.
    """
    lots = generate_shard_lots(
        num_shards=num_shards,
        lots_per_shard=lots_per_shard,
        num_regions=num_regions,
        seed=seed,
    )
    cutoff = 2_000_000_000
    engine = CumulativeSnapshotEngine(db_path=db_path, cohort_scope=cohort_scope)
    notes: List[str] = []
    try:
        engine.bootstrap(lots, valuation_cutoff_ts=cutoff, operation_id="bench-bootstrap")
        target_shard = f"SHARD-{num_shards // 2:06d}"

        full_snap, t_full, peak_full_kb = _traced_call(engine.full_recompute)
        del full_snap
        gc.collect()

        if op_type == OP_BACKFILL:
            target_region = engine.region_of_shard(target_shard)
            if target_region is None:
                target_region = f"片区R{(num_shards // 2) % num_regions:02d}"
            supplement = [
                AuctionLotRecord(
                    lot_id="BENCH-BACKFILL-0001",
                    region_code=target_region,
                    shard_id=target_shard,
                    axle_count=4,
                    box_volume_m3=52.0,
                    odometer_km=8_000.0,
                    age_months=6,
                    reserve_price_cny=260_000.0,
                    auction_ts=cutoff - 100,
                    slot_status="ACTIVE",
                )
            ]

            def scoped_call():
                return engine.apply_backfill(
                    target_shard,
                    supplement,
                    valuation_cutoff_ts=cutoff,
                    mode="APPEND",
                    operation_id="bench-backfill",
                )

        else:

            def scoped_call():
                return engine.apply_withdraw(target_shard, operation_id="bench-withdraw")

        result, t_scoped, peak_scoped_kb = _traced_call(scoped_call)
        truth = engine.full_recompute()
        digest_matched = result.snapshot.digest_sha256 == truth.digest_sha256
        time_ratio = t_scoped / t_full
        memory_ratio = peak_scoped_kb / max(peak_full_kb, 1.0)
        passed = (
            digest_matched
            and time_ratio <= budget_ratio
            and memory_ratio <= budget_ratio
        )
        if time_ratio > budget_ratio:
            notes.append(f"time ratio {time_ratio:.3f} exceeds {budget_ratio}")
        if memory_ratio > budget_ratio:
            notes.append(f"memory ratio {memory_ratio:.3f} exceeds {budget_ratio}")
        if not digest_matched:
            notes.append("scoped snapshot digest differs from full recompute")
        scope = result.scope
        return SnapshotPerfReport(
            shards=num_shards,
            lots=len(lots) + (1 if op_type == OP_BACKFILL else 0),
            regions=num_regions,
            op_type=op_type,
            full_elapsed_sec=round(t_full, 6),
            scoped_elapsed_sec=round(t_scoped, 6),
            time_ratio=round(time_ratio, 4),
            full_peak_kb=round(peak_full_kb, 2),
            scoped_peak_kb=round(peak_scoped_kb, 2),
            memory_ratio=round(memory_ratio, 4),
            digest_matched=digest_matched,
            scope_recomputed_shards=scope.shards_recomputed,
            scope_reused_shards=scope.shards_reused,
            passed_two_x=passed,
            notes=tuple(notes),
        )
    finally:
        engine.close()


# ---------------------------------------------------------------------------
# Narrative end-to-end demo (small, hand-designed cross-region rank shift)
# ---------------------------------------------------------------------------

def _demo_lots(cutoff: int) -> List[AuctionLotRecord]:
    ts = lambda offset: cutoff - offset  # noqa: E731
    return [
        # 华东-宁波 (R_A): two shards
        AuctionLotRecord("DEMO-A-01", "华东-宁波", "DEMO-A1", 2, 32.0, 60000.0, 24, 120000.0, ts(120), "ACTIVE"),
        AuctionLotRecord("DEMO-A-02", "华东-宁波", "DEMO-A2", 2, 28.0, 120000.0, 40, 90000.0, ts(110), "ACTIVE"),
        # 华北-沧州 (R_B): current cross-region rank leader
        AuctionLotRecord("DEMO-B-01", "华北-沧州", "DEMO-B1", 3, 44.0, 25000.0, 12, 180000.0, ts(100), "ACTIVE"),
        AuctionLotRecord("DEMO-B-02", "华北-沧州", "DEMO-B2", 2, 30.0, 70000.0, 30, 110000.0, ts(90), "ACTIVE"),
        # 华南-佛山 (R_C): one normal shard + one shard carrying a pad and a lot
        AuctionLotRecord("DEMO-C-01", "华南-佛山", "DEMO-C1", 2, 26.0, 90000.0, 36, 95000.0, ts(80), "ACTIVE"),
        AuctionLotRecord("DEMO-C-PAD", "华南-佛山", "DEMO-C2", 2, 30.0, None, 20, 0.0, ts(70), "UNSOLD_PAD"),
        AuctionLotRecord("DEMO-C-02", "华南-佛山", "DEMO-C2", 2, 34.0, 55000.0, 22, 105000.0, ts(60), "ACTIVE"),
    ]


def _top_lot(engine: CumulativeSnapshotEngine, snap: Any) -> str:
    order = engine.ranking_order(snap)
    return order[0][0] if order else ""


def run_snapshot_demo(db_path: str = ":memory:") -> Dict[str, Any]:
    """Run the full withdraw/backfill/rollback/replay narrative with assertions."""
    cutoff = 1_900_000_000
    checks: Dict[str, bool] = {}
    timeline: List[Dict[str, Any]] = []

    engine = CumulativeSnapshotEngine(db_path=db_path, cohort_scope=COHORT_REGION)
    try:
        snap1 = engine.bootstrap(_demo_lots(cutoff), valuation_cutoff_ts=cutoff, operation_id="demo-baseline")
        checks["baseline_matches_full_recompute"] = engine.verify_current_against_full().digest_matched
        top_before = _top_lot(engine, snap1)
        timeline.append({"step": "bootstrap", "seq": snap1.seq, "version": snap1.version_id,
                         "digest": snap1.digest_sha256[:16], "top_lot": top_before,
                         "region_publish": {a.region_code: a.version_id for a in snap1.region_artifacts}})

        # 1) Withdraw one shard in 华南-佛山 only.
        wd = engine.apply_withdraw("DEMO-C1", operation_id="demo-withdraw-c1")
        snap2 = wd.snapshot
        checks["withdraw_scope_is_single_region"] = (
            wd.scope.target_region_codes == ("华南-佛山",)
            and wd.scope.recompute_region_codes == ("华南-佛山",)
        )
        checks["withdraw_recomputes_only_target_region_shards"] = set(wd.scope.recompute_shard_ids) == {"DEMO-C1", "DEMO-C2"}
        checks["withdraw_reuses_other_region_shards"] = set(wd.scope.reused_shard_ids) == {"DEMO-A1", "DEMO-A2", "DEMO-B1", "DEMO-B2"}
        checks["withdraw_only_target_region_republished"] = wd.scope.republished_region_codes == ("华南-佛山",)
        pub_after_wd = {a.region_code: a.version_id for a in snap2.region_artifacts}
        pub_before = {a.region_code: a.version_id for a in snap1.region_artifacts}
        checks["other_region_publish_versions_unchanged"] = (
            pub_after_wd["华东-宁波"] == pub_before["华东-宁波"]
            and pub_after_wd["华北-沧州"] == pub_before["华北-沧州"]
            and pub_after_wd["华南-佛山"] != pub_before["华南-佛山"]
            and pub_after_wd["华南-佛山"].endswith("P000002")
        )
        checks["withdraw_snapshot_matches_full_recompute"] = engine.verify_current_against_full().digest_matched
        timeline.append({"step": "withdraw_DEMO-C1", "seq": snap2.seq, "version": snap2.version_id,
                         "digest": snap2.digest_sha256[:16], "scope": to_jsonable(wd.scope),
                         "region_publish": pub_after_wd,
                         "cross_rank_changed_regions": list(wd.scope.cross_rank_changed_regions)})

        # 2) Backfill a superstar lot into 华东-宁波 / DEMO-A2.
        supplement = [
            AuctionLotRecord("DEMO-A-NEW", "华东-宁波", "DEMO-A2", 4, 52.0, 8000.0, 6, 260000.0, cutoff - 30, "ACTIVE"),
        ]
        bf = engine.apply_backfill(
            "DEMO-A2", supplement, valuation_cutoff_ts=cutoff, mode="APPEND", operation_id="demo-backfill-a-new"
        )
        snap3 = bf.snapshot
        top_after_backfill = _top_lot(engine, snap3)
        checks["backfill_scope_is_single_region"] = bf.scope.target_region_codes == ("华东-宁波",)
        checks["backfill_only_target_region_republished"] = bf.scope.republished_region_codes == ("华东-宁波",)
        checks["cross_region_rank_leader_changed"] = top_before == "DEMO-B-01" and top_after_backfill == "DEMO-A-NEW"
        checks["backfill_audit_records_cross_region_impact"] = "华北-沧州" in bf.scope.cross_rank_changed_regions
        checks["backfill_snapshot_matches_full_recompute"] = engine.verify_current_against_full().digest_matched
        timeline.append({"step": "backfill_DEMO-A-NEW", "seq": snap3.seq, "version": snap3.version_id,
                          "digest": snap3.digest_sha256[:16], "top_lot": top_after_backfill,
                          "scope": to_jsonable(bf.scope),
                          "region_publish": {a.region_code: a.version_id for a in snap3.region_artifacts}})

        # 3) Rule publish + rollback: old snapshots stay reproducible under pinned rules.
        rule_v2 = DepreciationRule("dep-v2", 0.66, 0.0024, 0.008, 3.2, 2.0, 0.035, 0.025)
        rv2 = engine.apply_rule_change(rule_v2, lock_rev=2, operation_id="demo-rule-v2")
        checks["rule_v2_snapshot_matches_full"] = engine.verify_current_against_full().digest_matched
        rule_v1 = DepreciationRule("dep-v1", 0.72, 0.0018, 0.0065, 3.5, 2.5, 0.04, 0.02)
        rv1 = engine.apply_rule_change(rule_v1, lock_rev=3, operation_id="demo-rule-v1-rollback")
        checks["rule_rollback_snapshot_matches_full"] = engine.verify_current_against_full().digest_matched
        timeline.append({"step": "rule_publish_v2", "seq": rv2.snapshot.seq, "rule": "dep-v2",
                         "digest": rv2.snapshot.digest_sha256[:16]})
        timeline.append({"step": "rule_rollback_v1", "seq": rv1.snapshot.seq, "rule": "dep-v1",
                         "digest": rv1.snapshot.digest_sha256[:16]})

        # 4) Roll the cumulative snapshot back to the post-withdraw version (seq=2).
        rb = engine.rollback_snapshot(target_seq=2, operation_id="demo-rollback-to-snap2")
        snap6 = rb.snapshot
        checks["snapshot_rollback_restores_target_digest"] = snap6.digest_sha256 == snap2.digest_sha256
        checks["rollback_scope_audit_present"] = rb.scope.op_type == "SNAPSHOT_ROLLBACK"
        timeline.append({"step": "rollback_to_snap2", "seq": snap6.seq, "version": snap6.version_id,
                         "digest": snap6.digest_sha256[:16], "target_digest": snap2.digest_sha256[:16]})

        # 5) Every historical version must reproduce from the event log.
        reproduction = {}
        all_repro = True
        for meta in engine.list_snapshots():
            rep = engine.reproduce_snapshot(seq=meta.seq)
            reproduction[meta.version_id] = {
                "matched": rep.matched,
                "content_fp_matched": rep.content_fp_matched,
                "rule_version": rep.rule_version,
                "replayed_events": rep.replayed_events,
            }
            all_repro = all_repro and rep.matched and rep.content_fp_matched
        checks["all_historical_versions_reproducible"] = all_repro
        checks["reproduce_snap2_exact"] = engine.reproduce_snapshot(seq=2).matched
        checks["reproduce_rule_v2_generation_exact"] = engine.reproduce_snapshot(seq=4).matched

        audits = engine.list_scope_decisions(limit=100)
        checks["scope_audits_persisted_with_hash"] = len(audits) >= 6 and all(a.get("scope_hash") for a in audits)
        publish_history = engine.region_publish_history()
        checks["region_publish_chain_only_bumped_changed_regions"] = any(
            row["region_code"] == "华南-佛山" and row["publish_seq"] == 2 for row in publish_history
        )

        return {
            "demo_status": "ok" if all(checks.values()) else "FAILED",
            "all_checks_passed": all(checks.values()),
            "checks": checks,
            "top_rank_baseline": top_before,
            "top_rank_after_backfill": top_after_backfill,
            "snapshot_count": len(engine.list_snapshots()),
            "audit_count": len(audits),
            "reproduction": reproduction,
            "region_publish_history": [
                {k: row[k] for k in ("region_code", "publish_seq", "snapshot_seq", "version_id")}
                for row in publish_history
            ],
            "timeline": timeline,
        }
    finally:
        engine.close()
