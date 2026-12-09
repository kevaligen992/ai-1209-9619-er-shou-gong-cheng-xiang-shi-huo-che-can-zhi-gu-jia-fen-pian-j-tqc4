"""Tests for impact-scoped cumulative snapshots, scope audit, replay, HTTP, and 2x bench."""

import io
import json
import os
import random
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from boxvan_salvage_eval.auction_wal_db.contracts import DepreciationRule
from boxvan_salvage_eval.cli import main as cli_main
from boxvan_salvage_eval.coordinator import SalvageEvaluationCoordinator
from boxvan_salvage_eval.fleet_lot_ingest.contracts import AuctionLotRecord
from boxvan_salvage_eval.fleet_lot_ingest.service import FleetLotIngestor
from boxvan_salvage_eval.http_api import SalvageHttpRouter
from boxvan_salvage_eval.odometer_pad_mask.service import OdometerPadScaler
from boxvan_salvage_eval.salvage_shard_fold.service import SalvageShardFolder
from boxvan_salvage_eval.snapshot_replay import (
    COHORT_GLOBAL,
    COHORT_REGION,
    COHORT_SHARD,
    CumulativeSnapshotEngine,
    run_snapshot_demo,
    run_snapshot_perf_bench,
)
from boxvan_salvage_eval.snapshot_engine import CumulativeSnapshotEngine as AliasEngine
from boxvan_salvage_eval.impact_scope import ScopePlanner as AliasPlanner


CUTOFF = 1_900_000_000
RULE_V1 = DepreciationRule("dep-v1", 0.72, 0.0018, 0.0065, 3.5, 2.5, 0.04, 0.02)
RULE_V2 = DepreciationRule("dep-v2", 0.66, 0.0024, 0.008, 3.2, 2.0, 0.035, 0.025)


def make_scope_lots(seed: int = 11):
    """Three 片区, two shards each, two active lots per shard plus one pad."""
    rng = random.Random(seed)
    plan = {
        "华东-宁波": ("EAST-A", "EAST-B"),
        "华北-沧州": ("NORTH-A", "NORTH-B"),
        "华南-佛山": ("SOUTH-A", "SOUTH-B"),
    }
    lots = []
    idx = 0
    for region, shards in plan.items():
        for shard in shards:
            for j in range(2):
                idx += 1
                lots.append(
                    AuctionLotRecord(
                        lot_id=f"L-{region[:2]}-{shard}-{j}",
                        region_code=region,
                        shard_id=shard,
                        axle_count=2 + (idx % 2),
                        box_volume_m3=30.0 + j * 6.0 + rng.uniform(0, 2),
                        odometer_km=round(40_000.0 + idx * 3_500.0 + j * 1_200.0, 2),
                        age_months=20 + (idx % 30),
                        reserve_price_cny=100_000.0 + idx * 4_200.0,
                        auction_ts=CUTOFF - idx * 10,
                        slot_status="ACTIVE",
                    )
                )
    lots.append(
        AuctionLotRecord("L-PAD", "华南-佛山", "SOUTH-B", 2, 30.0, None, 20, 0.0, CUTOFF - 5, "UNSOLD_PAD")
    )
    lots.append(
        AuctionLotRecord("L-FUTURE", "华东-宁波", "EAST-A", 2, 30.0, 50000.0, 20, 120000.0, CUTOFF + 999, "ACTIVE")
    )
    return lots


def legacy_full_fold(lots, cutoff=CUTOFF, rule=RULE_V1):
    """The original end-to-end batch kernel (global cohort stats + shard folds + merge)."""
    ingestor = FleetLotIngestor()
    scaler = OdometerPadScaler()
    folder = SalvageShardFolder()
    ingest = ingestor.ingest(lots, valuation_cutoff_ts=cutoff)
    scaled_all = scaler.scale_lots(ingest.slots, rule=rule, lock_rev=1)
    groups = ingestor.group_by_shard(ingest.slots)
    partials = []
    for shard_id, shard_slots in groups.items():
        shard_scaled = scaler.scale_lots(
            shard_slots, rule=rule, lock_rev=1, stats_override=scaled_all.stats
        )
        partials.append(folder.fold_partial(shard_scaled.features, shard_tag=shard_id))
    return folder.merge_partials(partials, rule_version=rule.version_id, lock_rev=1)


class TestSnapshotKernelParity(unittest.TestCase):
    """Scoped snapshots must equal the full-batch recomputation in every cohort mode."""

    def test_region_mode_scoped_snapshots_match_full_recompute(self) -> None:
        lots = make_scope_lots()
        engine = CumulativeSnapshotEngine(":memory:", rule=RULE_V1, cohort_scope=COHORT_REGION)
        try:
            snap1 = engine.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="boot")
            self.assertTrue(engine.verify_current_against_full().digest_matched)
            self.assertIn("L-FUTURE", snap1.quarantined_lot_ids)

            wd = engine.apply_withdraw("SOUTH-A", operation_id="wd-south-a")
            truth_after_wd = engine.full_recompute()
            self.assertEqual(wd.snapshot.digest_sha256, truth_after_wd.digest_sha256)
            report = engine.verify_current_against_full()
            self.assertTrue(report.digest_matched)
            self.assertEqual(report.max_weight_fp_diff, 0)
            self.assertEqual(report.mismatched_lot_ids, ())

            supplement = [
                AuctionLotRecord(
                    "L-EAST-NEW", "华东-宁波", "EAST-A", 4, 52.0, 8_000.0, 6, 260_000.0, CUTOFF - 30, "ACTIVE"
                )
            ]
            bf = engine.apply_backfill(
                "EAST-A", supplement, valuation_cutoff_ts=CUTOFF, mode="APPEND", operation_id="bf-east"
            )
            truth_after_bf = engine.full_recompute()
            self.assertEqual(bf.snapshot.digest_sha256, truth_after_bf.digest_sha256)
            self.assertTrue(engine.verify_current_against_full().digest_matched)
        finally:
            engine.close()

    def test_shard_and_global_modes_also_keep_parity(self) -> None:
        lots = make_scope_lots()
        for mode in (COHORT_SHARD, COHORT_GLOBAL):
            engine = CumulativeSnapshotEngine(":memory:", rule=RULE_V1, cohort_scope=mode)
            try:
                engine.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="boot")
                wd = engine.apply_withdraw("NORTH-B", operation_id=f"wd-{mode}")
                self.assertTrue(engine.verify_current_against_full().digest_matched, msg=mode)
                self.assertEqual(
                    wd.snapshot.digest_sha256, engine.full_recompute().digest_sha256, msg=mode
                )
                bf = engine.apply_backfill(
                    "SOUTH-A",
                    [AuctionLotRecord("L-NEW", "华南-佛山", "SOUTH-A", 2, 33.0, 42000.0, 24, 130000.0, CUTOFF - 1, "ACTIVE")],
                    valuation_cutoff_ts=CUTOFF,
                    mode="REPLACE",
                    operation_id=f"bf-{mode}",
                )
                self.assertEqual(
                    bf.snapshot.digest_sha256, engine.full_recompute().digest_sha256, msg=mode
                )
            finally:
                engine.close()

    def test_global_mode_matches_legacy_batch_kernel_after_withdraw(self) -> None:
        lots = make_scope_lots()
        engine = CumulativeSnapshotEngine(":memory:", rule=RULE_V1, cohort_scope=COHORT_GLOBAL)
        try:
            snap = engine.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="boot-global")
            legacy_boot = legacy_full_fold(lots)
            self.assertEqual(snap.digest_sha256, legacy_boot.digest_sha256)

            result = engine.apply_withdraw("SOUTH-A", operation_id="wd-global")
            remaining = [lot for lot in lots if lot.shard_id != "SOUTH-A"]
            legacy_after = legacy_full_fold(remaining)
            self.assertEqual(result.snapshot.digest_sha256, legacy_after.digest_sha256)

            # Every fixed-point row must agree, not only the digest.
            legacy_rows = {r.lot_id: r for r in legacy_after.ranked_lots}
            for row in result.snapshot.ranked_lots:
                legacy_row = legacy_rows[row.lot_id]
                self.assertEqual(row.weight_fp, legacy_row.weight_fp)
                self.assertEqual(row.score_fp, legacy_row.score_fp)
        finally:
            engine.close()

    def test_bootstrap_is_order_invariant(self) -> None:
        lots = make_scope_lots(seed=5)
        shuffled = list(lots)
        random.Random(99).shuffle(shuffled)
        e1 = CumulativeSnapshotEngine(":memory:", cohort_scope=COHORT_REGION)
        e2 = CumulativeSnapshotEngine(":memory:", cohort_scope=COHORT_REGION)
        try:
            s1 = e1.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="a")
            s2 = e2.bootstrap(shuffled, valuation_cutoff_ts=CUTOFF, operation_id="b")
            self.assertEqual(s1.digest_sha256, s2.digest_sha256)
            self.assertEqual(s1.content_fp, s2.content_fp)
            self.assertEqual(
                [(r.lot_id, r.weight_fp, r.score_fp) for r in s1.ranked_lots],
                [(r.lot_id, r.weight_fp, r.score_fp) for r in s2.ranked_lots],
            )
        finally:
            e1.close()
            e2.close()

    def test_top_level_and_alias_imports(self) -> None:
        from boxvan_salvage_eval import CumulativeSnapshotEngine as TopEngine

        self.assertIs(TopEngine, CumulativeSnapshotEngine)
        self.assertIs(AliasEngine, CumulativeSnapshotEngine)
        self.assertTrue(callable(AliasPlanner))


class TestImpactScopeAndAudit(unittest.TestCase):
    """Scope is system-judged from the dependency closure, narrow, and audited."""

    def setUp(self) -> None:
        self.lots = make_scope_lots()
        self.engine = CumulativeSnapshotEngine(":memory:", rule=RULE_V1, cohort_scope=COHORT_REGION)
        self.snap1 = self.engine.bootstrap(self.lots, valuation_cutoff_ts=CUTOFF, operation_id="boot")

    def tearDown(self) -> None:
        self.engine.close()

    def test_withdraw_scope_is_the_target_region_closure(self) -> None:
        result = self.engine.apply_withdraw("SOUTH-A", operation_id="wd-south")
        scope = result.scope
        self.assertEqual(scope.op_type, "WITHDRAW")
        self.assertEqual(scope.target_shard_ids, ("SOUTH-A",))
        self.assertEqual(scope.target_region_codes, ("华南-佛山",))
        self.assertEqual(scope.recompute_region_codes, ("华南-佛山",))
        self.assertEqual(set(scope.recompute_shard_ids), {"SOUTH-A", "SOUTH-B"})
        self.assertEqual(
            set(scope.reused_shard_ids), {"EAST-A", "EAST-B", "NORTH-A", "NORTH-B"}
        )
        self.assertTrue(scope.ranking_remerge)
        self.assertIn("TARGET_SHARD_DATA_CHANGED", scope.reason_codes)
        self.assertIn("GLOBAL_CROSS_REGION_RANKING_REMERGE", scope.reason_codes)
        self.assertRegex(scope.scope_hash, r"^[0-9a-f]{64}$")
        self.assertEqual(scope.shards_total, 6)
        self.assertEqual(scope.shards_recomputed, 2)
        self.assertEqual(scope.shards_reused, 4)

    def test_only_changed_region_publish_version_bumps(self) -> None:
        before = {a.region_code: a.version_id for a in self.snap1.region_artifacts}
        self.assertTrue(all(v.endswith("P000001") for v in before.values()))

        result = self.engine.apply_withdraw("SOUTH-A", operation_id="wd-south")
        after = {a.region_code: a.version_id for a in result.snapshot.region_artifacts}
        self.assertEqual(result.scope.republished_region_codes, ("华南-佛山",))
        self.assertEqual(after["华南-佛山"], "REG-华南-佛山-P000002")
        self.assertEqual(after["华东-宁波"], before["华东-宁波"])
        self.assertEqual(after["华北-沧州"], before["华北-沧州"])

        history = self.engine.region_publish_history()
        south_versions = [row["publish_seq"] for row in history if row["region_code"] == "华南-佛山"]
        self.assertEqual(south_versions, [1, 2])
        east_versions = [row["publish_seq"] for row in history if row["region_code"] == "华东-宁波"]
        self.assertEqual(east_versions, [1])

    def test_scope_decision_is_persisted_as_audit_trail(self) -> None:
        result = self.engine.apply_withdraw("SOUTH-A", operation_id="wd-audit-1")
        row = self.engine.store().get_audit("wd-audit-1")
        self.assertIsNotNone(row)
        import json as _json

        stored = _json.loads(row["decision_json"])
        self.assertEqual(stored["scope_hash"], result.scope.scope_hash)
        self.assertEqual(stored["republished_region_codes"], ["华南-佛山"])
        audits = self.engine.list_scope_decisions()
        self.assertTrue(any(a["operation_id"] == "wd-audit-1" for a in audits))

    def test_backfill_scope_and_cross_region_detection(self) -> None:
        supplement = [
            AuctionLotRecord("L-EAST-NEW", "华东-宁波", "EAST-A", 4, 52.0, 8_000.0, 6, 260_000.0, CUTOFF - 30, "ACTIVE")
        ]
        result = self.engine.apply_backfill(
            "EAST-A", supplement, valuation_cutoff_ts=CUTOFF, mode="APPEND", operation_id="bf-east"
        )
        self.assertEqual(result.scope.target_region_codes, ("华东-宁波",))
        self.assertEqual(result.scope.republished_region_codes, ("华东-宁波",))
        # The global cross-region ranking is always re-merged and its slice diff is audited.
        self.assertIsInstance(result.scope.cross_rank_changed_regions, tuple)
        self.assertIn("CROSS_REGION_SLICE_CHANGED", result.scope.reason_codes)

        order = self.engine.ranking_order(result.snapshot)
        self.assertEqual(order[0][0], "L-EAST-NEW")

    def test_dry_run_scope_does_not_mutate(self) -> None:
        plan = self.engine.dry_run_scope("WITHDRAW", "EAST-A")
        self.assertEqual(plan["target_shard_ids"], ["EAST-A"])
        self.assertEqual(plan["recompute_region_codes"], ["华东-宁波"])
        self.assertEqual(self.engine.current_snapshot().seq, 1)


class TestHistoryReplayRollbackAndConcurrency(unittest.TestCase):
    """Append-only versions are reproducible and rollback is itself versioned."""

    def test_full_event_replay_reproduces_every_version(self) -> None:
        lots = make_scope_lots()
        engine = CumulativeSnapshotEngine(":memory:", rule=RULE_V1, cohort_scope=COHORT_REGION)
        try:
            engine.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="boot")
            engine.apply_withdraw("SOUTH-A", operation_id="wd-1")
            engine.apply_backfill(
                "EAST-A",
                [AuctionLotRecord("L-NEW", "华东-宁波", "EAST-A", 4, 52.0, 8000.0, 6, 260000.0, CUTOFF - 30, "ACTIVE")],
                valuation_cutoff_ts=CUTOFF,
                mode="APPEND",
                operation_id="bf-1",
            )
            engine.apply_rule_change(RULE_V2, lock_rev=2, operation_id="rule-v2")
            engine.apply_rule_change(RULE_V1, lock_rev=3, operation_id="rule-v1")
            rollback = engine.rollback_snapshot(target_seq=2, operation_id="rb-to-2")

            snap2_digest = engine.get_snapshot(seq=2).digest_sha256
            self.assertEqual(rollback.snapshot.digest_sha256, snap2_digest)
            self.assertEqual(rollback.scope.op_type, "SNAPSHOT_ROLLBACK")

            for meta in engine.list_snapshots():
                report = engine.reproduce_snapshot(seq=meta.seq)
                self.assertTrue(report.matched, msg=f"digest mismatch at {meta.version_id}")
                self.assertTrue(report.content_fp_matched, msg=f"content mismatch at {meta.version_id}")
            self.assertEqual(engine.reproduce_snapshot(version_id="SNAP-000004").rule_version, "dep-v2")
        finally:
            engine.close()

    def test_file_backed_engine_recovers_and_replays(self) -> None:
        lots = make_scope_lots()
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "snapshots.sqlite3")
            engine = CumulativeSnapshotEngine(db_path, rule=RULE_V1)
            try:
                engine.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="boot")
                engine.apply_withdraw("SOUTH-A", operation_id="wd-1")
                digest = engine.current_snapshot().digest_sha256
            finally:
                engine.close()

            reopened = CumulativeSnapshotEngine(db_path, rule=RULE_V1)
            try:
                self.assertEqual(len(reopened.list_snapshots()), 2)
                self.assertEqual(reopened.current_snapshot().digest_sha256, digest)
                report = reopened.reproduce_snapshot(seq=2)
                self.assertTrue(report.matched and report.content_fp_matched)
                result = reopened.apply_backfill(
                    "EAST-A",
                    [AuctionLotRecord("L-FILE-NEW", "华东-宁波", "EAST-A", 2, 33.0, 41000.0, 24, 130000.0, CUTOFF - 1, "ACTIVE")],
                    valuation_cutoff_ts=CUTOFF,
                    operation_id="bf-after-reopen",
                )
                self.assertTrue(reopened.verify_current_against_full().digest_matched)
                self.assertEqual(result.snapshot.seq, 3)
            finally:
                reopened.close()

    def test_idempotent_operation_id_replays_receipt(self) -> None:
        engine = CumulativeSnapshotEngine(":memory:")
        try:
            engine.bootstrap(make_scope_lots(), valuation_cutoff_ts=CUTOFF, operation_id="boot")
            first = engine.apply_withdraw("SOUTH-A", operation_id="same-op")
            second = engine.apply_withdraw("SOUTH-A", operation_id="same-op")
            self.assertFalse(first.idempotent_replay)
            self.assertTrue(second.idempotent_replay)
            self.assertEqual(first.snapshot.seq, second.snapshot.seq)
            self.assertEqual(first.snapshot.digest_sha256, second.snapshot.digest_sha256)
            self.assertEqual(len(engine.list_snapshots()), 2)
            self.assertEqual(len(engine.list_scope_decisions()), 2)
        finally:
            engine.close()

    def test_optimistic_seq_conflict_and_unknown_targets(self) -> None:
        from boxvan_salvage_eval.snapshot_replay import SnapshotConflictError, SnapshotNotFoundError

        engine = CumulativeSnapshotEngine(":memory:")
        try:
            engine.bootstrap(make_scope_lots(), valuation_cutoff_ts=CUTOFF, operation_id="boot")
            with self.assertRaises(SnapshotConflictError):
                engine.apply_withdraw("SOUTH-A", expected_current_seq=42, operation_id="stale")
            self.assertEqual(engine.current_snapshot().seq, 1)
            with self.assertRaises(SnapshotNotFoundError):
                engine.reproduce_snapshot(seq=99)
            with self.assertRaises(SnapshotNotFoundError):
                engine.rollback_snapshot(target_version_id="SNAP-999999")
        finally:
            engine.close()

    def test_region_vanish_and_reappear_via_rollback_keeps_publish_chain_unique(self) -> None:
        """A region whose only shard is withdrawn, then restored by rollback, must not collide."""
        lots = [
            AuctionLotRecord("R1-1", "华东-宁波", "ONLY-EAST", 2, 32.0, 60000.0, 24, 120000.0, CUTOFF - 10, "ACTIVE"),
            AuctionLotRecord("R2-1", "华北-沧州", "ONLY-NORTH", 3, 44.0, 25000.0, 12, 180000.0, CUTOFF - 9, "ACTIVE"),
        ]
        engine = CumulativeSnapshotEngine(":memory:")
        try:
            s1 = engine.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="boot")
            self.assertEqual({a.region_code for a in s1.region_artifacts}, {"华东-宁波", "华北-沧州"})
            # Withdraw the only shard of 华东 -> that region vanishes from current views.
            wd = engine.apply_withdraw("ONLY-EAST", operation_id="wd-east-only")
            self.assertEqual({a.region_code for a in wd.snapshot.region_artifacts}, {"华北-沧州"})
            self.assertIn("华东-宁波", wd.scope.republished_region_codes)
            # Roll back to baseline: 华东 reappears and must mint a fresh publish seq.
            rb = engine.rollback_snapshot(target_seq=1, operation_id="rb-baseline")
            self.assertEqual(rb.snapshot.digest_sha256, s1.digest_sha256)
            east = next(a for a in rb.snapshot.region_artifacts if a.region_code == "华东-宁波")
            self.assertEqual(east.publish_seq, 2)
            self.assertEqual(east.version_id, "REG-华东-宁波-P000002")
            history = engine.region_publish_history("华东-宁波")
            self.assertEqual([row["publish_seq"] for row in history], [1, 2])
            # Every historical version still reproduces.
            for meta in engine.list_snapshots():
                rep = engine.reproduce_snapshot(seq=meta.seq)
                self.assertTrue(rep.matched and rep.content_fp_matched, msg=meta.version_id)
        finally:
            engine.close()

    def test_lot_level_withdraw_and_append_merge(self) -> None:
        engine = CumulativeSnapshotEngine(":memory:", cohort_scope=COHORT_SHARD)
        try:
            lots = make_scope_lots()
            engine.bootstrap(lots, valuation_cutoff_ts=CUTOFF, operation_id="boot")
            # Remove one lot from EAST-A while keeping the shard.
            result = engine.apply_withdraw("EAST-A", lot_ids=["L-华东-EAST-A-0"], operation_id="wd-lot")
            self.assertTrue(engine.verify_current_against_full().digest_matched)
            remaining_ids = {r.lot_id for r in result.snapshot.ranked_lots}
            self.assertNotIn("L-华东-EAST-A-0", remaining_ids)
            self.assertIn("L-华东-EAST-A-1", remaining_ids)

            # APPEND merge by lot_id: re-submit an existing lot with corrected data + a new one.
            corrected = [
                AuctionLotRecord("L-华东-EAST-A-1", "华东-宁波", "EAST-A", 3, 38.0, 30000.0, 22, 140000.0, CUTOFF - 2, "ACTIVE"),
                AuctionLotRecord("L-EXTRA", "华东-宁波", "EAST-A", 2, 31.0, 52000.0, 26, 118000.0, CUTOFF - 1, "ACTIVE"),
            ]
            bf = engine.apply_backfill("EAST-A", corrected, mode="APPEND", operation_id="append-correct")
            self.assertTrue(engine.verify_current_against_full().digest_matched)
            ids = {r.lot_id for r in bf.snapshot.ranked_lots}
            self.assertIn("L-EXTRA", ids)
        finally:
            engine.close()


class TestSnapshotDemoAndPerfBudget(unittest.TestCase):
    def test_narrative_demo_all_checks_pass(self) -> None:
        report = run_snapshot_demo(db_path=":memory:")
        self.assertTrue(report["all_checks_passed"], msg=json.dumps(report["checks"], ensure_ascii=False))
        self.assertEqual(report["demo_status"], "ok")
        self.assertGreaterEqual(report["snapshot_count"], 6)

    def test_small_bench_reports_gate(self) -> None:
        report = run_snapshot_perf_bench(num_shards=240, lots_per_shard=1, num_regions=6, seed=7)
        self.assertTrue(report.digest_matched)
        self.assertTrue(report.passed_two_x)
        self.assertLessEqual(report.time_ratio, 2.0)
        self.assertLessEqual(report.memory_ratio, 2.0)

    @unittest.skipUnless(os.environ.get("BOXVAN_FULL_PERF", "1") == "1", "10k shard budget gate")
    def test_ten_k_shards_time_and_memory_within_two_x(self) -> None:
        report = run_snapshot_perf_bench(num_shards=10_000, lots_per_shard=1, num_regions=8, seed=2611)
        self.assertTrue(report.digest_matched, msg=report.notes)
        self.assertLessEqual(report.time_ratio, 2.0, msg=f"time ratio {report.time_ratio}")
        self.assertLessEqual(report.memory_ratio, 2.0, msg=f"memory ratio {report.memory_ratio}")
        self.assertTrue(report.passed_two_x, msg=report.notes)
        self.assertGreater(report.scope_reused_shards, 8_000)
        self.assertEqual(report.scope_recomputed_shards + report.scope_reused_shards, report.shards)


class TestSnapshotHttpAndCli(unittest.TestCase):
    def test_http_snapshot_workflow_and_error_status(self) -> None:
        coord = SalvageEvaluationCoordinator(":memory:")
        try:
            router = SalvageHttpRouter(coord)
            lots = [
                {
                    "lot_id": "H-1", "region_code": "华东-宁波", "shard_id": "H-S1",
                    "axle_count": 2, "box_volume_m3": 32.0, "odometer_km": 60000.0,
                    "age_months": 24, "reserve_price_cny": 120000.0,
                    "auction_ts": CUTOFF - 100, "slot_status": "ACTIVE",
                },
                {
                    "lot_id": "H-2", "region_code": "华北-沧州", "shard_id": "H-S2",
                    "axle_count": 3, "box_volume_m3": 44.0, "odometer_km": 25000.0,
                    "age_months": 12, "reserve_price_cny": 180000.0,
                    "auction_ts": CUTOFF - 90, "slot_status": "ACTIVE",
                },
                {
                    "lot_id": "H-PAD", "region_code": "华南-佛山", "shard_id": "H-S3",
                    "axle_count": 2, "box_volume_m3": 30.0, "odometer_km": None,
                    "age_months": 20, "reserve_price_cny": 0.0,
                    "auction_ts": CUTOFF - 80, "slot_status": "UNSOLD_PAD",
                },
            ]
            st, body = router.dispatch(
                "POST", "/api/snapshots/bootstrap",
                json.dumps({"valuation_cutoff_ts": CUTOFF, "lots": lots, "operation_id": "http-boot"}).encode(),
            )
            self.assertEqual(st, 200, msg=body)
            self.assertEqual(body["seq"], 1)
            self.assertEqual(body["active_count"], 2)
            boot_digest = body["digest_sha256"]

            st, body = router.dispatch(
                "POST", "/api/snapshots/withdraw",
                json.dumps({"shard_id": "H-S1", "operation_id": "http-wd"}).encode(),
            )
            self.assertEqual(st, 200, msg=body)
            self.assertEqual(body["scope"]["republished_region_codes"], ["华东-宁波"])
            self.assertEqual(body["snapshot"]["seq"], 2)

            st, verified = router.dispatch("POST", "/api/snapshots/verify", b"{}")
            self.assertEqual(st, 200)
            self.assertTrue(verified["digest_matched"])

            st, audits = router.dispatch("GET", "/api/impact/audits")
            self.assertEqual(st, 200)
            self.assertGreaterEqual(len(audits["audits"]), 2)

            st, current = router.dispatch("GET", "/api/snapshots/current")
            self.assertEqual(st, 200)
            self.assertEqual(current["seq"], 2)

            st, reproduced = router.dispatch(
                "POST", "/api/snapshots/reproduce", json.dumps({"seq": 1}).encode()
            )
            self.assertEqual(st, 200)
            self.assertTrue(reproduced["matched"])

            # Roll back to the baseline over HTTP after the target region vanished.
            st, rb = router.dispatch(
                "POST", "/api/snapshots/rollback",
                json.dumps({"target_seq": 1, "operation_id": "http-rb"}).encode(),
            )
            self.assertEqual(st, 200, msg=rb)
            self.assertEqual(rb["snapshot"]["seq"], 3)
            self.assertEqual(rb["snapshot"]["digest_sha256"], boot_digest)
            east_view = next(a for a in rb["snapshot"]["region_artifacts"] if a["region_code"] == "华东-宁波")
            self.assertEqual(east_view["publish_seq"], 2)

            st, plan = router.dispatch(
                "POST", "/api/impact/scope",
                json.dumps({"op_type": "WITHDRAW", "shard_id": "H-S2"}).encode(),
            )
            self.assertEqual(st, 200)
            self.assertIn("H-S2", plan["recompute_shard_ids"])

            # Stale optimistic sequence -> 409.
            st, conflict = router.dispatch(
                "POST", "/api/snapshots/withdraw",
                json.dumps({"shard_id": "H-S2", "expected_current_seq": 1}).encode(),
            )
            self.assertEqual(st, 409)
            self.assertEqual(conflict["error"], "snapshot_conflict")

            # Unknown snapshot -> 404.
            st, missing = router.dispatch(
                "POST", "/api/snapshots/reproduce", json.dumps({"seq": 999}).encode()
            )
            self.assertEqual(st, 404)
            self.assertEqual(missing["error"], "snapshot_not_found")

            st, routes = router.dispatch("GET", "/routes")
            paths = {item["path"] for item in routes["routes"]}
            self.assertIn("/api/snapshots/withdraw", paths)
            self.assertIn("/api/impact/audits", paths)
        finally:
            coord.close()

    def test_cli_snapshot_demo_and_bench_commands(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_demo = cli_main(["snapshot-demo"])
        self.assertEqual(rc_demo, 0)
        demo_out = json.loads(buf.getvalue())
        self.assertTrue(demo_out["all_checks_passed"])

        buf_bench = io.StringIO()
        with redirect_stdout(buf_bench):
            rc_bench = cli_main(["snapshot-bench", "--shards", "200", "--regions", "5"])
        self.assertEqual(rc_bench, 0)
        bench_out = json.loads(buf_bench.getvalue())
        self.assertTrue(bench_out["passed_two_x"])
        self.assertTrue(bench_out["digest_matched"])


if __name__ == "__main__":
    unittest.main()
