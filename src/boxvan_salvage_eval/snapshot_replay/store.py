"""SQLite append-only store for snapshot versions, event log, and scope audits.

The store owns three durability concerns:

* ``snapshot_events`` — append-only mutation event log used to reproduce any
  historical cumulative snapshot by deterministic replay;
* ``snapshot_versions`` — immutable snapshot metadata plus JSON payloads
  (ranked rows and per-region artifacts) for direct history retrieval;
* ``scope_audits`` — the system-judged impact scope with a tamper-evident hash;
* ``region_publish`` / ``region_publish_current`` — per-片区 published version
  chain, so only regions whose local artifact actually changed get a new version.

All multi-table writes happen in a single ``BEGIN IMMEDIATE`` transaction.
"""

import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Sequence

from boxvan_salvage_eval.auction_wal_db.contracts import DepreciationRule

from .contracts import ScopeDecision, SnapshotVersionMeta


class SnapshotStore:
    """Transactional SQLite persistence for the cumulative snapshot engine."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._configure()
        self._init_schema()

    def _configure(self) -> None:
        cur = self._conn.cursor()
        if self._db_path != ":memory:":
            cur.execute("PRAGMA journal_mode=WAL;")
        cur.execute("PRAGMA synchronous=NORMAL;")
        cur.execute("PRAGMA foreign_keys=ON;")
        cur.execute("PRAGMA busy_timeout=5000;")

    def _init_schema(self) -> None:
        cur = self._conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS snap_rules (
                version_id TEXT PRIMARY KEY,
                rule_json TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS snapshot_events (
                seq INTEGER PRIMARY KEY,
                operation_id TEXT NOT NULL UNIQUE,
                op_type TEXT NOT NULL,
                target_shard_ids TEXT NOT NULL,
                target_region_codes TEXT NOT NULL,
                rule_version TEXT NOT NULL,
                lock_rev INTEGER NOT NULL,
                cohort_scope TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS snapshot_versions (
                seq INTEGER PRIMARY KEY,
                version_id TEXT NOT NULL UNIQUE,
                parent_seq INTEGER,
                operation_id TEXT NOT NULL,
                op_type TEXT NOT NULL,
                rule_version TEXT NOT NULL,
                lock_rev INTEGER NOT NULL,
                cohort_scope TEXT NOT NULL,
                created_at REAL NOT NULL,
                active_count INTEGER NOT NULL,
                masked_count INTEGER NOT NULL,
                total_salvage_fp INTEGER NOT NULL,
                digest_sha256 TEXT NOT NULL,
                content_fp TEXT NOT NULL,
                current_flag INTEGER NOT NULL DEFAULT 0,
                region_views_json TEXT NOT NULL,
                ranked_json TEXT NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS scope_audits (
                operation_id TEXT PRIMARY KEY,
                snapshot_seq INTEGER NOT NULL,
                op_type TEXT NOT NULL,
                scope_hash TEXT NOT NULL,
                decision_json TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS region_publish (
                region_code TEXT NOT NULL,
                publish_seq INTEGER NOT NULL,
                snapshot_seq INTEGER NOT NULL,
                version_id TEXT NOT NULL,
                local_digest TEXT NOT NULL,
                local_artifact_fp TEXT NOT NULL,
                cross_slice_fp TEXT NOT NULL,
                lot_count INTEGER NOT NULL,
                active_count INTEGER NOT NULL,
                total_salvage_fp INTEGER NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (region_code, publish_seq)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS region_publish_current (
                region_code TEXT PRIMARY KEY,
                publish_seq INTEGER NOT NULL,
                snapshot_seq INTEGER NOT NULL,
                version_id TEXT NOT NULL,
                local_digest TEXT NOT NULL,
                local_artifact_fp TEXT NOT NULL,
                cross_slice_fp TEXT NOT NULL,
                lot_count INTEGER NOT NULL,
                active_count INTEGER NOT NULL,
                total_salvage_fp INTEGER NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )

    def close(self) -> None:
        self._conn.close()

    # -- rules -------------------------------------------------------------

    def register_rule(self, rule: DepreciationRule) -> None:
        rule.validate()
        now = time.time()
        self._conn.execute(
            """
            INSERT INTO snap_rules (version_id, rule_json, created_at)
            VALUES (?, ?, ?)
            ON CONFLICT(version_id) DO UPDATE SET rule_json = excluded.rule_json
            """,
            (rule.version_id, json.dumps(rule.__dict__, sort_keys=True), now),
        )

    def get_rule(self, version_id: str) -> Optional[DepreciationRule]:
        row = self._conn.execute(
            "SELECT rule_json FROM snap_rules WHERE version_id = ?", (version_id,)
        ).fetchone()
        if row is None:
            return None
        data = json.loads(row["rule_json"])
        return DepreciationRule(**data)

    # -- atomic apply ------------------------------------------------------

    def persist_apply(
        self,
        *,
        seq: int,
        version_id: str,
        parent_seq: Optional[int],
        event: Mapping[str, Any],
        version_row: Mapping[str, Any],
        decision: ScopeDecision,
        region_views: Sequence[Mapping[str, Any]],
        bumped_regions: Sequence[str],
    ) -> None:
        """Atomically append event+version+audit and update region publish chains."""
        cur = self._conn.cursor()
        cur.execute("BEGIN IMMEDIATE;")
        try:
            now = float(version_row["created_at"])
            cur.execute(
                """
                INSERT INTO snapshot_events (
                    seq, operation_id, op_type, target_shard_ids, target_region_codes,
                    rule_version, lock_rev, cohort_scope, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    seq,
                    str(event["operation_id"]),
                    str(event["op_type"]),
                    json.dumps(list(event.get("target_shard_ids", ()))),
                    json.dumps(list(event.get("target_region_codes", ()))),
                    str(event["rule_version"]),
                    int(event["lock_rev"]),
                    str(event["cohort_scope"]),
                    json.dumps(event.get("payload", {}), ensure_ascii=False, sort_keys=True),
                    now,
                ),
            )
            cur.execute("UPDATE snapshot_versions SET current_flag = 0 WHERE current_flag = 1")
            cur.execute(
                """
                INSERT INTO snapshot_versions (
                    seq, version_id, parent_seq, operation_id, op_type, rule_version,
                    lock_rev, cohort_scope, created_at, active_count, masked_count,
                    total_salvage_fp, digest_sha256, content_fp, current_flag,
                    region_views_json, ranked_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (
                    seq,
                    version_id,
                    parent_seq,
                    str(version_row["operation_id"]),
                    str(version_row["op_type"]),
                    str(version_row["rule_version"]),
                    int(version_row["lock_rev"]),
                    str(version_row["cohort_scope"]),
                    now,
                    int(version_row["active_count"]),
                    int(version_row["masked_count"]),
                    int(version_row["total_salvage_fp"]),
                    str(version_row["digest_sha256"]),
                    str(version_row["content_fp"]),
                    json.dumps(list(region_views), ensure_ascii=False, sort_keys=True),
                    json.dumps(version_row["ranked_rows"], ensure_ascii=False, sort_keys=True),
                ),
            )
            cur.execute(
                """
                INSERT INTO scope_audits (
                    operation_id, snapshot_seq, op_type, scope_hash, decision_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    decision.operation_id,
                    seq,
                    decision.op_type,
                    decision.scope_hash,
                    json.dumps(self._decision_to_json(decision), ensure_ascii=False, sort_keys=True),
                    float(decision.created_at),
                ),
            )
            bumped = set(bumped_regions)
            # Current publish heads must mirror the snapshot's live region set; regions
            # whose last shard disappeared (and may reappear on a later rollback) are
            # removed from the current head table while their history rows stay append-only.
            live_regions = [str(art["region_code"]) for art in region_views]
            if live_regions:
                placeholders = ",".join("?" for _ in live_regions)
                cur.execute(
                    f"DELETE FROM region_publish_current WHERE region_code NOT IN ({placeholders})",
                    live_regions,
                )
            else:
                cur.execute("DELETE FROM region_publish_current")
            for art in region_views:
                region = str(art["region_code"])
                cur.execute(
                    """
                    INSERT INTO region_publish_current (
                        region_code, publish_seq, snapshot_seq, version_id, local_digest,
                        local_artifact_fp, cross_slice_fp, lot_count, active_count,
                        total_salvage_fp, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(region_code) DO UPDATE SET
                        publish_seq = excluded.publish_seq,
                        snapshot_seq = excluded.snapshot_seq,
                        version_id = excluded.version_id,
                        local_digest = excluded.local_digest,
                        local_artifact_fp = excluded.local_artifact_fp,
                        cross_slice_fp = excluded.cross_slice_fp,
                        lot_count = excluded.lot_count,
                        active_count = excluded.active_count,
                        total_salvage_fp = excluded.total_salvage_fp,
                        updated_at = excluded.updated_at
                    """,
                    (
                        region,
                        int(art["publish_seq"]),
                        int(art["snapshot_seq"]),
                        str(art["version_id"]),
                        str(art["local_digest"]),
                        str(art["local_artifact_fp"]),
                        str(art["cross_slice_fp"]),
                        int(art["lot_count"]),
                        int(art["active_count"]),
                        int(art["total_salvage_fp"]),
                        now,
                    ),
                )
                if region in bumped:
                    cur.execute(
                        """
                        INSERT INTO region_publish (
                            region_code, publish_seq, snapshot_seq, version_id, local_digest,
                            local_artifact_fp, cross_slice_fp, lot_count, active_count,
                            total_salvage_fp, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            region,
                            int(art["publish_seq"]),
                            int(art["snapshot_seq"]),
                            str(art["version_id"]),
                            str(art["local_digest"]),
                            str(art["local_artifact_fp"]),
                            str(art["cross_slice_fp"]),
                            int(art["lot_count"]),
                            int(art["active_count"]),
                            int(art["total_salvage_fp"]),
                            now,
                        ),
                    )
            cur.execute("COMMIT;")
        except Exception:
            cur.execute("ROLLBACK;")
            raise

    # -- reads --------------------------------------------------------------

    def max_seq(self) -> int:
        row = self._conn.execute("SELECT COALESCE(MAX(seq), 0) AS m FROM snapshot_versions").fetchone()
        return int(row["m"]) if row else 0

    def find_event_by_operation(self, operation_id: str) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM snapshot_events WHERE operation_id = ?", (operation_id,)
        ).fetchone()

    def get_version_row(self, seq: Optional[int] = None, version_id: Optional[str] = None) -> Optional[sqlite3.Row]:
        if seq is not None:
            return self._conn.execute(
                "SELECT * FROM snapshot_versions WHERE seq = ?", (int(seq),)
            ).fetchone()
        if version_id is not None:
            return self._conn.execute(
                "SELECT * FROM snapshot_versions WHERE version_id = ?", (str(version_id),)
            ).fetchone()
        return None

    def get_current_version_row(self) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM snapshot_versions WHERE current_flag = 1 ORDER BY seq DESC LIMIT 1"
        ).fetchone()

    def list_version_meta(self) -> Sequence[SnapshotVersionMeta]:
        rows = self._conn.execute(
            "SELECT * FROM snapshot_versions ORDER BY seq ASC"
        ).fetchall()
        return tuple(
            SnapshotVersionMeta(
                seq=int(r["seq"]),
                version_id=str(r["version_id"]),
                parent_seq=int(r["parent_seq"]) if r["parent_seq"] is not None else None,
                operation_id=str(r["operation_id"]),
                op_type=str(r["op_type"]),
                rule_version=str(r["rule_version"]),
                lock_rev=int(r["lock_rev"]),
                cohort_scope=str(r["cohort_scope"]),
                created_at=float(r["created_at"]),
                active_count=int(r["active_count"]),
                masked_count=int(r["masked_count"]),
                total_salvage_fp=int(r["total_salvage_fp"]),
                digest_sha256=str(r["digest_sha256"]),
                content_fp=str(r["content_fp"]),
                current=bool(r["current_flag"]),
            )
            for r in rows
        )

    def list_events(self) -> Sequence[sqlite3.Row]:
        return self._conn.execute("SELECT * FROM snapshot_events ORDER BY seq ASC").fetchall()

    def get_audit(self, operation_id: str) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM scope_audits WHERE operation_id = ?", (operation_id,)
        ).fetchone()

    def list_audits(self, limit: int = 100) -> Sequence[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM scope_audits ORDER BY snapshot_seq DESC LIMIT ?",
            (int(limit),),
        ).fetchall()

    def list_region_publish_current(self) -> Sequence[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM region_publish_current ORDER BY region_code ASC"
        ).fetchall()

    def max_region_publish_seq(self, region_code: str) -> int:
        """Highest per-region publish sequence ever committed (monotonic across rollbacks)."""
        row = self._conn.execute(
            "SELECT COALESCE(MAX(publish_seq), 0) AS m FROM region_publish WHERE region_code = ?",
            (str(region_code),),
        ).fetchone()
        return int(row["m"]) if row else 0

    def list_region_publish_history(self, region_code: Optional[str] = None) -> Sequence[sqlite3.Row]:
        if region_code is None:
            return self._conn.execute(
                "SELECT * FROM region_publish ORDER BY region_code ASC, publish_seq ASC"
            ).fetchall()
        return self._conn.execute(
            "SELECT * FROM region_publish WHERE region_code = ? ORDER BY publish_seq ASC",
            (region_code,),
        ).fetchall()

    @staticmethod
    def _decision_to_json(decision: ScopeDecision) -> Dict[str, Any]:
        from dataclasses import asdict

        return asdict(decision)
