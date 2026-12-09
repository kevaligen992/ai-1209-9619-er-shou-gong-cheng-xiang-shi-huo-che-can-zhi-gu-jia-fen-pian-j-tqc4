"""Standard-library ThreadingHTTPServer exposing diagnostic and valuation JSON endpoints."""

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional, Tuple
from urllib.parse import parse_qs, urlparse

from boxvan_salvage_eval.auction_wal_db.contracts import (
    OptimisticLockError,
    RuleNotFoundError,
)
from boxvan_salvage_eval.coordinator import SalvageEvaluationCoordinator
from boxvan_salvage_eval.snapshot_replay.contracts import (
    SnapshotConflictError,
    SnapshotNotFoundError,
    SnapshotScopeError,
    to_jsonable,
)


ROUTE_CATALOG = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and WAL state check"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP JSON endpoints"},
    {"method": "GET", "path": "/api/rules", "summary": "List depreciation rule versions and lock_rev"},
    {"method": "POST", "path": "/api/lots/evaluate", "summary": "Evaluate regional box-van lot batch"},
    {"method": "POST", "path": "/api/rules/rollback", "summary": "Rollback active rule version with lock check"},
    {"method": "POST", "path": "/api/parity/verify", "summary": "Verify order/batch parity on input lots"},
    {"method": "GET", "path": "/api/snapshots", "summary": "List cumulative snapshot versions"},
    {"method": "GET", "path": "/api/snapshots/current", "summary": "Deliver the current cumulative snapshot"},
    {"method": "GET", "path": "/api/snapshots/version", "summary": "Load one historical snapshot (?seq= or ?version_id=)"},
    {"method": "POST", "path": "/api/snapshots/bootstrap", "summary": "Bootstrap the snapshot catalog from lots"},
    {"method": "POST", "path": "/api/snapshots/withdraw", "summary": "Withdraw one shard/order and deliver scoped cumulative snapshot"},
    {"method": "POST", "path": "/api/snapshots/backfill", "summary": "Backfill one region shard and deliver scoped cumulative snapshot"},
    {"method": "POST", "path": "/api/snapshots/rollback", "summary": "Roll back to a historical snapshot version"},
    {"method": "POST", "path": "/api/snapshots/reproduce", "summary": "Reproduce a historical snapshot from the event log"},
    {"method": "POST", "path": "/api/snapshots/verify", "summary": "Verify current snapshot against a full recompute"},
    {"method": "GET", "path": "/api/impact/audits", "summary": "List persisted impact-scope audit decisions"},
    {"method": "GET", "path": "/api/impact/regions", "summary": "Per-region publish version heads/history"},
    {"method": "POST", "path": "/api/impact/scope", "summary": "Dry-run the system-judged impact scope for one shard operation"},
)


class SalvageHttpRouter:
    """Pure-Python request dispatcher testable directly or via ThreadingHTTPServer."""

    def __init__(self, coordinator: SalvageEvaluationCoordinator) -> None:
        self._coord = coordinator

    def dispatch(self, method: str, raw_path: str, body_bytes: bytes = b"") -> Tuple[int, Dict[str, Any]]:
        """Route an HTTP request and return (status_code, json_payload)."""
        parsed = urlparse(raw_path)
        path = parsed.path
        verb = method.upper()
        query = parse_qs(parsed.query)

        if verb == "GET" and path == "/healthz":
            return HTTPStatus.OK, self._coord.health_status()

        if verb == "GET" and path == "/routes":
            return HTTPStatus.OK, {"routes": list(ROUTE_CATALOG)}

        if verb == "GET" and path == "/api/rules":
            return HTTPStatus.OK, self._coord.list_rules()

        snapshot_response = self._dispatch_snapshot(verb, path, query, body_bytes)
        if snapshot_response is not None:
            return snapshot_response

        if verb == "POST" and path in {"/api/lots/evaluate", "/api/rules/rollback", "/api/parity/verify"}:
            try:
                payload = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}
                if not isinstance(payload, dict):
                    return HTTPStatus.BAD_REQUEST, {"error": "json_object_required"}
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "invalid_json", "detail": str(exc)}

            try:
                if path == "/api/lots/evaluate":
                    return HTTPStatus.OK, self._coord.evaluate_payload_dicts(payload)
                if path == "/api/rules/rollback":
                    target = str(payload.get("target_version", ""))
                    if "expected_lock_rev" not in payload:
                        return HTTPStatus.BAD_REQUEST, {"error": "expected_lock_rev_required"}
                    expected_rev = int(payload["expected_lock_rev"])
                    return HTTPStatus.OK, self._coord.rollback_rule(target, expected_rev)
                return HTTPStatus.OK, self._coord.verify_parity_payload(payload)
            except OptimisticLockError as exc:
                return HTTPStatus.CONFLICT, {"error": "optimistic_lock_conflict", "detail": str(exc)}
            except RuleNotFoundError as exc:
                return HTTPStatus.NOT_FOUND, {"error": "rule_not_found", "detail": str(exc)}
            except (KeyError, TypeError, ValueError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)}

        return HTTPStatus.NOT_FOUND, {"error": "not_found", "method": verb, "path": path}

    # -- snapshot / impact endpoints --------------------------------------

    def _dispatch_snapshot(
        self,
        verb: str,
        path: str,
        query: Dict[str, list[str]],
        body_bytes: bytes,
    ) -> Optional[Tuple[int, Dict[str, Any]]]:
        """Handle /api/snapshots* and /api/impact* routes; return None when unmatched."""
        if not (path.startswith("/api/snapshots") or path.startswith("/api/impact")):
            return None

        engine = self._coord.get_snapshot_engine()

        try:
            if verb == "GET" and path == "/api/snapshots":
                metas = engine.list_snapshots()
                return HTTPStatus.OK, {
                    "current_seq": metas[-1].seq if metas else 0,
                    "snapshots": to_jsonable(metas),
                }

            if verb == "GET" and path == "/api/snapshots/current":
                return HTTPStatus.OK, to_jsonable(engine.current_snapshot())

            if verb == "GET" and path == "/api/snapshots/version":
                seq_raw = query.get("seq", [None])[0]
                version_id = query.get("version_id", [None])[0]
                snap = engine.get_snapshot(
                    seq=int(seq_raw) if seq_raw is not None else None,
                    version_id=str(version_id) if version_id is not None else None,
                )
                return HTTPStatus.OK, to_jsonable(snap)

            if verb == "GET" and path == "/api/impact/audits":
                return HTTPStatus.OK, {"audits": engine.list_scope_decisions(limit=500)}

            if verb == "GET" and path == "/api/impact/regions":
                payload: Dict[str, Any] = {"current": list(engine.region_publish_state())}
                if query.get("history", ["0"])[0] in ("1", "true", "yes"):
                    payload["history"] = list(engine.region_publish_history())
                return HTTPStatus.OK, payload

            if verb != "POST":
                return HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method_not_allowed", "method": verb, "path": path}

            try:
                payload = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}
                if not isinstance(payload, dict):
                    return HTTPStatus.BAD_REQUEST, {"error": "json_object_required"}
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "invalid_json", "detail": str(exc)}

            if path == "/api/snapshots/bootstrap":
                snap = engine.bootstrap(
                    lots=payload.get("lots", []),
                    valuation_cutoff_ts=int(payload.get("valuation_cutoff_ts", 2_000_000_000)),
                    operation_id=payload.get("operation_id"),
                )
                return HTTPStatus.OK, to_jsonable(snap)

            if path == "/api/snapshots/withdraw":
                result = engine.apply_withdraw(
                    shard_id=str(payload["shard_id"]),
                    lot_ids=payload.get("lot_ids"),
                    expected_current_seq=_optional_int(payload.get("expected_current_seq")),
                    operation_id=payload.get("operation_id"),
                )
                return HTTPStatus.OK, to_jsonable(result)

            if path == "/api/snapshots/backfill":
                result = engine.apply_backfill(
                    shard_id=payload.get("shard_id"),
                    lots=payload.get("lots", []),
                    valuation_cutoff_ts=_optional_int(payload.get("valuation_cutoff_ts")),
                    mode=str(payload.get("mode", "REPLACE")),
                    expected_current_seq=_optional_int(payload.get("expected_current_seq")),
                    operation_id=payload.get("operation_id"),
                )
                return HTTPStatus.OK, to_jsonable(result)

            if path == "/api/snapshots/rollback":
                result = engine.rollback_snapshot(
                    target_seq=_optional_int(payload.get("target_seq")),
                    target_version_id=payload.get("target_version_id"),
                    expected_current_seq=_optional_int(payload.get("expected_current_seq")),
                    operation_id=payload.get("operation_id"),
                )
                return HTTPStatus.OK, to_jsonable(result)

            if path == "/api/snapshots/reproduce":
                report = engine.reproduce_snapshot(
                    seq=_optional_int(payload.get("seq")),
                    version_id=payload.get("version_id"),
                )
                return HTTPStatus.OK, to_jsonable(report)

            if path == "/api/snapshots/verify":
                report = engine.verify_current_against_full()
                return HTTPStatus.OK, to_jsonable(report)

            if path == "/api/impact/scope":
                planned = engine.dry_run_scope(
                    op_type=str(payload.get("op_type", "WITHDRAW")),
                    shard_id=str(payload["shard_id"]),
                )
                return HTTPStatus.OK, planned

            return HTTPStatus.NOT_FOUND, {"error": "not_found", "method": verb, "path": path}

        except SnapshotConflictError as exc:
            return HTTPStatus.CONFLICT, {"error": "snapshot_conflict", "detail": str(exc)}
        except SnapshotNotFoundError as exc:
            return HTTPStatus.NOT_FOUND, {"error": "snapshot_not_found", "detail": str(exc)}
        except SnapshotScopeError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "snapshot_scope_error", "detail": str(exc)}
        except (KeyError, TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)}
        except Exception as exc:  # noqa: BLE001 - keep the stdlib server responding with JSON
            return HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "snapshot_internal_error", "detail": str(exc)}


def _optional_int(value: Any) -> Optional[int]:
    if value is None:
        return None
    return int(value)


def make_handler_class(router: SalvageHttpRouter) -> type[BaseHTTPRequestHandler]:
    """Build a BaseHTTPRequestHandler bound to a SalvageHttpRouter instance."""

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            status, data = router.dispatch("GET", self.path)
            self._send_json(status, data)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length) if length > 0 else b""
            status, data = router.dispatch("POST", self.path, body)
            self._send_json(status, data)

        def _send_json(self, status: int, data: Dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    return _Handler


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: str = ":memory:",
    coordinator: Optional[SalvageEvaluationCoordinator] = None,
) -> Tuple[ThreadingHTTPServer, SalvageEvaluationCoordinator, SalvageHttpRouter]:
    """Create a configured ThreadingHTTPServer bound to host:port."""
    coord = coordinator or SalvageEvaluationCoordinator(db_path=db_path)
    router = SalvageHttpRouter(coord)
    handler_cls = make_handler_class(router)
    server = ThreadingHTTPServer((host, port), handler_cls)
    return server, coord, router
