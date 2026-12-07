"""Standard library ThreadingHTTPServer JSON API for silo hopper index operations."""

from __future__ import annotations

import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Tuple
from urllib.parse import urlparse, parse_qs

from .dispatch_receipt.contracts import (
    DispatchReceiptError,
    ReceiptNotFoundError,
    TrialEpochRolledBackError,
    TrialNotFoundError,
)
from .hopper_epoch_vault.contracts import StaleEpochConflictError
from .pipeline import SiloDispatchPipeline


def _first_query(params: Dict[str, list[str]], key: str) -> Optional[str]:
    values = params.get(key)
    if not values:
        return None
    value = values[0]
    return value if value != "" else None

ROUTE_MANIFEST: Tuple[Dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "List registered JSON API routes"},
    {"method": "GET", "path": "/api/epochs", "summary": "Inspect active epoch pointer and history"},
    {"method": "GET", "path": "/api/trials", "summary": "List 试排 trial schedules and lifecycle state"},
    {"method": "GET", "path": "/api/receipts", "summary": "List search receipts (filter stage/trial/query)"},
    {"method": "POST", "path": "/api/intake", "summary": "Ingest hopper schedule deltas and stage/commit"},
    {"method": "POST", "path": "/api/clogs", "summary": "Register clog/baghouse abort tombstones"},
    {"method": "POST", "path": "/api/epochs/commit", "summary": "Commit staged epoch with optimistic lock"},
    {"method": "POST", "path": "/api/epochs/rollback", "summary": "Roll back active epoch to healthy prior"},
    {"method": "POST", "path": "/api/search", "summary": "Multi-path RRF retrieval and load scoring (PUBLISHED receipt)"},
    {"method": "POST", "path": "/api/trials", "summary": "Create a 试排 trial and its generation-labeled receipt"},
    {"method": "POST", "path": "/api/trials/review", "summary": "Mark a trial result checked before shift handover"},
    {"method": "POST", "path": "/api/trials/void", "summary": "Void a checked trial result and queue reschedule"},
    {"method": "POST", "path": "/api/trials/reschedule", "summary": "Recompute one or all due trials under current rules"},
    {"method": "POST", "path": "/api/shift/handover", "summary": "Shift handover sweep over checked/voided trials"},
    {"method": "POST", "path": "/api/policy/update", "summary": "Apply moisture-rule update and system trial impact analysis"},
    {"method": "POST", "path": "/api/recover", "summary": "Recover published recall lists/order after outage"},
    {"method": "POST", "path": "/api/eval", "summary": "Run Recall@K, MRR, NDCG@K evaluation probe"},
    {"method": "POST", "path": "/api/ledger/export", "summary": "Atomically export ledger vouchers to JSON"},
)


class SiloHttpHandler(BaseHTTPRequestHandler):
    """HTTP request handler delegating JSON payloads to SiloDispatchPipeline."""

    pipeline: SiloDispatchPipeline
    export_dir: Path

    def log_message(self, format: str, *args: object) -> None:
        """Silence noisy default stderr logging during tests while keeping clean behavior."""
        return

    def _send_json(self, status: int, payload: Any) -> None:
        encoded = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def _read_json_body(self) -> Dict[str, Any]:
        raw_len = self.headers.get("Content-Length", "0")
        length = int(raw_len) if raw_len.isdigit() else 0
        if length <= 0:
            return {}
        body = self.rfile.read(length)
        if not body:
            return {}
        parsed = json.loads(body.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Request JSON body must be an object")
        return parsed

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        query_params = parse_qs(parsed.query)
        if path == "/healthz":
            ptr = self.pipeline.active_pointer()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "service": "silo_hopper_index",
                    "wal_mode": self.pipeline.wal.journal_mode(),
                    "active_epoch_id": ptr.active_epoch_id,
                    "version_seq": ptr.version_seq,
                    "config_hash": ptr.config_hash,
                },
            )
            return
        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": list(ROUTE_MANIFEST)})
            return
        if path == "/api/epochs":
            ptr = self.pipeline.active_pointer()
            epochs = [ep.to_dict() for ep in self.pipeline.vault.list_epochs()]
            self._send_json(HTTPStatus.OK, {"pointer": ptr.to_dict(), "epochs": epochs})
            return
        if path == "/api/trials":
            status = _first_query(query_params, "status")
            self._send_json(
                HTTPStatus.OK,
                {"trials": self.pipeline.list_trials(status=status), "count": len(self.pipeline.list_trials(status=status))},
            )
            return
        if path == "/api/receipts":
            receipts = self.pipeline.list_receipts(
                stage=_first_query(query_params, "stage"),
                trial_id=_first_query(query_params, "trial_id"),
                query_id=_first_query(query_params, "query_id"),
                status=_first_query(query_params, "status"),
            )
            receipt_id = _first_query(query_params, "receipt_id")
            if receipt_id:
                try:
                    receipt = self.pipeline.receipts.get_receipt(receipt_id).to_dict()
                except ReceiptNotFoundError as exc:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found", "detail": str(exc)})
                    return
                self._send_json(HTTPStatus.OK, {"receipt": receipt})
                return
            self._send_json(HTTPStatus.OK, {"receipts": receipts, "count": len(receipts)})
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "route_not_found", "path": path})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        handlers: Dict[str, Callable[[Dict[str, Any]], Tuple[int, Any]]] = {
            "/api/intake": self._handle_intake,
            "/api/clogs": self._handle_clogs,
            "/api/epochs/commit": self._handle_commit,
            "/api/epochs/rollback": self._handle_rollback,
            "/api/search": self._handle_search,
            "/api/trials": self._handle_create_trial,
            "/api/trials/review": self._handle_review_trial,
            "/api/trials/void": self._handle_void_trial,
            "/api/trials/reschedule": self._handle_reschedule_trials,
            "/api/shift/handover": self._handle_handover,
            "/api/policy/update": self._handle_policy_update,
            "/api/recover": self._handle_recover,
            "/api/eval": self._handle_eval,
            "/api/ledger/export": self._handle_export,
        }
        handler = handlers.get(path)
        if handler is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "route_not_found", "path": path})
            return
        try:
            body = self._read_json_body()
            status, payload = handler(body)
            self._send_json(status, payload)
        except StaleEpochConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": "stale_epoch_conflict",
                    "expected_version": exc.expected_version,
                    "actual_version": exc.actual_version,
                    "detail": str(exc),
                },
            )
        except TrialEpochRolledBackError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {"error": "epoch_rolled_back", "trial_id": exc.trial_id, "epoch_id": exc.epoch_id, "detail": str(exc)},
            )
        except (TrialNotFoundError, ReceiptNotFoundError) as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found", "detail": str(exc)})
        except DispatchReceiptError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "receipt_governance_error", "detail": str(exc)})
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_request", "detail": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "internal_error", "detail": str(exc)})

    def _handle_intake(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        events = body.get("events", [])
        if not isinstance(events, list):
            raise ValueError("events must be a list")
        auto_commit = bool(body.get("auto_commit", True))
        return HTTPStatus.OK, self.pipeline.ingest_and_stage(events, auto_commit=auto_commit)

    def _handle_clogs(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        events = body.get("abort_events", [])
        if not isinstance(events, list):
            raise ValueError("abort_events must be a list")
        auto_rollback = bool(body.get("auto_rollback", True))
        return HTTPStatus.OK, self.pipeline.apply_clog_aborts(events, auto_rollback=auto_rollback)

    def _handle_commit(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        epoch_id = int(body["epoch_id"])
        expected_version = int(body["expected_version"])
        ptr, prop = self.pipeline.vault.commit_epoch(epoch_id, expected_version)
        return HTTPStatus.OK, {
            "pointer": ptr.to_dict(),
            "propagation": prop.to_dict() if prop else None,
        }

    def _handle_rollback(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        expected_version = int(body["expected_version"])
        reason = str(body.get("reason", "api_manual_rollback"))
        ptr, prop = self.pipeline.vault.rollback_epoch(expected_version, reason=reason)
        return HTTPStatus.OK, {
            "pointer": ptr.to_dict(),
            "propagation": prop.to_dict() if prop else None,
        }

    def _handle_search(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        query_dict = body.get("query", body)
        truck_probe = body.get("truck_probe")
        return HTTPStatus.OK, self.pipeline.search_and_score(query_dict, truck_probe=truck_probe)

    def _handle_create_trial(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        query_dict = body.get("query", body)
        if not isinstance(query_dict, dict):
            raise ValueError("query must be an object")
        return HTTPStatus.OK, self.pipeline.create_trial_schedule(
            query_dict,
            trial_id=body.get("trial_id"),
            epoch_id=body.get("epoch_id"),
            name=body.get("name"),
        )

    def _handle_review_trial(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        trial_id = str(body["trial_id"])
        return HTTPStatus.OK, self.pipeline.review_trial_schedule(
            trial_id,
            reviewer=str(body.get("reviewer", "shift-dispatcher")),
            decision=str(body.get("decision", "checked")),
        )

    def _handle_void_trial(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        trial_id = str(body["trial_id"])
        return HTTPStatus.OK, self.pipeline.void_trial_schedule(
            trial_id, reason=str(body.get("reason", "checked_result_voided_before_handover"))
        )

    def _handle_reschedule_trials(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        trial_id = body.get("trial_id")
        return HTTPStatus.OK, self.pipeline.reschedule_trials(trial_id=str(trial_id) if trial_id else None)

    def _handle_handover(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        return HTTPStatus.OK, self.pipeline.handover_shift(
            reviewer=str(body.get("reviewer", "shift-dispatcher")),
            auto_reschedule=bool(body.get("auto_reschedule", True)),
        )

    def _handle_policy_update(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        if "policy" in body and isinstance(body["policy"], dict):
            patch: Dict[str, Any] = {"policy": body["policy"]}
        else:
            patch = body
        return HTTPStatus.OK, self.pipeline.update_policy_from_patch(patch)

    def _handle_recover(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        return HTTPStatus.OK, self.pipeline.recover_after_outage(
            verify_ranking=bool(body.get("verify_ranking", True))
        )

    def _handle_eval(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        queries = body.get("queries", [])
        k = int(body.get("k", 5))
        report = self.pipeline.evaluate_queries(queries, k=k)
        return HTTPStatus.OK, report.to_dict()

    def _handle_export(self, body: Dict[str, Any]) -> Tuple[int, Any]:
        filename = Path(str(body.get("filename", "ledger_vouchers.json"))).name
        target = self.export_dir / filename
        receipt = self.pipeline.export_ledger(target)
        return HTTPStatus.OK, receipt.to_dict()


def build_http_server(
    pipeline: SiloDispatchPipeline,
    host: str = "0.0.0.0",
    port: int = 8000,
    export_dir: Optional[str | Path] = None,
) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer bound to pipeline."""
    resolved_export = Path(
        export_dir or os.environ.get("SILO_LEDGER_EXPORT_DIR", "/tmp/silo_ledger_exports")
    )

    class _BoundHandler(SiloHttpHandler):
        pass

    _BoundHandler.pipeline = pipeline
    _BoundHandler.export_dir = resolved_export
    return ThreadingHTTPServer((host, port), _BoundHandler)
