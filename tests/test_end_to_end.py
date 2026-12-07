"""End-to-end integration tests covering pipeline, CLI, and ThreadingHTTPServer API."""

import contextlib
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from silo_hopper_index.cli import main as cli_main
from silo_hopper_index.pipeline import SiloDispatchPipeline
from silo_hopper_index.rest_server import build_http_server


class TestEndToEndSiloHopperIndex(unittest.TestCase):
    """Verify full pipeline orchestration, CLI modes, and live HTTP API endpoints."""

    def test_pipeline_demo_succeeds_with_wal_and_atomic_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            pipeline = SiloDispatchPipeline(db_path=tmp_dir / "e2e.sqlite3")
            result = pipeline.run_demo(export_dir=tmp_dir / "exports")
            self.assertEqual(result["wal_journal_mode"], "wal")
            self.assertEqual(result["active_pointer"]["active_epoch_id"], 2)
            self.assertEqual(result["intake_summary"]["duplicate_count"], 1)
            self.assertGreater(result["search_and_score"]["search"]["hit_count"], 0)
            self.assertTrue(Path(result["ledger_export"]["export_path"]).is_file())

    def test_pipeline_degraded_triggers_rollback_ood_and_config_propagation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            pipeline = SiloDispatchPipeline(db_path=tmp_dir / "deg.sqlite3")
            result = pipeline.run_degraded(export_dir=tmp_dir / "exports")
            self.assertTrue(result["rolled_back"])
            self.assertEqual(result["epoch_before_abort"], 2)
            self.assertEqual(result["epoch_after_rollback"], 1)
            self.assertTrue(result["stale_optimistic_lock_rejected"])
            self.assertTrue(result["ood_truck_rejected"])
            self.assertEqual(result["adjacent_half_open_minutes"], 120)
            self.assertEqual(
                set(result["config_propagation"]["affected_modules"]),
                {"moisture_slot_idx", "spout_berth_search", "silo_index_ledger"},
            )

    def test_cli_demo_and_degraded_commands(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            buf_demo = io.StringIO()
            with contextlib.redirect_stdout(buf_demo):
                rc_demo = cli_main(
                    [
                        "--db",
                        str(tmp_dir / "cli_demo.sqlite3"),
                        "demo",
                        "--export-dir",
                        str(tmp_dir / "demo_out"),
                    ]
                )
            buf_deg = io.StringIO()
            with contextlib.redirect_stdout(buf_deg):
                rc_deg = cli_main(
                    [
                        "--db",
                        str(tmp_dir / "cli_deg.sqlite3"),
                        "degraded",
                        "--export-dir",
                        str(tmp_dir / "deg_out"),
                    ]
                )
            self.assertEqual(rc_demo, 0)
            self.assertEqual(rc_deg, 0)
            self.assertEqual(json.loads(buf_demo.getvalue())["mode"], "demo")
            self.assertEqual(json.loads(buf_deg.getvalue())["mode"], "degraded")
            self.assertTrue((tmp_dir / "demo_out/demo_ledger_vouchers.json").is_file())
            self.assertTrue((tmp_dir / "deg_out/degraded_ledger_vouchers.json").is_file())

    def test_http_server_health_routes_and_intake_search_rollback_flow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            pipeline = SiloDispatchPipeline(db_path=tmp_dir / "http.sqlite3")
            server = build_http_server(pipeline, host="127.0.0.1", port=0, export_dir=tmp_dir / "exports")
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["wal_mode"], "wal")

                with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes["routes"]), 8)

                req_intake = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/intake",
                    data=json.dumps(
                        {
                            "events": [
                                {
                                    "event_id": "EV-HTTP-1",
                                    "seq_no": 10,
                                    "op": "UPSERT",
                                    "hopper_id": "S01-H09",
                                    "silo_id": "SILO-01",
                                    "spout_code": "SP-N9",
                                    "berth_lane": "NORTH-1",
                                    "cement_grade_raw": "普硅42.5",
                                    "moisture_pct": 0.25,
                                    "dew_margin_c": 6.8,
                                    "discharge_tph": 225.0,
                                    "window_start": 720,
                                    "window_end": 780,
                                }
                            ]
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req_intake, timeout=3) as resp:
                    intake_res = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(intake_res["pointer"]["active_epoch_id"], 2)

                req_search = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/search",
                    data=json.dumps(
                        {
                            "query": {
                                "query_id": "Q-HTTP",
                                "cement_grade_raw": "P.O 42.5",
                                "preferred_berth": "NORTH-1",
                                "min_tph": 180.0,
                                "window_start": 480,
                                "window_end": 540,
                            }
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req_search, timeout=3) as resp:
                    search_res = json.loads(resp.read().decode("utf-8"))
                self.assertGreater(search_res["search"]["hit_count"], 0)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_http_stale_commit_returns_409_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            pipeline = SiloDispatchPipeline(db_path=tmp_dir / "conflict.sqlite3")
            pipeline.vault.stage_epoch(1, pipeline.config_hash, "v1", "d1", 1)
            server = build_http_server(pipeline, host="127.0.0.1", port=0, export_dir=tmp_dir / "exports")
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/epochs/commit",
                    data=json.dumps({"epoch_id": 2, "expected_version": 99}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=3)
                self.assertEqual(ctx.exception.code, 409)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_http_ledger_export_endpoint_writes_atomic_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            pipeline = SiloDispatchPipeline(db_path=tmp_dir / "export.sqlite3")
            pipeline.ledger.record_voucher("EPOCH_PUBLISH", 1, 0, pipeline.config_hash, 1)
            server = build_http_server(pipeline, host="127.0.0.1", port=0, export_dir=tmp_dir / "exports")
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/ledger/export",
                    data=json.dumps({"filename": "api_vouchers.json"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=3) as resp:
                    receipt = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(receipt["voucher_count"], 1)
                self.assertTrue((tmp_dir / "exports/api_vouchers.json").is_file())
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
