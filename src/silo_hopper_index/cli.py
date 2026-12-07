"""Command-line interface for silo hopper indexing, search, rollback, and HTTP service."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .pipeline import SiloDispatchPipeline
from .rest_server import build_http_server


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="silo-hopper-index",
        description="Bulk cement port silo hopper schedule indexer and clog-abort rollback CLI",
    )
    parser.add_argument("--db", help="SQLite WAL database path")
    parser.add_argument("--policy", help="Path to silo_policy.json")
    parser.add_argument("--seed", help="Path to hopper_seed.json")

    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run standard healthy delta intake, RRF search, and ledger export")
    p_demo.add_argument("--export-dir", default="/tmp/silo_demo", help="Output directory for ledger export")

    p_deg = sub.add_parser("degraded", help="Run dirty-data, clog-abort rollback, OOD, and config propagation demo")
    p_deg.add_argument("--export-dir", default="/tmp/silo_degraded", help="Output directory for ledger export")

    p_tdemo = sub.add_parser(
        "trial-demo",
        help="Run 试排/已发布回执、规则更新判定、作废重排与中断恢复治理演示",
    )
    p_tdemo.add_argument("--export-dir", default="/tmp/silo_trial_demo", help="Output directory for receipts JSON")

    p_trial = sub.add_parser("trial", help="Create a 试排 trial receipt from a query JSON file")
    p_trial.add_argument("--file", required=True, help="Path to JSON with query fields (or {'query': {...}})")
    p_trial.add_argument("--trial-id", default=None, help="Stable trial id (generated when omitted)")
    p_trial.add_argument("--epoch-id", type=int, default=None, help="Bound epoch generation (default: active published)")
    p_trial.add_argument("--name", default=None, help="Trial display name")

    p_trials = sub.add_parser("trials", help="List registered 试排 trial schedules")
    p_trials.add_argument("--status", default=None, help="Optional lifecycle status filter")

    p_trev = sub.add_parser("trial-review", help="Mark a trial result checked (核过) before shift handover")
    p_trev.add_argument("--trial-id", required=True)
    p_trev.add_argument("--reviewer", default="shift-dispatcher")

    p_tvoid = sub.add_parser("trial-void", help="Void a checked trial result (作废) and queue reschedule")
    p_tvoid.add_argument("--trial-id", required=True)
    p_tvoid.add_argument("--reason", default="checked_result_voided_before_handover")

    p_tres = sub.add_parser("trial-reschedule", help="Reschedule one trial or all due trials")
    p_tres.add_argument("--trial-id", default=None, help="Omit to recompute all NEEDS/VOID-PENDING trials")

    p_hand = sub.add_parser("handover", help="Run shift-handover sweep and reschedule due trials")
    p_hand.add_argument("--reviewer", default="shift-dispatcher")
    p_hand.add_argument("--no-reschedule", action="store_true", help="Only report due trials")

    p_pol = sub.add_parser("policy-update", help="Apply moisture-rule policy patch from JSON and run trial impact")
    p_pol.add_argument("--file", required=True, help="Path to policy JSON (full policy or threshold patch)")
    p_pol.add_argument("--no-recompute-trials", action="store_true", help="Only flag trials, do not recompute")

    p_rec = sub.add_parser("recover", help="Replay journals and verify published recall after outage")

    p_srv = sub.add_parser("serve", help="Start standard-library ThreadingHTTPServer JSON API")
    p_srv.add_argument("--host", default="0.0.0.0", help="Bind host")
    p_srv.add_argument("--port", type=int, default=8000, help="Bind port")
    p_srv.add_argument("--export-dir", default="/tmp/silo_ledger_exports", help="Ledger export directory")

    p_intake = sub.add_parser("intake", help="Ingest a JSON file of hopper schedule delta events")
    p_intake.add_argument("--file", required=True, help="Path to delta JSON file containing events list")
    p_intake.add_argument("--no-commit", action="store_true", help="Stage epoch without committing pointer")

    p_clog = sub.add_parser("clog", help="Apply clog/baghouse abort events from JSON file")
    p_clog.add_argument("--file", required=True, help="Path to abort_events JSON file")
    p_clog.add_argument("--no-rollback", action="store_true", help="Record tombstones without auto rollback")

    p_search = sub.add_parser("search", help="Search available hoppers for a cement grade and time window")
    p_search.add_argument("--grade", required=True, help="Cement grade or alias (e.g. '普硅42.5')")
    p_search.add_argument("--berth", default="NORTH-1", help="Preferred berth lane")
    p_search.add_argument("--min-tph", type=float, default=160.0, help="Minimum discharge flow rate (tph)")
    p_search.add_argument("--start", type=int, default=480, help="Window start minute (inclusive)")
    p_search.add_argument("--end", type=int, default=540, help="Window end minute (exclusive)")

    p_rb = sub.add_parser("rollback", help="Roll back active epoch pointer to prior healthy epoch")
    p_rb.add_argument("--expected-version", type=int, required=True, help="Current optimistic-lock version_seq")
    p_rb.add_argument("--reason", default="cli_manual_rollback", help="Rollback audit reason")

    p_eval = sub.add_parser("eval", help="Evaluate Recall@K, MRR, NDCG@K over a query workload JSON")
    p_eval.add_argument("--file", required=True, help="Path to queries JSON file")
    p_eval.add_argument("--k", type=int, default=5, help="Cutoff K")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    """CLI entrypoint returning exit status 0 on success."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    pipeline = SiloDispatchPipeline(db_path=args.db, policy_path=args.policy, seed_path=args.seed)

    if args.command == "demo":
        print(json.dumps(pipeline.run_demo(export_dir=args.export_dir), ensure_ascii=False, indent=2))
        return 0
    if args.command == "degraded":
        print(json.dumps(pipeline.run_degraded(export_dir=args.export_dir), ensure_ascii=False, indent=2))
        return 0
    if args.command == "trial-demo":
        print(
            json.dumps(
                pipeline.run_trial_governance_demo(export_dir=args.export_dir),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "trial":
        data = json.loads(Path(args.file).read_text(encoding="utf-8"))
        query = data.get("query", data) if isinstance(data, dict) else {}
        res = pipeline.create_trial_schedule(
            query,
            trial_id=args.trial_id,
            epoch_id=args.epoch_id,
            name=args.name,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "trials":
        print(json.dumps({"trials": pipeline.list_trials(status=args.status)}, ensure_ascii=False, indent=2))
        return 0
    if args.command == "trial-review":
        print(
            json.dumps(
                pipeline.review_trial_schedule(args.trial_id, reviewer=args.reviewer),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "trial-void":
        print(
            json.dumps(
                pipeline.void_trial_schedule(args.trial_id, reason=args.reason),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "trial-reschedule":
        print(
            json.dumps(
                pipeline.reschedule_trials(args.trial_id),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "handover":
        print(
            json.dumps(
                pipeline.handover_shift(
                    reviewer=args.reviewer, auto_reschedule=not args.no_reschedule
                ),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "policy-update":
        patch = json.loads(Path(args.file).read_text(encoding="utf-8"))
        print(
            json.dumps(
                pipeline.update_policy_from_patch(
                    patch, recompute_trials=not args.no_recompute_trials
                ),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "recover":
        print(json.dumps(pipeline.recover_after_outage(), ensure_ascii=False, indent=2))
        return 0
    if args.command == "serve":
        server = build_http_server(
            pipeline,
            host=args.host,
            port=args.port,
            export_dir=args.export_dir,
        )
        print(f"Serving silo_hopper_index on http://{args.host}:{args.port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
        return 0
    if args.command == "intake":
        data = json.loads(Path(args.file).read_text(encoding="utf-8"))
        events = data.get("events", data if isinstance(data, list) else [])
        res = pipeline.ingest_and_stage(events, auto_commit=not args.no_commit)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "clog":
        data = json.loads(Path(args.file).read_text(encoding="utf-8"))
        events = data.get("abort_events", data if isinstance(data, list) else [])
        res = pipeline.apply_clog_aborts(events, auto_rollback=not args.no_rollback)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "search":
        res = pipeline.search_and_score(
            {
                "query_id": "Q-CLI",
                "cement_grade_raw": args.grade,
                "preferred_berth": args.berth,
                "min_tph": args.min_tph,
                "window_start": args.start,
                "window_end": args.end,
            }
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "rollback":
        ptr, prop = pipeline.vault.rollback_epoch(args.expected_version, reason=args.reason)
        print(
            json.dumps(
                {"pointer": ptr.to_dict(), "propagation": prop.to_dict() if prop else None},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "eval":
        data = json.loads(Path(args.file).read_text(encoding="utf-8"))
        queries = data.get("queries", data if isinstance(data, list) else [])
        report = pipeline.evaluate_queries(queries, k=args.k)
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())
