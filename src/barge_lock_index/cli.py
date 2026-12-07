"""Standard-library CLI for inland waterway barge lock index operations."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any, Sequence

from barge_lock_index import BargeLockPipeline, default_project_root
from barge_lock_index.core import LockIndexError, StaleGenerationConflictError
from barge_lock_index.transit_score_cal.welford_scorer import WelfordNormalizer


def _load_json_file(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def run_demo(db_path: str | None = None) -> dict[str, Any]:
    """Execute standard normal workflow using sample_data/chamber_delta_normal.json."""
    root = default_project_root()
    normal_data = _load_json_file(root / "sample_data" / "chamber_delta_normal.json")
    hydro_profiles = _load_json_file(root / "sample_data" / "waterway_hydro_profiles.json")

    with tempfile.TemporaryDirectory() as tmpdir:
        resolved_db = db_path or str(Path(tmpdir) / "demo.sqlite3")
        pipeline = BargeLockPipeline(db_path=resolved_db)
        ingest_out = pipeline.ingest_deltas(
            deltas=normal_data["deltas"],
            alias_pairs=normal_data.get("alias_pairs", []),
        )
        state = pipeline.gen_service.current_state()
        switch_out = pipeline.switch_generation(
            {
                "gen_id": normal_data["gen_id"],
                "expected_gen_version": int(state["active_gen_version"]),
                "stage_edges": hydro_profiles["stage_dag_valid"],
            }
        )
        search_out = pipeline.search_berths(normal_data["default_query"])
        book_out = pipeline.get_audit_book(export_path=Path(tmpdir) / "demo_book.json")
        return {
            "mode": "demo",
            "ingest": ingest_out,
            "generation_switch": switch_out,
            "search": search_out,
            "audit_book": book_out,
        }


def run_degraded(db_path: str | None = None) -> dict[str, Any]:
    """Execute degraded & adversarial scenario workflow using chamber_delta_degraded.json."""
    root = default_project_root()
    normal_data = _load_json_file(root / "sample_data" / "chamber_delta_normal.json")
    degraded_data = _load_json_file(root / "sample_data" / "chamber_delta_degraded.json")
    hydro_profiles = _load_json_file(root / "sample_data" / "waterway_hydro_profiles.json")

    with tempfile.TemporaryDirectory() as tmpdir:
        resolved_db = db_path or str(Path(tmpdir) / "degraded.sqlite3")
        pipeline = BargeLockPipeline(db_path=resolved_db)
        pipeline.ingest_deltas(normal_data["deltas"], normal_data.get("alias_pairs", []))
        s0 = pipeline.gen_service.current_state()
        pipeline.switch_generation(
            {
                "gen_id": normal_data["gen_id"],
                "expected_gen_version": int(s0["active_gen_version"]),
                "stage_edges": hydro_profiles["stage_dag_valid"],
            }
        )

        # Shuffled aliases + duplicate seq + mixed TZ + zero hydro vector
        ingest_deg = pipeline.ingest_deltas(
            deltas=degraded_data["deltas"],
            alias_pairs=degraded_data.get("shuffled_alias_pairs", []),
        )
        s1 = pipeline.gen_service.current_state()
        pipeline.switch_generation(
            {
                "gen_id": degraded_data["gen_id"],
                "expected_gen_version": int(s1["active_gen_version"]),
                "policy_overrides": {"water_level_step_m": "0.25"},
            }
        )

        # Low-water closure revocation
        revocations = [
            pipeline.revoke_lowwater(
                closure,
                extra_aliases=degraded_data.get("shuffled_alias_pairs", []),
            )
            for closure in degraded_data["lowwater_closures"]
        ]

        # Stale optimistic lock check
        stale_error = None
        try:
            pipeline.switch_generation({"gen_id": "gen-stale", "expected_gen_version": 1})
        except StaleGenerationConflictError as exc:
            stale_error = exc.to_dict()

        # Rollback back to normal generation without resurrecting revoked slots
        s2 = pipeline.gen_service.current_state()
        rollback_out = pipeline.rollback_generation(
            {
                "target_gen_id": normal_data["gen_id"],
                "expected_gen_version": int(s2["active_gen_version"]),
                "reason": "drought_emergency_rollback",
            }
        )

        # Empty pool query check
        empty_search = pipeline.search_berths(degraded_data["extreme_empty_query"])

        # Welford constant + large-offset numeric stability check
        const_norm = WelfordNormalizer(num_features=4)
        const_stats = const_norm.fit_stream(degraded_data["welford_extreme_batch"]["constant_features"])
        large_norm = WelfordNormalizer(num_features=4)
        large_stats = large_norm.fit_stream(degraded_data["welford_extreme_batch"]["large_offset_features"])

        return {
            "mode": "degraded",
            "ingest_degraded": ingest_deg,
            "revocations": revocations,
            "stale_lock_guard": stale_error,
            "rollback": rollback_out,
            "empty_search": empty_search,
            "welford_constant_variances": list(const_stats.variances),
            "welford_large_offset_variances": list(large_stats.variances),
        }


def run_stop_measure_demo(db_path: str | None = None) -> dict[str, Any]:
    """Run the stopped-measurement CI / borrow-scope / revision / rollback scenario."""
    root = default_project_root()
    scenario = _load_json_file(root / "sample_data" / "stop_measure_scenario.json")
    hydro_profiles = _load_json_file(root / "sample_data" / "waterway_hydro_profiles.json")

    with tempfile.TemporaryDirectory() as tmpdir:
        resolved_db = db_path or str(Path(tmpdir) / "stop_measure.sqlite3")
        pipeline = BargeLockPipeline(db_path=resolved_db)

        ingest_out = pipeline.ingest_observations(scenario)
        query = scenario["query"]
        query_before = pipeline.query_stop_measure_candidates(query)

        revision_out = pipeline.ingest_observations(
            {"observations": scenario["late_revisions"], "alias_pairs": scenario.get("alias_pairs", [])}
        )
        query_after_revision = pipeline.query_stop_measure_candidates(query)

        # Generation lifecycle so the rollback + monotonic tombstone path is exercised.
        pipeline.ingest_deltas(scenario.get("deltas", []), scenario.get("alias_pairs", []))
        s0 = pipeline.gen_service.current_state()
        switch_out = pipeline.switch_generation(
            {
                "gen_id": "gen-stop-base-20261207",
                "expected_gen_version": int(s0["active_gen_version"]),
                "stage_edges": hydro_profiles["stage_dag_valid"],
            }
        )
        revocation_out = pipeline.revoke_lowwater(
            scenario["revocation"],
            extra_aliases=scenario.get("alias_pairs", []),
        )
        s1 = pipeline.gen_service.current_state()
        rollback_out = pipeline.rollback_generation(
            {
                "target_gen_id": "gen-stop-base-20261207",
                "expected_gen_version": int(s1["active_gen_version"]),
                "reason": "stop_measure_demo_rollback",
            }
        )
        query_after_rollback = pipeline.query_stop_measure_candidates(query)

        return {
            "mode": "stop-measure-demo",
            "scenario_id": scenario.get("scenario_id"),
            "ingest_observations": ingest_out,
            "query_before_revision": query_before,
            "late_revision_ingest": revision_out,
            "query_after_revision": query_after_revision,
            "generation_switch": switch_out,
            "revocation": revocation_out,
            "rollback": rollback_out,
            "query_after_rollback": query_after_rollback,
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="barge_lock_index",
        description="Inland waterway barge lock draft-grid index and revocation rollback CLI",
    )
    parser.add_argument("--db", dest="db_path", default=None, help="Path to SQLite WAL database")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run normal barge lock indexing and search demo")
    sub.add_parser("degraded", help="Run degraded drought closure, alias shuffle, and rollback demo")
    sub.add_parser(
        "stop-measure-demo",
        help="Run stopped-measurement CI, neighbour borrow scope, late revision, and rollback demo",
    )

    obs_p = sub.add_parser("observations", help="Ingest observation/stop-window/topology JSON file")
    obs_p.add_argument("--input", required=True, help="JSON file with observations, stop_windows, topology")

    ingest_p = sub.add_parser("ingest", help="Ingest delta batch JSON file")
    ingest_p.add_argument("--input", required=True, help="JSON file containing deltas and alias_pairs")

    revoke_p = sub.add_parser("revoke", help="Issue low-water closure revocation")
    revoke_p.add_argument("--tombstone-id", required=True)
    revoke_p.add_argument("--chamber", required=True)
    revoke_p.add_argument("--start-utc", required=True)
    revoke_p.add_argument("--end-utc", required=True)
    revoke_p.add_argument("--slot-id", default="")
    revoke_p.add_argument("--reason", default="lowwater_closure")

    switch_p = sub.add_parser("switch", help="Switch generation with optimistic version lock")
    switch_p.add_argument("--gen-id", required=True)
    switch_p.add_argument("--expected-version", type=int, required=True)

    rb_p = sub.add_parser("rollback", help="Roll back to a prior generation")
    rb_p.add_argument("--target-gen-id", required=True)
    rb_p.add_argument("--expected-version", type=int, required=True)
    rb_p.add_argument("--reason", default="lowwater_emergency_rollback")

    search_p = sub.add_parser("search", help="Search available berth slots")
    search_p.add_argument("--draft", type=float, required=True)
    search_p.add_argument("--water-level", type=float, required=True)
    search_p.add_argument("--start-utc", required=True)
    search_p.add_argument("--end-utc", required=True)
    search_p.add_argument("--top-k", type=int, default=5)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "demo":
            result = run_demo(args.db_path)
        elif args.command == "degraded":
            result = run_degraded(args.db_path)
        elif args.command == "stop-measure-demo":
            result = run_stop_measure_demo(args.db_path)
        else:
            pipeline = BargeLockPipeline(db_path=args.db_path)
            if args.command == "ingest":
                payload = _load_json_file(Path(args.input))
                result = pipeline.ingest_deltas(
                    payload.get("deltas", []),
                    payload.get("alias_pairs", []),
                )
            elif args.command == "observations":
                payload = _load_json_file(Path(args.input))
                result = pipeline.ingest_observations(payload)
            elif args.command == "revoke":
                result = pipeline.revoke_lowwater(
                    {
                        "tombstone_id": args.tombstone_id,
                        "chamber_name": args.chamber,
                        "start_utc": args.start_utc,
                        "end_utc": args.end_utc,
                        "slot_id": args.slot_id,
                        "reason": args.reason,
                    }
                )
            elif args.command == "switch":
                result = pipeline.switch_generation(
                    {
                        "gen_id": args.gen_id,
                        "expected_gen_version": args.expected_version,
                    }
                )
            elif args.command == "rollback":
                result = pipeline.rollback_generation(
                    {
                        "target_gen_id": args.target_gen_id,
                        "expected_gen_version": args.expected_version,
                        "reason": args.reason,
                    }
                )
            elif args.command == "search":
                result = pipeline.search_berths(
                    {
                        "vessel_draft_m": args.draft,
                        "water_level_m": args.water_level,
                        "start_utc": args.start_utc,
                        "end_utc": args.end_utc,
                        "top_k": args.top_k,
                    }
                )
            else:
                parser.error(f"Unknown command: {args.command}")
                return 2
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except LockIndexError as exc:
        print(json.dumps(exc.to_dict(), ensure_ascii=False, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
