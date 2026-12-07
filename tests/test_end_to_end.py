"""End-to-end tests covering CLI, HTTP server, sample datasets, and cross-module state propagation."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from barge_lock_index import BargeLockPipeline, default_project_root
from barge_lock_index.cli import main as cli_main, run_degraded, run_demo
from barge_lock_index.server import create_server


def _http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEnd(unittest.TestCase):
    def test_cli_demo_returns_valid_summary(self) -> None:
        out = run_demo()
        self.assertEqual(out["mode"], "demo")
        self.assertEqual(out["ingest"]["accepted_count"], 5)
        self.assertEqual(out["search"]["status_code"], "OK")
        self.assertGreaterEqual(len(out["search"]["hits"]), 1)
        self.assertEqual(out["audit_book"]["voucher_count"], 1)

    def test_cli_degraded_exercises_drought_revocation_and_rollback(self) -> None:
        out = run_degraded()
        self.assertEqual(out["mode"], "degraded")
        self.assertEqual(out["ingest_degraded"]["dedup_dropped_count"], 1)
        self.assertEqual(out["stale_lock_guard"]["error_code"], "ERR_STALE_GEN_VERSION")
        self.assertEqual(out["empty_search"]["status_code"], "EMPTY_CANDIDATE_POOL")
        self.assertEqual(out["welford_constant_variances"], [0.0, 0.0, 0.0, 0.0])
        for var in out["welford_large_offset_variances"]:
            self.assertGreater(var, 0.0)

    def test_cli_main_subcommands_roundtrip(self) -> None:
        import contextlib
        import io

        root = default_project_root()
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cli.sqlite3")
            buf_in = io.StringIO()
            with contextlib.redirect_stdout(buf_in):
                rc_ingest = cli_main(["--db", db, "ingest", "--input", str(root / "sample_data" / "chamber_delta_normal.json")])
            self.assertEqual(rc_ingest, 0)
            self.assertEqual(json.loads(buf_in.getvalue())["accepted_count"], 5)

            buf_demo = io.StringIO()
            with contextlib.redirect_stdout(buf_demo):
                rc_demo = cli_main(["demo"])
            self.assertEqual(rc_demo, 0)
            self.assertEqual(json.loads(buf_demo.getvalue())["mode"], "demo")

    def test_http_server_health_routes_and_full_lifecycle(self) -> None:
        root = default_project_root()
        normal = json.loads((root / "sample_data" / "chamber_delta_normal.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            server = create_server(host="127.0.0.1", port=0, db_path=str(Path(tmp) / "http.sqlite3"))
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                st, health = _http_json(f"{base}/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["status"], "ok")

                st, routes = _http_json(f"{base}/routes")
                self.assertEqual(st, 200)
                route_paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/lock/gen/rollback", route_paths)

                st, delta_res = _http_json(
                    f"{base}/api/lock/delta",
                    method="POST",
                    payload={"deltas": normal["deltas"], "alias_pairs": normal["alias_pairs"]},
                )
                self.assertEqual(st, 200)
                self.assertEqual(delta_res["accepted_count"], 5)

                st, sw1 = _http_json(
                    f"{base}/api/lock/gen/switch",
                    method="POST",
                    payload={"gen_id": "gen-http-1", "expected_gen_version": 1},
                )
                self.assertEqual(st, 200)
                self.assertEqual(sw1["active_gen_version"], 2)

                st, rev = _http_json(
                    f"{base}/api/lock/revoke",
                    method="POST",
                    payload={
                        "tombstone_id": "REV-HTTP-03N",
                        "chamber_name": "三号闸北室",
                        "start_utc": "2026-12-06T08:00:00Z",
                        "end_utc": "2026-12-06T09:00:00Z",
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(rev["canonical_id"], "LOCK-03-N")

                st, search_res = _http_json(
                    f"{base}/api/lock/search",
                    method="POST",
                    payload=normal["default_query"],
                )
                self.assertEqual(st, 200)
                returned_ids = {h["slot_id"] for h in search_res["hits"]}
                self.assertNotIn("SLOT-03N-0800", returned_ids)

                st, rb = _http_json(
                    f"{base}/api/lock/gen/rollback",
                    method="POST",
                    payload={"target_gen_id": "gen-http-1", "expected_gen_version": 2},
                )
                self.assertEqual(st, 200)
                self.assertEqual(rb["revoked_preserved_count"], 1)

                export_file = str(Path(tmp) / "exported_book.json")
                st, book = _http_json(f"{base}/api/lock/book?export_path={export_file}")
                self.assertEqual(st, 200)
                self.assertEqual(book["exported_path"], export_file)
                self.assertTrue(Path(export_file).is_file())
            finally:
                server.shutdown()
                server.server_close()

    def test_http_server_returns_400_on_malformed_stale_and_cyclic_inputs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            server = create_server(host="127.0.0.1", port=0, db_path=str(Path(tmp) / "err.sqlite3"))
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                # Malformed JSON
                req = urllib.request.Request(
                    f"{base}/api/lock/search",
                    data=b"{broken-json",
                    method="POST",
                    headers={"Content-Type": "application/json"},
                )
                with self.assertRaises(urllib.error.HTTPError) as http_err:
                    urllib.request.urlopen(req, timeout=5)
                self.assertEqual(http_err.exception.code, 400)

                # Cyclic stages
                st, cyc = _http_json(
                    f"{base}/api/lock/gen/switch",
                    method="POST",
                    payload={
                        "gen_id": "gen-cyc",
                        "expected_gen_version": 1,
                        "stage_edges": [["a", "b"], ["b", "a"]],
                    },
                )
                self.assertEqual(st, 400)
                self.assertEqual(cyc["error_code"], "ERR_CYCLE_DETECTED")

                # Stale version lock
                st, stale = _http_json(
                    f"{base}/api/lock/gen/switch",
                    method="POST",
                    payload={"gen_id": "gen-stale", "expected_gen_version": 999},
                )
                self.assertEqual(st, 400)
                self.assertEqual(stale["error_code"], "ERR_STALE_GEN_VERSION")
            finally:
                server.shutdown()
                server.server_close()

    def test_normal_and_degraded_datasets_share_same_pipeline(self) -> None:
        root = default_project_root()
        normal = json.loads((root / "sample_data" / "chamber_delta_normal.json").read_text(encoding="utf-8"))
        degraded = json.loads((root / "sample_data" / "chamber_delta_degraded.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            pipe = BargeLockPipeline(db_path=Path(tmp) / "shared.sqlite3")
            r_norm = pipe.ingest_deltas(normal["deltas"], normal["alias_pairs"])
            r_deg = pipe.ingest_deltas(degraded["deltas"], degraded["shuffled_alias_pairs"])
            self.assertEqual(r_norm["accepted_count"], 5)
            self.assertEqual(r_deg["accepted_count"], 3)

    def test_cross_module_config_hash_propagation_via_pipeline(self) -> None:
        root = default_project_root()
        normal = json.loads((root / "sample_data" / "chamber_delta_normal.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            pipe = BargeLockPipeline(db_path=Path(tmp) / "pipe_hash.sqlite3")
            pipe.ingest_deltas(normal["deltas"], normal["alias_pairs"])
            s1 = pipe.switch_generation({"gen_id": "gen-p1", "expected_gen_version": 1})
            pipe.search_berths(normal["default_query"])
            pipe.get_audit_book()
            s2 = pipe.switch_generation(
                {
                    "gen_id": "gen-p2",
                    "expected_gen_version": s1["active_gen_version"],
                    "policy_overrides": {"draft_step_m": "0.10"},
                }
            )
            self.assertNotEqual(s1["config_hash"], s2["config_hash"])
            self.assertGreaterEqual(s2["invalidated_caches"]["lock_berth_find"], 1)
            self.assertGreaterEqual(s2["invalidated_caches"]["lock_audit_book"], 1)

    def test_empty_search_and_book_export_after_full_revocation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = BargeLockPipeline(db_path=Path(tmp) / "full_rev.sqlite3")
            pipe.ingest_deltas(
                [
                    {
                        "chamber_name": "LOCK-01-S",
                        "seq_no": 1,
                        "slot_id": "S-ONLY",
                        "start_utc": "2026-12-06T08:00:00Z",
                        "end_utc": "2026-12-06T09:00:00Z",
                        "water_level_m": 4.8,
                        "max_draft_m": 4.0,
                    }
                ]
            )
            pipe.switch_generation({"gen_id": "gen-1", "expected_gen_version": 1})
            pipe.revoke_lowwater(
                {
                    "tombstone_id": "REV-ONLY",
                    "chamber_name": "LOCK-01-S",
                    "start_utc": "2026-12-06T08:00:00Z",
                    "end_utc": "2026-12-06T09:00:00Z",
                }
            )
            res = pipe.search_berths(
                {
                    "vessel_draft_m": 3.0,
                    "water_level_m": 4.8,
                    "start_utc": "2026-12-06T08:00:00Z",
                    "end_utc": "2026-12-06T09:00:00Z",
                }
            )
            self.assertEqual(res["status_code"], "ALL_CANDIDATES_REVOKED")
            self.assertEqual(res["hits"], [])


if __name__ == "__main__":
    unittest.main()
