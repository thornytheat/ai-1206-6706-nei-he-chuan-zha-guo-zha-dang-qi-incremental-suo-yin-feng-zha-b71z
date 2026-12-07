"""Tests for stop_measure_ci: CI candidates, borrow scope, zero-fill invalidity,
period revision recomputation, and tombstone survival across generation rollback."""

from __future__ import annotations

import json
import math
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from barge_lock_index import BargeLockPipeline, default_project_root
from barge_lock_index.cli import run_stop_measure_demo
from barge_lock_index.core import ConfigCacheRegistry, LockWalStore, parse_utc_timestamp
from barge_lock_index.lowwater_revoke import LowWaterRevokeService
from barge_lock_index.server import create_server
from barge_lock_index.stop_measure_ci import (
    BorrowPolicy,
    BorrowTopology,
    StopMeasureCiService,
    estimate_confidence_interval,
    WeightedSample,
    z_score_for_level,
)

ROOT = default_project_root()
SCENARIO = json.loads((ROOT / "sample_data" / "stop_measure_scenario.json").read_text(encoding="utf-8"))
POLICY = json.loads((ROOT / "configs" / "observation_borrow_policy.json").read_text(encoding="utf-8"))
TOPOLOGY = json.loads((ROOT / "configs" / "waterway_topology.json").read_text(encoding="utf-8"))
SEED_ALIASES = json.loads(
    (ROOT / "configs" / "draft_grid_policy.json").read_text(encoding="utf-8")
)["seed_alias_pairs"]

QUERY = dict(SCENARIO["query"])


def _http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def _make_service(db_path: str | None = None, revoke: LowWaterRevokeService | None = None,
                  topology: dict | None = None, policy: dict | None = None) -> StopMeasureCiService:
    store = LockWalStore(db_path) if db_path else None
    return StopMeasureCiService(
        store=store,
        revoke_service=revoke,
        cache_registry=ConfigCacheRegistry("cfg-test", "gen-test"),
        policy=policy or POLICY,
        topology=topology if topology is not None else TOPOLOGY,
        seed_aliases=SEED_ALIASES,
    )


class TestZeroFillValidity(unittest.TestCase):
    def test_all_zero_stop_fill_records_are_not_valid_observations(self) -> None:
        svc = _make_service()
        report = svc.ingest_batch(
            [
                {
                    "record_id": "Z1",
                    "chamber_name": "LOCK-03-N",
                    "period_start_utc": "2026-12-07T08:00:00Z",
                    "period_end_utc": "2026-12-07T09:00:00Z",
                    "water_level_m": 0.0,
                    "max_draft_m": 0.0,
                    "hydro_vector": [0.0] * 8,
                    "measurement_status": "stopped_zero_fill",
                },
                {
                    "record_id": "Z2",
                    "chamber_name": "LOCK-03-N",
                    "period_start_utc": "2026-12-07T09:00:00Z",
                    "period_end_utc": "2026-12-07T10:00:00Z",
                    "water_level_m": 0.0,
                    "measurement_status": "normal",
                },
                {
                    "record_id": "V1",
                    "chamber_name": "LOCK-03-N",
                    "period_start_utc": "2026-12-07T09:00:00Z",
                    "period_end_utc": "2026-12-07T10:00:00Z",
                    "water_level_m": 2.7,
                    "hydro_vector": [0.0] * 8,
                },
            ]
        )
        self.assertEqual(report.total_input, 3)
        self.assertEqual(report.zero_fill_invalid_count, 2)
        self.assertEqual(report.valid_observation_count, 1)

        resp = svc.query_candidates(
            {
                "start_utc": "2026-12-07T08:00:00Z",
                "end_utc": "2026-12-07T10:00:00Z",
                "chamber_names": ["LOCK-03-N"],
            }
        ).to_dict()
        cand = resp["candidates"][0]
        # Current-period scan: Z1 (08-09 zero fill) stays invalid; the 09-10 zero
        # record Z2 was superseded by the valid V1 revision of the SAME period key.
        self.assertEqual(cand["support_tier"], "direct")
        self.assertEqual(cand["own_valid_observation_count"], 1)
        self.assertEqual(cand["own_zero_fill_count"], 1)
        self.assertEqual(cand["confidence_interval"]["n_observations"], 1)

    def test_zero_hydro_vector_with_positive_stage_is_valid(self) -> None:
        svc = _make_service()
        svc.ingest_batch(
            [
                {
                    "chamber_name": "LOCK-02-N",
                    "period_start_utc": "2026-12-07T08:00:00Z",
                    "period_end_utc": "2026-12-07T09:00:00Z",
                    "water_level_m": 3.6,
                    "hydro_vector": [0.0] * 8,
                }
            ]
        )
        resp = svc.query_candidates(
            {
                "start_utc": "2026-12-07T08:00:00Z",
                "end_utc": "2026-12-07T09:00:00Z",
                "chamber_names": ["LOCK-02-N"],
            }
        ).to_dict()
        self.assertEqual(resp["candidates"][0]["support_tier"], "direct")
        self.assertTrue(resp["candidates"][0]["confidence_interval"]["available"])


class TestBorrowScope(unittest.TestCase):
    def test_scope_respects_segment_radius_and_affinity(self) -> None:
        svc = _make_service()
        scope_03 = svc._resolver.decide("LOCK-03-N")
        eligible = list(scope_03.eligible_donor_ids)
        self.assertEqual(set(eligible), {"LOCK-01-S", "LOCK-02-N", "LOCK-04-E"})
        by_id = {d.donor_canonical_id: d for d in scope_03.decisions}
        # LOCK-01-S -> LOCK-04-E shortest path is 4.5+3.2+5.8 = 13.5 km > 12 km radius.
        scope_01 = svc._resolver.decide("LOCK-01-S")
        d04 = next(d for d in scope_01.decisions if d.donor_canonical_id == "LOCK-04-E")
        self.assertFalse(d04.eligible)
        self.assertIsNotNone(d04.distance_km)
        self.assertGreater(d04.distance_km, POLICY["borrow"]["max_radius_km"])
        self.assertTrue(any("exceeds_radius" in r for r in d04.exclusion_reasons))
        d02 = next(d for d in scope_01.decisions if d.donor_canonical_id == "LOCK-02-N")
        self.assertTrue(d02.eligible)

        # The west branch is a separate segment with no navigable link to the main chain.
        scope_05 = svc._resolver.decide("LOCK-05-W")
        self.assertEqual(scope_05.eligible_donor_ids, ("LOCK-06-W",))
        for donor in ("LOCK-01-S", "LOCK-02-N", "LOCK-03-N", "LOCK-04-E"):
            decision = next(d for d in scope_05.decisions if d.donor_canonical_id == donor)
            self.assertFalse(decision.eligible)
            self.assertIn("different_waterway_segment", decision.exclusion_reasons)
            self.assertIn("no_navigable_link", decision.exclusion_reasons)

        # Central chamber has the strongest overall affinity to the adjacent 02-N.
        self.assertGreater(by_id["LOCK-02-N"].affinity, by_id["LOCK-01-S"].affinity)
        self.assertGreater(by_id["LOCK-02-N"].weight, 0.0)

    def test_borrow_can_be_disabled_and_gates_are_configurable(self) -> None:
        policy = json.loads(json.dumps(POLICY))
        policy["borrow"]["enabled"] = False
        svc = _make_service(policy=policy)
        scope = svc._resolver.decide("LOCK-03-N")
        self.assertEqual(scope.eligible_donor_ids, ())
        self.assertTrue(all("borrow_disabled_by_policy" in d.exclusion_reasons for d in scope.decisions))

        strict = json.loads(json.dumps(POLICY))
        strict["borrow"]["max_sill_elevation_diff_m"] = "0.05"
        strict["borrow"]["min_hydro_cosine"] = 0.999
        svc2 = _make_service(policy=strict)
        scope2 = svc2._resolver.decide("LOCK-03-N")
        # LOCK-03 sill 0.90 vs LOCK-02 1.10 diff 0.20 -> sill gate rejects; hydro too strict.
        self.assertEqual(scope2.eligible_donor_ids, ())


class TestConfidenceIntervalMath(unittest.TestCase):
    def test_direct_ci_matches_weighted_normal_formula(self) -> None:
        samples = [
            WeightedSample(2.61, 1.0, "direct", "LOCK-03-N"),
            WeightedSample(2.71, 1.0, "direct", "LOCK-03-N"),
        ]
        ci = estimate_confidence_interval(samples, confidence_level=0.95)
        self.assertTrue(ci.available)
        self.assertAlmostEqual(ci.estimate_m, 2.66, places=9)
        # population variance 0.0025; se = sqrt(0.0025/2); margin = 1.959964 * se
        expected_se = math.sqrt(0.0025 / 2)
        self.assertAlmostEqual(ci.std_error_m, expected_se, places=9)
        z = z_score_for_level(0.95)
        self.assertAlmostEqual(ci.margin_m, z * expected_se, places=9)
        self.assertAlmostEqual(ci.low_m, 2.66 - ci.margin_m, places=9)
        self.assertAlmostEqual(ci.high_m, 2.66 + ci.margin_m, places=9)
        self.assertTrue(ci.low_m < ci.estimate_m < ci.high_m)

    def test_higher_confidence_widens_interval_and_fallback_z(self) -> None:
        samples = [WeightedSample(x, 1.0, "direct", "C") for x in (3.0, 3.2, 3.4, 3.1)]
        ci90 = estimate_confidence_interval(samples, 0.90)
        ci99 = estimate_confidence_interval(samples, 0.99)
        self.assertLess(ci90.margin_m, ci99.margin_m)
        self.assertAlmostEqual(z_score_for_level(0.80), 0.8416212335729143, places=6)

    def test_borrowed_ci_is_conservative_relative_to_naive_mean(self) -> None:
        # Target has no own readings; donors include a deep neighbour that would
        # make a naive pooled mean look safe above the 2.80 m warning line.
        samples = [
            WeightedSample(3.7, 0.697 * 0.6, "borrowed", "LOCK-02-N"),
            WeightedSample(5.4, 0.612 * 0.6, "borrowed", "LOCK-04-E"),
            WeightedSample(4.7, 0.545 * 0.6, "borrowed", "LOCK-01-S"),
        ]
        ci = estimate_confidence_interval(
            samples, 0.95,
            borrow_variance_inflation=2.0,
            borrow_conservative_offset_m=0.30,
        )
        self.assertTrue(ci.available)
        self.assertAlmostEqual(ci.borrow_share, 1.0, places=9)
        naive_mean = sum(s.weight * s.value_m for s in samples) / sum(s.weight for s in samples)
        self.assertGreater(naive_mean, 2.80)  # naive borrowing says "safe"
        self.assertLess(ci.conservative_bound_m, naive_mean)
        self.assertLess(ci.conservative_bound_m, 2.80)  # conservative bound flags risk
        self.assertLessEqual(ci.conservative_bound_m, ci.low_m)

    def test_empty_samples_return_unavailable_ci(self) -> None:
        ci = estimate_confidence_interval([], 0.95)
        self.assertFalse(ci.available)
        self.assertIsNone(ci.estimate_m)
        self.assertIsNone(ci.low_m)


class TestRevisionAndRankingUpdate(unittest.TestCase):
    def test_late_supplement_revises_period_and_recomputes_rank_and_ci(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = _make_service(db_path=str(Path(tmp) / "obs.sqlite3"))
            ingest = svc.ingest_batch(SCENARIO)
            self.assertEqual(ingest.zero_fill_invalid_count, 2)
            self.assertEqual(ingest.stop_window_count, 2)

            before = svc.query_candidates(QUERY).to_dict()
            self.assertEqual(before["status_code"], "OK")
            self.assertEqual(before["zero_fill_excluded_count"], 2)
            order_before = [c["canonical_id"] for c in before["candidates"]]
            self.assertEqual(order_before, ["LOCK-05-W", "LOCK-03-N"])
            c03_before = next(c for c in before["candidates"] if c["canonical_id"] == "LOCK-03-N")
            self.assertEqual(c03_before["support_tier"], "borrowed")
            width_before = c03_before["confidence_interval"]["ci_high_m"] - c03_before["confidence_interval"]["ci_low_m"]
            self.assertGreater(width_before, 1.0)
            self.assertEqual(c03_before["own_valid_observation_count"], 0)
            self.assertEqual(c03_before["own_zero_fill_count"], 2)

            # Late supplement revises the SAME two period keys (same half-hourly windows).
            rev = svc.ingest_batch(
                {"observations": SCENARIO["late_revisions"], "alias_pairs": SCENARIO["alias_pairs"]}
            )
            self.assertEqual(len(rev.revised_period_keys), 2)
            self.assertEqual(rev.inserted_period_keys, [])

            after = svc.query_candidates(QUERY).to_dict()
            order_after = [c["canonical_id"] for c in after["candidates"]]
            self.assertEqual(order_after, ["LOCK-03-N", "LOCK-05-W"])  # direct support rises to top
            c03_after = next(c for c in after["candidates"] if c["canonical_id"] == "LOCK-03-N")
            self.assertEqual(c03_after["support_tier"], "direct")
            self.assertEqual(c03_after["evidence_mode"], "direct_own_observations")
            self.assertEqual(c03_after["own_valid_observation_count"], 2)
            ci = c03_after["confidence_interval"]
            self.assertAlmostEqual(ci["estimate_m"], 2.66, places=6)
            width_after = ci["ci_high_m"] - ci["ci_low_m"]
            self.assertLess(width_after, 0.25)  # CI tightens dramatically
            self.assertLess(width_after, width_before / 5)
            self.assertLess(ci["ci_high_m"], 2.80)  # revised evidence shows shallow risk
            self.assertEqual(c03_after["shallow_risk"]["risk_band"], "HIGH")
            self.assertEqual(c03_after["schedule_action"], "KEEP_SLOT_WITH_SHALLOW_RISK")
            # Re-query is deterministic and never serves stale ranking/CI.
            after_again = svc.query_candidates(QUERY).to_dict()
            self.assertEqual(
                [c["rank"] for c in after_again["candidates"]],
                [c["rank"] for c in after["candidates"]],
            )
            self.assertEqual(
                [c["confidence_interval"]["estimate_m"] for c in after_again["candidates"]],
                [c["confidence_interval"]["estimate_m"] for c in after["candidates"]],
            )

            # A stale older revision must not overwrite the supplement.
            stale = svc.ingest_batch(
                [
                    {
                        "chamber_name": "LOCK-03-N",
                        "revision_no": 1,
                        "period_start_utc": "2026-12-07T08:00:00Z",
                        "period_end_utc": "2026-12-07T09:00:00Z",
                        "water_level_m": 9.9,
                    }
                ]
            )
            self.assertEqual(stale.stale_revision_count, 1)
            still = svc.query_candidates(QUERY).to_dict()
            c03_still = next(c for c in still["candidates"] if c["canonical_id"] == "LOCK-03-N")
            self.assertAlmostEqual(c03_still["confidence_interval"]["estimate_m"], 2.66, places=6)

            # Reopening the WAL store sees the revised current periods.
            reopened = _make_service(db_path=str(Path(tmp) / "obs.sqlite3"))
            reopened_resp = reopened.query_candidates(QUERY).to_dict()
            c03_reopened = next(c for c in reopened_resp["candidates"] if c["canonical_id"] == "LOCK-03-N")
            self.assertEqual(c03_reopened["support_tier"], "direct")
            self.assertAlmostEqual(c03_reopened["confidence_interval"]["estimate_m"], 2.66, places=6)

            # The original ledger keeps both the zero-fill and the supplement revision
            # for the same 08:00-09:00 period key.
            key_08 = f"LOCK-03-N|{parse_utc_timestamp('2026-12-07T08:00:00Z')}|{parse_utc_timestamp('2026-12-07T09:00:00Z')}"
            history = svc.ledger.revision_history(key_08)
            self.assertEqual(len(history), 2)
            self.assertAlmostEqual(history[-1].water_level_m, 2.61, places=9)


class TestRollbackTombstoneExclusion(unittest.TestCase):
    def test_revoked_donor_observations_stay_excluded_after_generation_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = BargeLockPipeline(db_path=str(Path(tmp) / "rollback.sqlite3"))
            ingest = pipe.ingest_observations(SCENARIO)
            self.assertEqual(ingest["accepted_records"], 10)
            # The late supplement revises LOCK-03-N's zero-fill periods before the lifecycle.
            rev = pipe.ingest_observations(
                {"observations": SCENARIO["late_revisions"], "alias_pairs": SCENARIO["alias_pairs"]}
            )
            self.assertEqual(len(rev["revised_period_keys"]), 2)

            # Generation lifecycle: ingest schedule slots -> switch -> revoke -> rollback.
            pipe.ingest_deltas(SCENARIO["deltas"], SCENARIO["alias_pairs"])
            s0 = pipe.gen_service.current_state()
            sw = pipe.switch_generation(
                {
                    "gen_id": "gen-stop-base-20261207",
                    "expected_gen_version": int(s0["active_gen_version"]),
                    "stage_edges": [
                        ["ingest_alias", "build_draft_seg"],
                        ["build_draft_seg", "apply_tombstone"],
                        ["apply_tombstone", "publish_gen_snapshot"],
                    ],
                }
            )
            self.assertEqual(sw["active_gen_version"], 2)

            rev = pipe.revoke_lowwater(SCENARIO["revocation"], extra_aliases=SCENARIO["alias_pairs"])
            self.assertEqual(rev["canonical_id"], "LOCK-06-W")
            self.assertEqual(rev["tombstone_id"], "REV-20261207-06W")

            s1 = pipe.gen_service.current_state()
            rb = pipe.rollback_generation(
                {
                    "target_gen_id": "gen-stop-base-20261207",
                    "expected_gen_version": int(s1["active_gen_version"]),
                    "reason": "stop_measure_ci_rollback_test",
                }
            )
            self.assertEqual(rb["rolled_back_to_gen_id"], "gen-stop-base-20261207")
            self.assertGreaterEqual(rb["active_gen_version"], 3)

            # Tombstone ledger is monotonic and still present after rollback.
            snap = pipe.revoke_service.snapshot().to_dict()
            self.assertGreaterEqual(snap["tombstone_count"], 1)
            self.assertEqual(snap["tombstones"][-1]["tombstone_id"], "REV-20261207-06W")

            after = pipe.query_stop_measure_candidates(QUERY)
            self.assertGreaterEqual(after["revoked_observation_filtered_count"], 2)
            by_id = {c["canonical_id"]: c for c in after["candidates"]}
            west = by_id["LOCK-05-W"]
            self.assertEqual(west["support_tier"], "none")
            self.assertEqual(west["schedule_action"], "HOLD_NO_USABLE_OBSERVATION")
            self.assertEqual(west["borrowed_valid_observation_count"], 0)
            self.assertEqual(west["revoked_observation_count"], 2)
            self.assertEqual(west["used_donor_ids"], [])
            self.assertFalse(west["confidence_interval"]["available"])

            # The revised direct evidence for LOCK-03-N is untouched by the 06-W tombstone.
            c03 = by_id["LOCK-03-N"]
            self.assertEqual(c03["support_tier"], "direct")
            self.assertEqual(c03["own_valid_observation_count"], 2)
            self.assertEqual(c03["revoked_observation_count"], 0)

            # The ordinary search envelope also carries the CI candidate list.
            search_out = pipe.search_berths(
                {
                    "vessel_draft_m": 2.6,
                    "water_level_m": 3.2,
                    "start_utc": QUERY["start_utc"],
                    "end_utc": QUERY["end_utc"],
                    "top_k": 5,
                }
            )
            self.assertIn("stop_measure_candidates", search_out)
            self.assertEqual(
                {c["canonical_id"] for c in search_out["stop_measure_candidates"]["candidates"]},
                {"LOCK-03-N", "LOCK-05-W"},
            )

    def test_service_level_tombstone_filter_without_generation(self) -> None:
        revoke = LowWaterRevokeService()
        revoke.revoke_closure(
            {
                "tombstone_id": "REV-DONOR",
                "chamber_name": "LOCK-06-W",
                "start_utc": "2026-12-07T08:00:00Z",
                "end_utc": "2026-12-07T10:00:00Z",
            }
        )
        svc = _make_service(revoke=revoke)
        svc.ingest_batch(SCENARIO)
        resp = svc.query_candidates(QUERY).to_dict()
        west = next(c for c in resp["candidates"] if c["canonical_id"] == "LOCK-05-W")
        self.assertEqual(west["support_tier"], "none")
        self.assertEqual(west["revoked_observation_count"], 2)


class TestHttpAndCliWiring(unittest.TestCase):
    def test_http_observation_and_stop_measure_routes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            server = create_server(host="127.0.0.1", port=0, db_path=str(Path(tmp) / "http_ci.sqlite3"))
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                st, routes = _http_json(f"{base}/routes")
                self.assertEqual(st, 200)
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/lock/stop-measure/search", paths)
                self.assertIn("/api/lock/observations", paths)

                st, ing = _http_json(f"{base}/api/lock/observations", method="POST", payload=SCENARIO)
                self.assertEqual(st, 200, ing)
                self.assertEqual(ing["zero_fill_invalid_count"], 2)

                st, q1 = _http_json(
                    f"{base}/api/lock/stop-measure/search", method="POST", payload=QUERY
                )
                self.assertEqual(st, 200, q1)
                self.assertEqual(q1["candidates"][0]["canonical_id"], "LOCK-05-W")
                for cand in q1["candidates"]:
                    self.assertIn("confidence_interval", cand)
                    self.assertIn("borrow_scope", cand)
                    self.assertIn("shallow_risk", cand)

                st, _ = _http_json(
                    f"{base}/api/lock/observations",
                    method="POST",
                    payload={"observations": SCENARIO["late_revisions"], "alias_pairs": SCENARIO["alias_pairs"]},
                )
                self.assertEqual(st, 200)

                st, q2 = _http_json(
                    f"{base}/api/lock/stop-measure-candidates", method="POST", payload=QUERY
                )
                self.assertEqual(st, 200, q2)
                self.assertEqual(q2["candidates"][0]["canonical_id"], "LOCK-03-N")
                self.assertEqual(q2["candidates"][0]["support_tier"], "direct")

                st, search = _http_json(f"{base}/api/lock/search", method="POST", payload=SCENARIO["query"])
                self.assertEqual(st, 200)
                self.assertIn("stop_measure_candidates", search)
            finally:
                server.shutdown()
                server.server_close()

    def test_cli_stop_measure_demo_full_narrative(self) -> None:
        out = run_stop_measure_demo()
        self.assertEqual(out["mode"], "stop-measure-demo")
        q1 = out["query_before_revision"]
        q2 = out["query_after_revision"]
        q3 = out["query_after_rollback"]
        self.assertEqual([c["canonical_id"] for c in q1["candidates"]], ["LOCK-05-W", "LOCK-03-N"])
        self.assertEqual(q1["zero_fill_excluded_count"], 2)
        self.assertEqual([c["canonical_id"] for c in q2["candidates"]], ["LOCK-03-N", "LOCK-05-W"])
        c03 = next(c for c in q2["candidates"] if c["canonical_id"] == "LOCK-03-N")
        self.assertEqual(c03["support_tier"], "direct")
        self.assertGreaterEqual(q3["revoked_observation_filtered_count"], 2)
        west = next(c for c in q3["candidates"] if c["canonical_id"] == "LOCK-05-W")
        self.assertEqual(west["support_tier"], "none")
        self.assertGreaterEqual(out["rollback"]["active_gen_version"], 3)


class TestEmptyAndMalformed(unittest.TestCase):
    def test_empty_universe_returns_safe_status(self) -> None:
        svc = StopMeasureCiService(policy=BorrowPolicy(), topology=BorrowTopology())
        resp = svc.query_candidates(
            {"start_utc": "2026-12-07T08:00:00Z", "end_utc": "2026-12-07T09:00:00Z"}
        ).to_dict()
        self.assertEqual(resp["status_code"], "EMPTY_STOP_MEASURE_POOL")
        self.assertEqual(resp["candidates"], [])

    def test_malformed_query_and_record_raise_bad_payload(self) -> None:
        svc = _make_service()
        with self.assertRaises(Exception):
            svc.query_candidates({"start_utc": "2026-12-07T09:00:00Z", "end_utc": "2026-12-07T08:00:00Z"})
        with self.assertRaises(Exception):
            svc.ingest_batch(
                [
                    {
                        "chamber_name": "LOCK-01-S",
                        "period_start_utc": "not-a-time",
                        "period_end_utc": "2026-12-07T09:00:00Z",
                        "water_level_m": 3.0,
                    }
                ]
            )


if __name__ == "__main__":
    unittest.main()
