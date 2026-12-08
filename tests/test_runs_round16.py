"""Round 16 audit regressions for runs.py: C49 row reassessment for rows without an exactness flag
(#1), contradictory order evidence never "supported" (#2, C55), monotonic run-phase distances
(#9, C53), reconciliation "duplicate deliveries" rows keep their provenance and exact value (#10),
covered() a true wall interval union (#11), and the shared C55 fixture table."""

import json
import tempfile
import unittest
from pathlib import Path

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round9 import lab_point, measure
from tests.test_runs_round15 import AUDIT, COMPLETE, ROWS, saved

C44 = {"counter_gap_s": 0.0, "counter_gaps_n": 0, "between_gap_s": 0.0, "edge_gap_s": 0.0, "edge_gaps": [],
       "clock_step_intervals": 0, "clock_step_unattributed_s": 0.0, "unplaced": 0}
# a complete round-15 window: every C44 field zero, every delivery classified, the counters read
FULL = {**AUDIT, **C44, "covered_s": 100.0, "reordered_unread_s": 0.0, "anomalies_flagged": False}


def bare(rows):
    """Rows as written before the exactness flag existed (no lower_bound key)."""
    return [{k: v for k, v in r.items() if k not in ("lower_bound", "unchecked")} for r in rows]


# ---- #1 (backend side) ---------------------------------------------------------------------------

class AbsentFlagRowsTest(unittest.TestCase):
    """#1: a row whose exactness flag is absent (an older record) is reassessed like lower_bound false."""

    def test_the_audit_record_with_the_flag_absent(self):
        rec = saved(AUDIT, rows=bare(ROWS))
        with tempfile.TemporaryDirectory() as d:
            store = runs.Store(d)
            self.assertEqual(store.save(rec), "")
            got = runs.Runner(base.FakeLab(base.FakeClock()), store).get(rec["id"])
        ra = got["reassessed"]
        self.assertEqual(ra["order"], "not_supported")
        self.assertEqual([(x["name"], x["value"], x["lower_bound"], x["completeness"], x["provenance"])
                          for x in ra["rows"]],
                         [(ROWS[0]["name"], 0, True, "holes", "order"), ("duplicate deliveries", 0, True, "holes",
                                                                         "order")])
        self.assertTrue(ra["rows"][0]["note"].startswith("at least 0: the window has 19.0 s"))

    def test_a_flagged_lower_bound_row_is_not_listed(self):
        rows = [{**ROWS[0], "lower_bound": True}]
        self.assertEqual(runs.reassess(saved(AUDIT, rows=rows))["rows"], [])


# ---- #2 / C55 ------------------------------------------------------------------------------------

class ContradictoryOrderEvidenceTest(unittest.TestCase):
    """#2: contradictory order evidence is never "supported"."""

    def test_complete_evidence_still_supports_it(self):
        r = runs.reassess(saved(FULL))
        self.assertEqual((r["order"], r["rows"], r["why"]), ("supported", [], []))

    def test_a_c44_window_whose_covered_s_contradicts_its_zero_holes(self):
        # 2a: every C44 field zero, 81 of 100 s covered
        r = runs.reassess(saved({**FULL, "covered_s": 81.0}))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("19.0 s of the window's 100.0 s counted by no interval although its hole fields do not show it",
                      r["why"][0])
        self.assertEqual({x["completeness"] for x in r["rows"]}, {"holes"})
        # the shortfall's place is not known, so even a claim scoped to the counted intervals falls
        scoped = ("Measured: in the counted intervals (81.0 s of the window's 100.0 s), 4050 messages with a Shared "
                  "subscription, none first delivered after a later message of the same conversation.")
        self.assertEqual(runs.reassess(saved({**FULL, "covered_s": 81.0}, text=scoped))["order"], "not_supported")
        # within rounding (compared in tenths, on the wall extent: C56): still supported
        self.assertEqual(runs.reassess(saved({**FULL, "span_s": 10.3, "span_wall_s": 10.3, "covered_s": 10.2}))
                         ["order"], "supported")
        # an older record without the wall extent: a 0.1 s shortfall is not known to be the clocks' (C56)
        self.assertEqual(runs.reassess(saved({**FULL, "span_s": 10.3, "covered_s": 10.2}))["order"], "unknown")

    def test_edge_holes_explain_a_shortfall_for_a_scoped_claim(self):
        scoped = ("Measured: in the counted intervals (81.0 s of the window's 100.0 s), 4050 messages with a Shared "
                  "subscription, none first delivered after a later message of the same conversation.")
        d = {**FULL, "covered_s": 81.0, "counter_gap_s": 19.0, "counter_gaps_n": 1, "edge_gap_s": 19.0}
        rows = [{**x, "lower_bound": True} for x in ROWS]
        self.assertEqual(runs.reassess(saved(d, text=scoped, rows=rows))["order"], "supported")

    def test_series_classification_never_replaces_the_summarys(self):
        # 2b: the summary says 1 delivery unclassified; the retained series classifies every one
        d = {**FULL, "unclassified": 1, "anomalies_lower_bound": True}
        r = runs.reassess(saved(d, series=[lab_point(t) for t in range(101, 201)], capture=COMPLETE))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("1 deliveries not checked", r["why"][0])
        # and the other way round: the series shows an unclassified delivery the summary does not
        ser = [lab_point(t, unclassified=1 if t == 150 else 0) for t in range(101, 201)]
        r = runs.reassess(saved(FULL, series=ser, capture=COMPLETE))
        self.assertEqual(r["order"], "not_supported")

    def test_a_nonzero_first_delivery_count(self):
        # 2c: "none" while the window counted 12
        r = runs.reassess(saved({**FULL, "reordered": 12}))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("the saved window counted 12 first deliveries after a later message", r["why"][0])
        # in the retained series only
        ser = [lab_point(t, reordered=3 if t == 150 else 0) for t in range(101, 201)]
        r = runs.reassess(saved(FULL, series=ser, capture=COMPLETE))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("the window rebuilt from the retained series counted 3", r["why"][0])

    def test_unread_order_counters(self):
        # 2c: reordered null, 10 s unread
        r = runs.reassess(saved({**FULL, "reordered": None, "reordered_unread_s": 10.0}))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("no first-delivery order count", r["why"][0])
        self.assertIn("order counters not read for 10.0 s", r["why"][0])
        # round 17 (finding 3): the row's 0 against a window with no count is disputed, not "at least 0"
        self.assertEqual([x["completeness"] for x in r["rows"]], ["disputed", "holes"])
        # unread seconds of a length not known
        r = runs.reassess(saved({**FULL, "reordered_unread_s": None}))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("intervals of a total length not known", r["why"][0])

    def test_a_record_that_does_not_keep_its_order_counters(self):
        d = {k: v for k, v in FULL.items() if k not in ("reordered", "reordered_unread_s")}
        r = runs.reassess(saved(d))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("does not keep its first-delivery order count", r["why"][0])


class C55CasesTest(unittest.TestCase):
    """C55: the one coverage-shortfall rule; the page tests the same table."""

    def test_every_case(self):
        cases = json.loads((Path(__file__).parent / "c55_cases.json").read_text())
        self.assertGreaterEqual(len(cases), 15)
        for c in cases:
            with self.subTest(c["name"]):
                got = runs.window_completeness(c["window"])
                self.assertEqual((got["state"], got["lower_bound"]), (c["state"], c["lower_bound"]))

    def test_tenths(self):
        self.assertEqual(runs.tenths(10.3) - runs.tenths(10.2), 1)
        self.assertEqual(runs.tenths(100.0) - runs.tenths(99.8), 2)


# ---- #9 / C53 ------------------------------------------------------------------------------------

class PhaseDistancesTest(unittest.TestCase):
    """#9: the run snapshot carries the phase's elapsed time and deadline distance, monotonic."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.clock = base.FakeClock()
        self.runner = runs.Runner(base.FakeLab(self.clock), runs.Store(self.tmp.name), clock=self.clock)
        self.run = runs.Run("20260101-000000-abcd", runs.SPECS["order"], "", {}, self.clock.time())
        self.runner.current = self.run

    def tearDown(self):
        self.tmp.cleanup()

    def test_a_wall_step_moves_neither(self):
        self.runner._phase(self.run, "observe", 30)
        self.clock.m += 10
        self.clock.t -= 3600  # the wall clock steps back an hour
        live = self.runner.live()
        self.assertEqual((live["phase_elapsed_s"], live["deadline_in_s"], live["snap_age_s"]), (10.0, 20.0, 0.0))
        self.assertEqual(live["deadline"] - live["phase_started"], 30)  # the wall fields stay, for correlation
        # past the deadline: negative
        self.clock.m += 25
        self.assertEqual(self.runner.live()["deadline_in_s"], -5.0)
        # as of a caller's capture (a frame's); C53b: snap_age_s 0, the frame's age alone ages them
        live = self.runner.live(at_mono=self.clock.m - 2)
        self.assertEqual((live["phase_elapsed_s"], live["deadline_in_s"], live["snap_age_s"]), (33.0, -3.0, 0.0))
        # the served record of the run in progress carries them too; never saved
        got = self.runner.get(self.run.id)
        self.assertEqual((got["phase_elapsed_s"], got["deadline_in_s"]), (35.0, -5.0))
        self.assertNotIn("deadline_in_s", self.runner.store.load(self.run.id) or {})

    def test_no_deadline_is_null(self):
        self.runner._phase(self.run, "baseline")
        self.clock.m += 4
        live = self.runner.live()
        self.assertEqual((live["phase_elapsed_s"], live["deadline_in_s"]), (4.0, None))

    def test_the_observe_deadline_follows_the_effect(self):
        self.run.mono["inject"] = self.clock.m
        self.runner._phase(self.run, "observe", 60)
        self.run.deadline_mono = None
        with self.runner._lock:  # what observe does once the workload's effect is marked
            self.run.deadline_mono = self.clock.m + 45
            self.run.rec["deadline"] = self.runner._deadline(self.run.deadline_mono)
        self.assertEqual(self.runner.live()["deadline_in_s"], 45.0)

    def test_finished_runs_have_no_distances(self):
        self.runner._phase(self.run, "observe", 30)
        self.runner._outcome(self.run, "ok")
        self.assertIsNone(self.runner.live()["phase_elapsed_s"])


# ---- #10 -----------------------------------------------------------------------------------------

RECON_ROWS = [{"name": "out-of-order deliveries", "value": 0, "unit": "", "note": ""},
              {"name": "duplicate deliveries", "value": 0, "unit": "", "note": ""}]


class ReconciliationProvenanceTest(unittest.TestCase):
    """#10: a reconciliation "duplicate deliveries" row keeps its provenance and exact value."""

    def test_the_audit_fixture(self):
        rec = {**saved(AUDIT, rows=ROWS[:1] + RECON_ROWS), "reconcile": {"drained": True, "window": {}}}
        r = runs.reassess(rec)
        self.assertEqual([x["name"] for x in r["rows"]], [ROWS[0]["name"]])
        # a record whose only anomaly rows are the reconciliation's
        rec = {**saved(AUDIT, text="Measured: the kill.", rows=RECON_ROWS), "experiment": "kill",
               "reconcile": {"drained": True, "window": {}}}
        self.assertEqual(runs.reassess(rec)["rows"], [])

    def test_ambiguous_and_order_provenance(self):
        other = {"name": "peak backlog", "value": 3, "unit": "", "note": ""}
        rec = {**saved(AUDIT, text="Measured: the kill.", rows=[other, ROWS[1]]), "experiment": "kill",
               "reconcile": {"drained": True, "window": {}}}
        rows = runs.reassess(rec)["rows"]
        self.assertEqual([(x["name"], x["provenance"]) for x in rows], [("duplicate deliveries", "ambiguous")])
        self.assertIn("which judge wrote this row is not clear", rows[0]["note"])
        rows = runs.reassess({**saved(AUDIT), "reconcile": {"drained": True}})["rows"]
        self.assertEqual([x["provenance"] for x in rows], ["order", "order"])

    def test_dup_provenance_matches_the_page_rule(self):
        vm = [{"name": "out-of-order deliveries"}, {"name": "duplicate deliveries"}]
        self.assertEqual(runs.dup_provenance({"reconcile": {}}, vm, 1), "recon")
        vm = [{"name": ROWS[0]["name"]}, {"name": "duplicate deliveries"}]
        self.assertEqual(runs.dup_provenance({"experiment": "order", "reconcile": {}}, vm, 1), "order")
        self.assertIsNone(runs.dup_provenance({"experiment": "kill", "reconcile": {}}, vm, 1))
        self.assertEqual(runs.dup_provenance({"experiment": "kill", "reconcile": {"skipped": "x"}}, vm, 1), "order")
        self.assertEqual(runs.dup_provenance({"experiment": "kill"}, vm, 1), "order")


# ---- #11 -----------------------------------------------------------------------------------------

class CoveredUnionTest(unittest.TestCase):
    """#11: covered() is the union of wall intervals; wall and monotonic lengths are never mixed."""

    def test_the_audit_fixture(self):
        a = lab_point(102.0, t_from=100.0, dt=2.0)
        b = lab_point(101.5, t_from=100.5, dt=1.2)  # wholly inside a; wall 1.0 vs dt 1.2 (within 0.5 s)
        self.assertEqual(runs.covered([a, b]), 2.0)
        self.assertEqual(runs.counter_gaps([a, b]), [])
        self.assertEqual(runs.counted_dt([a, b]), 3.2)

    def test_partial_overlap_and_disjoint(self):
        pts = [lab_point(102.0, t_from=100.0, dt=2.0), lab_point(103.0, t_from=101.5, dt=1.3),
               lab_point(106.0, t_from=105.0, dt=1.1)]
        self.assertEqual(runs.covered(pts), 4.0)  # [100, 103] and [105, 106], whatever the dts
        self.assertEqual(runs.covered(list(reversed(pts))), 4.0)

    def test_through_the_summary(self):
        ser = [lab_point(t) for t in range(101, 201)] + [lab_point(150.5, t_from=149.5, dt=1.2)]
        d = measure(ser).summary("baseline")
        self.assertEqual(d["covered_s"], 100.0)
        self.assertEqual(d["counted_dt_s"], 101.2)
        self.assertEqual(d["counter_gap_s"], 0.0)
        self.assertEqual(runs.window_completeness(d)["state"], "complete")


if __name__ == "__main__":
    unittest.main()
