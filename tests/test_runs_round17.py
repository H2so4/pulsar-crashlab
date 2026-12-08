"""Round 17 (audit round 16) regressions for runs.py: scoped claims keep an unexplained shortfall
(#2), positive order claims checked against their occurrences and contradictions never a bound
(#3), recovery admission re-read and re-aged after blocking verification (#4), invalid counters
never a known zero (#6), C56 coverage completeness (#7, #10, tests/c55_cases.json), and C53b's one
reference time (#9, #11 producer)."""

import json
import tempfile
import time
import unittest
from pathlib import Path

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round9 import lab_point, measure
from tests.test_runs_round15 import COMPLETE, ROWS, saved
from tests.test_runs_round16 import FULL

CASES = json.loads((Path(__file__).parent / "c55_cases.json").read_text())
SCOPED = ("Measured: in the counted intervals (81.0 s of the window's 100.0 s), 4050 messages with a Shared "
          "subscription, none first delivered after a later message of the same conversation; deliveries in 1.0 s "
          "at the window's ends were not counted or classified, so the window's ends are not covered by this.")
SOME = ("Measured: with a Shared subscription 12 of 4050 deliveries were first deliveries after a later message of "
        "the same conversation.")


# ---- #7, #10 / C56: the shared table -------------------------------------------------------------

class C56CasesTest(unittest.TestCase):
    """C56 replaces C55's arithmetic; the page tests the same table."""

    def test_every_case(self):
        self.assertGreaterEqual(len(CASES), 35)
        for c in CASES:
            with self.subTest(c["name"]):
                got = runs.window_completeness(c["window"])
                self.assertEqual((got["state"], got["lower_bound"]), (c["state"], c["lower_bound"]))
                for name in c.get("names", []):  # invalid or missing fields are named in the reasons
                    self.assertIn(name, "; ".join(got["reasons"]))

    def test_the_table_has_the_round_17_shapes(self):
        names = " ".join(c["name"] for c in CASES)
        for want in ("clock-rate", "partly missing", "audit r16 #2", "audit r16 #7", "C56 invalid"):
            self.assertIn(want, names)

    def test_the_clock_rate_case_through_measure_summary(self):
        """#10: 100 contiguous wall seconds, each 1.005 monotonic seconds: every interval counted."""
        pts = [lab_point(100 + i, t_from=99 + i, dt=1.005) for i in range(1, 101)]
        m = measure(pts)
        m.mono.update(baseline=100.0, inject=200.5)  # the run's monotonic marks: 100.5 s apart
        d = m.summary("baseline")
        self.assertEqual((d["span_s"], d["span_wall_s"], d["covered_s"]), (100.5, 100.0, 100.0))
        self.assertEqual(d["counter_gap_s"], 0)
        c = runs.window_completeness(d)
        self.assertEqual((c["state"], c["short"]), ("complete", ""))
        # the same summary saved before span_wall_s: 0.5 s exceeds 0.1% of 100.5 s, a hole (C56)
        old = {k: v for k, v in d.items() if k != "span_wall_s"}
        self.assertEqual(runs.window_completeness(old)["state"], "holes")

    def test_the_counted_scope_words_use_the_wall_extent(self):
        d = {**FULL, "span_s": 100.5, "span_wall_s": 100.0, "covered_s": 100.0}
        self.assertEqual(runs.counted_scope(d), "100.0 s of the window's 100.0 s")


# ---- #2 ------------------------------------------------------------------------------------------

class ScopedShortfallTest(unittest.TestCase):
    """#2: an edge hole does not place an additional unexplained shortfall at the edges."""

    def test_the_audit_fixture(self):
        d = {**FULL, "span_s": 100.0, "covered_s": 81.0, "counter_gap_s": 1.0, "counter_gaps_n": 1,
             "edge_gap_s": 1.0, "between_gap_s": 0.0}
        rows = [{**x, "lower_bound": True} for x in ROWS]
        r = runs.reassess(saved(d, text=SCOPED, rows=rows))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("18.0 s of the window's 100.0 s not counted", r["why"][0])
        ev = runs.order_evidence(saved(d, text=SCOPED, rows=rows))
        self.assertTrue(any("18.0 s" in x for x in ev["inner"]))

    def test_edge_holes_that_account_for_it_still_support_it(self):
        d = {**FULL, "covered_s": 81.0, "counter_gap_s": 19.0, "counter_gaps_n": 1, "edge_gap_s": 19.0}
        rows = [{**x, "lower_bound": True} for x in ROWS]
        self.assertEqual(runs.reassess(saved(d, text=SCOPED, rows=rows))["order"], "supported")

    def test_an_older_record_s_shortfall_is_uncertainty_for_a_scoped_claim(self):
        # no C44 fields: its counter_gap_s leaves out the ends, so the shortfall's place is not known
        d = {k: v for k, v in FULL.items() if k not in ("between_gap_s", "edge_gap_s", "edge_gaps")}
        d.update(covered_s=81.0)
        r = runs.reassess(saved(d, text=SCOPED, rows=[{**x, "lower_bound": True} for x in ROWS]))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("does not say whether that is its uncounted ends", r["why"][0])


# ---- #3 ------------------------------------------------------------------------------------------

class PositiveClaimTest(unittest.TestCase):
    """#3: a count claim is checked against the occurrences the record retains."""

    def test_the_audit_fixture_is_disputed_not_a_bound(self):
        rows = [{**ROWS[0], "value": 12}]
        r = runs.reassess(saved({**FULL, "reordered": 0}, text=SOME, rows=rows))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("contradicted by its own record: its window counts 0, not 12", r["why"][0])
        row = r["rows"][0]
        self.assertEqual((row["value"], row["lower_bound"], row["disputed"], row["completeness"], row["counted"]),
                         (12, None, True, "disputed", 0))
        self.assertNotIn("at least", row["note"])
        self.assertIn("the verdict says 12", row["note"])
        self.assertIn("neither number is established", row["note"])

    def test_a_saved_lower_bound_row_contradicted_is_disputed_too(self):
        rows = [{**ROWS[0], "value": 12, "lower_bound": True}]
        text = SOME.replace("subscription 12", "subscription at least 12")
        r = runs.reassess(saved({**FULL, "reordered": 3}, text=text, rows=rows))
        self.assertEqual(r["order"], "not_supported")
        self.assertEqual((r["rows"][0]["completeness"], r["rows"][0]["lower_bound"]), ("disputed", None))
        self.assertIn("the verdict says at least 12, its window counts 3, not at least 12", r["rows"][0]["note"])
        # at least 12 against 15 counted agrees
        r = runs.reassess(saved({**FULL, "reordered": 15}, text=text, rows=rows))
        self.assertEqual((r["order"], r["rows"]), ("supported", []))

    def test_an_agreeing_count_is_supported(self):
        r = runs.reassess(saved({**FULL, "reordered": 12}, text=SOME, rows=[{**ROWS[0], "value": 12}]))
        self.assertEqual((r["order"], r["rows"], r["why"]), ("supported", [], []))

    def test_a_count_not_measured_or_not_kept(self):
        r = runs.reassess(saved({**FULL, "reordered": None}, text=SOME, rows=[{**ROWS[0], "value": 12}]))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("its window has no count", r["why"][0])
        d = {k: v for k, v in FULL.items() if k != "reordered"}
        r = runs.reassess(saved(d, text=SOME, rows=[]))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("keeps no count of its window", r["why"][0])

    def test_the_rebuilt_series_disputes_it(self):
        # the summary says 12; the record kept every series point, and they count 3
        ser = [lab_point(t, reordered=3 if t == 150 else 0) for t in range(101, 201)]
        r = runs.reassess(saved({**FULL, "reordered": 12}, text=SOME, rows=[], series=ser, capture=COMPLETE))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("rebuilt from its retained series counts 3, not 12", r["why"][0])

    def test_an_approximate_claim_is_recognised(self):
        text = SOME.replace("subscription 12", "subscription about 12")
        self.assertEqual(runs.reassess(saved({**FULL, "reordered": 12}, text=text, rows=[]))["order"], "supported")
        self.assertEqual(runs.reassess(saved({**FULL, "reordered": 0}, text=text, rows=[]))["order"],
                         "not_supported")

    def test_a_reconciliation_row_is_never_disputed_by_the_window(self):
        rows = [{"name": "out-of-order deliveries", "value": 0, "unit": ""},
                {"name": "duplicate deliveries", "value": 7, "unit": ""}]
        r = runs.reassess(saved({**FULL, "dups": 0}, rows=rows))
        self.assertEqual(r["rows"], [])


# ---- #6 ------------------------------------------------------------------------------------------

class InvalidCounterTest(unittest.TestCase):
    """#6: an unusable counter value is never a known zero."""

    def test_the_audit_values(self):
        for v in ("unreadable", False, -1, 1.5):
            with self.subTest(v=v):
                r = runs.reassess(saved({**FULL, "reordered": v}))
                self.assertEqual(r["order"], "unknown")
                self.assertIn("reordered is recorded as", " ".join(r["why"]))

    def test_an_invalid_unread_duration(self):
        for v in ("x", -1.0, True):
            with self.subTest(v=v):
                r = runs.reassess(saved({**FULL, "reordered_unread_s": v}))
                self.assertEqual(r["order"], "unknown")
                self.assertIn("reordered_unread_s is recorded as", " ".join(r["why"]))

    def test_an_invalid_unclassified_count(self):
        r = runs.reassess(saved({**FULL, "unclassified": "x"}))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("unclassified is recorded as", " ".join(r["why"]))

    def test_a_complete_series_does_not_replace_an_invalid_saved_value(self):
        ser = [lab_point(t) for t in range(101, 201)]
        r = runs.reassess(saved({**FULL, "reordered": "unreadable"}, series=ser, capture=COMPLETE))
        self.assertEqual(r["order"], "unknown")

    def test_invalid_rows_counter_is_not_established(self):
        r = runs.reassess(saved({**FULL, "dups": -3}))
        dup = next(x for x in r["rows"] if x["name"] == "duplicate deliveries")
        self.assertEqual((dup["lower_bound"], dup["completeness"], dup["disputed"]), (None, "unknown", False))


# ---- #7 ------------------------------------------------------------------------------------------

class PartialC44Test(unittest.TestCase):
    """#7: completeness from every hole field, not from edge_gap_s's presence."""

    def test_between_gap_null(self):
        r = runs.reassess(saved({**FULL, "between_gap_s": None}))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("between counter intervals, of a length not known", r["why"][0])

    def test_only_edge_gap_kept(self):
        d = {k: v for k, v in FULL.items() if k not in runs.C56_FIELDS or k == "edge_gap_s"}
        r = runs.reassess(saved(d))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("keeps only some of its window's hole fields", " ".join(r["why"]))
        self.assertEqual({x["completeness"] for x in r["rows"]}, {"unknown"})

    def test_an_invalid_edge_gap_leaves_a_scoped_claim_alone(self):
        d = {**FULL, "edge_gap_s": "x"}
        self.assertEqual(runs.reassess(saved(d))["order"], "unknown")
        scoped = SCOPED.replace("81.0 s of the window's 100.0 s", "100.0 s of the window's 100.0 s")
        self.assertEqual(runs.reassess(saved(d, text=scoped, rows=[{**x, "lower_bound": True} for x in ROWS]))
                         ["order"], "supported")


# ---- #4 ------------------------------------------------------------------------------------------

class RecoveryAdmissionTest(base.Fixture):
    """#4: evidence that aged or changed during blocking verification is read again at admission."""

    def test_clients_that_disconnect_during_the_container_read(self):
        self.script_broker_loss(self.lab)
        orig, done = self.lab.container_status, []

        def slow(what, n):
            if self.lab.t_restore is not None and not done:
                done.append(1)
                self.clock.sleep(20)  # the read takes 20 s; both clients go meanwhile
                self.lab.clients_down = {"producer-1", "consumer-1"}
            return orig(what, n)
        self.lab.container_status = slow
        rec = self.run_exp("kill")
        self.assertTrue(done)
        self.assertFalse(rec["recovery"]["verified"])
        c = next(c for c in rec["recovery"]["checks"] if c["name"].startswith("clients connected"))
        self.assertFalse(c["ok"])

    def test_a_container_read_older_than_its_limit_confirms_nothing(self):
        self.script_broker_loss(self.lab)
        orig = self.lab.container_status

        def slow(what, n):
            if self.lab.t_restore is not None:
                self.clock.sleep(20)
            return orig(what, n)
        self.lab.container_status = slow
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])
        c = next(c for c in rec["recovery"]["checks"] if c["name"] == "container broker-2 running")
        self.assertIsNone(c["ok"])
        self.assertGreaterEqual(c["observed"]["read_s_ago"], 20)

    def test_an_ordinary_recovery_is_still_verified_and_says_its_evidence_age(self):
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill")
        self.assertTrue(rec["recovery"]["verified"])
        self.assertEqual(rec["recovery"]["evidence_age_s"], 0.0)

    def test_aged_reading(self):
        r = {"t": 1000.0, "sources": {"admin": {"age": 1.0, "stale": False, "stale_after": 5.0},
                                      "faults": {"age": None, "stale": False, "stale_after": 5.0}},
             "clients": [{"name": "producer-1", "connected": True, "conn_read_at": 999.0, "conn_read_age_s": 1.0,
                          "conn_err": None}],
             "partitions": [{"x": {"read_age_s": 2.0, "max_age_s": 30.0}}]}
        a = runs.aged_reading(r, 10.0)
        self.assertEqual(a["t"], 1010.0)
        self.assertEqual((a["sources"]["admin"]["age"], a["sources"]["admin"]["stale"]), (11.0, True))
        self.assertTrue(a["sources"]["faults"]["stale"])
        self.assertEqual(a["clients"][0]["conn_read_age_s"], 11.0)
        self.assertEqual(a["partitions"][0]["x"], {"read_age_s": 12.0, "max_age_s": 30.0})  # a limit is not an age
        self.assertIsNone(runs.client_connected(a["clients"][0], a["t"]))
        self.assertTrue(runs.client_connected(r["clients"][0], r["t"]))
        self.assertEqual(r["clients"][0]["conn_read_age_s"], 1.0)  # the original is untouched


# ---- #9, #11 / C53b ------------------------------------------------------------------------------

class OneReferenceTimeTest(unittest.TestCase):
    """C53b: frame distances as of its capture with snap_age_s 0; a live GET aged after its own work."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.clock = base.FakeClock()
        self.runner = runs.Runner(base.FakeLab(self.clock), runs.Store(self.tmp.name), clock=self.clock)
        self.run = runs.Run("20260101-000000-abcd", runs.SPECS["order"], "", {}, self.clock.time())
        self.runner.current = self.run
        self.runner._phase(self.run, "observe", 30)
        self.clock.m += 10

    def tearDown(self):
        self.tmp.cleanup()

    def test_the_audit_frame_fixture(self):
        # elapsed 10, remaining 20 at capture; assembly takes 2 s; the frame's age covers those 2 s
        cap = self.clock.m
        self.clock.m += 2
        live = self.runner.live(at_mono=cap)
        self.assertEqual((live["phase_elapsed_s"], live["deadline_in_s"], live["snap_age_s"]), (10.0, 20.0, 0.0))
        frame_age = self.clock.m - cap  # what the page adds: 12 s elapsed, 18 s left
        self.assertEqual((live["phase_elapsed_s"] + frame_age, live["deadline_in_s"] - frame_age), (12.0, 18.0))

    def test_a_live_get_counts_its_reassessment(self):
        orig = runs.reassess

        def slow(rec):
            self.clock.m += 5
            return orig(rec)
        runs.reassess = slow
        try:
            got = self.runner.get(self.run.id)
        finally:
            runs.reassess = orig
        self.assertEqual((got["phase_elapsed_s"], got["deadline_in_s"], got["snap_age_s"]), (10.0, 20.0, 5.0))
        # snap_mono: the lab's monotonic time at the capture, for the lab's serialization (C53b)
        self.assertIsInstance(got["snap_mono"], float)
        self.assertLessEqual(got["snap_mono"], time.monotonic())

    def test_a_finished_record_has_no_capture(self):
        with tempfile.TemporaryDirectory() as d:
            store = runs.Store(d)
            self.assertEqual(store.save(saved(FULL)), "")
            got = runs.Runner(base.FakeLab(self.clock), store).get("20260101-000000-abcd")
        self.assertNotIn("snap_mono", got)
        self.assertNotIn("snap_age_s", got)


if __name__ == "__main__":
    unittest.main()
