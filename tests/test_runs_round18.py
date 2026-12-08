"""Round 18 (audit round 17) regressions for runs.py: C58 dispute before coverage (#1), positive
claims need exact coverage and a matching denominator (#2), an unlocated total hole (#3), the
catalog validity gate in guided runs (#4), C56b input validation and totality (#6), C52c outward
bound rounding (#7) and C59 re-aging from the reading's capture (#8)."""

import json
import random
import unittest

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round4 import fsample
from tests.test_runs_round9 import lab_point
from tests.test_runs_round15 import COMPLETE, ROWS, saved
from tests.test_runs_round16 import FULL
from tests.test_runs_round17 import SCOPED, SOME

FLAGS = ({"lower_bound": False}, {"lower_bound": True}, {})


def row(name, value, flag):
    r = {"name": name, "value": value, "unit": "", "note": ""}
    r.update(flag)
    return r


class DisputeBeforeCoverageTest(unittest.TestCase):
    """#1, C58: every disputed row is listed, whatever its flag, provenance or coverage."""

    def test_the_rebuilt_series_disputes_a_row_for_every_flag(self):
        ser = [lab_point(t, reordered=3 if t == 150 else 0) for t in range(101, 201)]
        for flag in FLAGS:
            rows = [row(ROWS[0]["name"], 12, flag)]
            r = runs.reassess(saved({**FULL, "reordered": 12}, text=SOME, rows=rows, series=ser, capture=COMPLETE))
            self.assertEqual(r["order"], "not_supported", flag)
            self.assertEqual(len(r["rows"]), 1, flag)
            got = r["rows"][0]
            self.assertEqual((got["lower_bound"], got["disputed"], got["counted"]), (None, True, 3), flag)
            self.assertTrue(got["note"].startswith("disputed: "), got["note"])

    def test_an_ambiguous_row_contradicted_by_its_window_with_an_edge_hole(self):
        d = {**FULL, "dups": 0, "edge_gap_s": 2.0, "counter_gap_s": 2.0, "covered_s": 98.0}
        for flag in FLAGS:
            rec = saved(d, text="Measured: something else.", rows=[row("duplicate deliveries", 12, flag)])
            rec["reconcile"] = {"note": "kept"}
            rec["experiment"] = "kill"
            r = runs.reassess(rec)
            self.assertEqual(len(r["rows"]), 1, flag)
            got = r["rows"][0]
            self.assertEqual((got["provenance"], got["lower_bound"], got["disputed"], got["counted"]),
                             ("ambiguous", None, True, 0), flag)

    def test_an_invalid_row_count_is_disputed(self):
        for v in (1.5, -1, "x", True):
            for flag in FLAGS:
                r = runs.reassess(saved({**FULL, "reordered": 0}, rows=[row(ROWS[0]["name"], v, flag)]))
                self.assertEqual((r["rows"][0]["lower_bound"], r["rows"][0]["disputed"]), (None, True), (v, flag))

    def test_the_verdict_text_disputes_its_row(self):
        r = runs.reassess(saved({**FULL, "reordered": 10}, text=SOME.replace("12 of", "10 of"),
                                rows=[row(ROWS[0]["name"], 12, {"lower_bound": False})]))
        self.assertTrue(r["rows"][0]["disputed"])


class PositiveClaimCoverageTest(unittest.TestCase):
    """#2: an exact positive claim needs exact coverage, and its denominator must match."""

    def test_unclassified_deliveries_leave_an_exact_claim_unsupported(self):
        d = {**FULL, "reordered": 12, "unclassified": 10}
        r = runs.reassess(saved(d, text=SOME, rows=[]))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("only at least 12 is established", r["why"][0])
        # an explicit lower-bound claim is established by the count itself
        at_least = SOME.replace("subscription 12", "subscription at least 12")
        self.assertEqual(runs.reassess(saved(d, text=at_least, rows=[]))["order"], "supported")

    def test_the_denominator_is_checked(self):
        for m in ("999999", "0"):
            r = runs.reassess(saved({**FULL, "reordered": 12}, text=SOME.replace("of 4050", f"of {m}"), rows=[]))
            self.assertEqual(r["order"], "not_supported", m)
            self.assertIn("deliveries", r["why"][0])
        self.assertEqual(runs.reassess(saved({**FULL, "reordered": 12}, text=SOME, rows=[]))["order"], "supported")

    def test_approximate_and_unknown_denominators_are_parsed(self):
        t = SOME.replace("of 4050", "of an unknown number of")
        self.assertEqual(runs.reassess(saved({**FULL, "reordered": 12}, text=t, rows=[]))["order"], "not_supported")
        self.assertEqual(runs.reassess(saved({**FULL, "reordered": 12, "recv": None}, text=t, rows=[]))["order"],
                         "supported")
        t = SOME.replace("of 4050", "of about 4050")
        self.assertEqual(runs.reassess(saved({**FULL, "reordered": 12}, text=t, rows=[]))["order"], "supported")


class UnlocatedTotalTest(unittest.TestCase):
    """#3: a positive total beyond its located parts is a hole for scoped claims too."""

    def test_the_audit_fixture(self):
        d = {**FULL, "span_s": 100.0, "covered_s": 99.0, "counter_gap_s": 1.0, "edge_gap_s": 0.0,
             "between_gap_s": 0.0}
        self.assertEqual(runs.window_completeness(d)["state"], "holes")
        ev = runs.order_evidence(saved(d, text=SCOPED))
        self.assertTrue(ev["inner"])
        r = runs.reassess(saved(d, text=SCOPED, rows=[{**x, "lower_bound": True} for x in ROWS]))
        self.assertEqual(r["order"], "not_supported")

    def test_beside_a_located_edge_hole(self):
        d = {**FULL, "covered_s": 95.0, "counter_gap_s": 5.0, "edge_gap_s": 1.0, "between_gap_s": 0.0}
        r = runs.reassess(saved(d, text=SCOPED, rows=[{**x, "lower_bound": True} for x in ROWS]))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("4.0 s of uncounted time", r["why"][0])


class CatalogGateTest(base.Fixture):
    """#4: a failed, old or incomplete catalog listing never shows the newest ledger to a run."""

    def test_ledger_ok_needs_a_current_complete_listing(self):
        r = self.lab.reading()
        p = r["partitions"][0]
        self.assertTrue(runs.ledger_ok(p, r["t"]))
        self.assertFalse(runs.ledger_ok({**p, "ledger_listed_at": r["t"] - 20}, r["t"]))  # the audit's 20 s
        self.assertFalse(runs.ledger_ok({**p, "ledger_listed_age_s": 20.0}, r["t"]))
        self.assertFalse(runs.ledger_ok({**p, "ledger_listing_error": "no bookie listed"}, r["t"]))
        self.assertFalse(runs.ledger_ok({**p, "ledger_unresolved": 3}, r["t"]))
        self.assertFalse(runs.ledger_ok({k: v for k, v in p.items() if not k.startswith("ledger_list")}, r["t"]))

    def test_open_ensembles_need_it_too(self):
        ok = base.csample(100, [base.cpart(0, t=100)])
        self.assertIsNotNone(runs.open_ensembles(ok, [0], 0))
        for kw in ({"listed_age": 20.0}, {"listing_error": "boom"}, {"unresolved": 1}, {"listed_age": None}):
            self.assertIsNone(runs.open_ensembles(base.csample(100, [base.cpart(0, t=100, **kw)]), [0], 0), kw)
        self.assertIsNone(runs.open_ensembles(base.csample(100, [base.cpart(0, t=100)[:26]]), [0], 0))  # older

    def test_a_guided_bookie_run_refuses_an_old_listing(self):
        self.lab.times["listed"] = -1e9  # listed long before every reading
        rec = self.run_exp("bookie")
        self.assertEqual(rec["state"], "aborted")
        self.assertFalse([p for p, _ in self.lab.calls if p == "/fault"])


class C56bTotalityTest(unittest.TestCase):
    """#6, C56b: unusable coverage is never complete; the rule is total over any JSON value."""

    def test_invalid_coverage_is_unknown_and_named(self):
        for v in (None, "bad", -1, [], {}):
            w = runs.window_completeness({**FULL, "span_wall_s": 100.0, "covered_s": v})
            self.assertEqual(w["state"], "unknown", v)
            self.assertIn("covered_s", " ".join(w["reasons"]))

    def test_totality(self):
        rnd = random.Random(18)
        vals = (None, 0, 1, 0.5, -1, "x", True, [], {}, [1], {"a": 1}, 1e308, float("nan"))
        keys = ("covered_s", "span_wall_s", "span_s", "counter_gap_s", "between_gap_s", "edge_gap_s", "unplaced",
                "clock_step_unattributed_s", "clock_step_intervals", "counter_gaps_n", "reordered",
                "reordered_unread_s", "unclassified", "unclassified_unknown_s", "recv", "dups")
        for _ in range(400):
            d = {k: rnd.choice(vals) for k in keys if rnd.random() < 0.7}
            w = runs.window_completeness(d)
            self.assertIn(w["state"], ("complete", "holes", "unknown"))
            if w["state"] == "complete":
                self.assertTrue(all(runs.num(d.get(k)) is not None for k in ("covered_s",)), d)
            runs.reassess(saved(d, text=SOME, rows=[{**ROWS[0], "value": rnd.choice(vals)}]))
        for x in (None, [], "x", 3):
            self.assertEqual(runs.window_completeness(x)["state"], "unknown")


class OutwardBoundsTest(unittest.TestCase):
    """#7, C52c: bound fields are rounded outward at production."""

    def test_a_stall_before_unknown_work_is_floored(self):
        ser = [lab_point(104.36, acked=0, t_from=100.0, dt=4.36), lab_point(105.36, acked=0, inflight=None)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["lower_bound"]), (4.3, True))

    def test_read_back_spacing_is_ceiled(self):
        for step, want in ((10.4, "10.4"), (10.44, "10.5")):
            s = [fsample(t, {"x": [c for c in (101.0, 101.0 + step) if c <= t]}) for t in range(101, 140)]
            eff = runs.fault_effect(s, ["x"], 100, 140, 100.5)
            self.assertIn(f"at most {want} s apart", eff["assumption"])

    def test_bounds_helpers(self):
        self.assertEqual((runs.floor_t(4.36), runs.ceil_t(4.34), runs.floor_t(2.3), runs.ceil_t(2.3)),
                         (4.3, 4.4, 2.3, 2.3))


class CaptureReagingTest(base.Fixture):
    """#8, C59: recovery evidence is aged from the reading's capture, not its request."""

    def slow_capture(self, give_capture):
        real = self.lab.reading

        def reading():
            if self.lab.t_restore is not None:
                self.clock.sleep(5)  # waiting for the lab's lock, before any observation is taken
            cap = self.clock.mono()
            r = real()
            for c in r["clients"]:
                c["conn_read_at"] = r["t"] - 2  # 2 s old at the capture, 7 s after the request
            if give_capture:
                r["capture_mono"] = cap
            return r
        self.lab.reading = reading

    def test_a_late_capture_is_not_stale(self):
        self.script_broker_loss(self.lab)
        self.slow_capture(True)
        rec = self.run_exp("kill")
        self.assertTrue(rec["recovery"]["verified"], json.dumps(rec["recovery"]["checks"])[:500])
        self.assertLess(rec["recovery"]["evidence_age_s"], 5)
        self.assertFalse(rec["recovery"]["evidence_age_upper_bound"])

    def test_without_a_capture_the_age_is_an_upper_bound(self):
        self.script_broker_loss(self.lab)
        self.slow_capture(False)
        rec = self.run_exp("kill")
        self.assertTrue(rec["recovery"]["evidence_age_upper_bound"])
        self.assertGreaterEqual(rec["recovery"]["evidence_age_s"], 5)
        self.assertFalse(rec["recovery"]["verified"])  # the audit's false failure, here an honest upper bound


if __name__ == "__main__":
    unittest.main()
