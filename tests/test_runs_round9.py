"""Round 9 audit regressions for runs.py: classification coverage (#1, C31), interval endpoints
and clock steps (#3, C33), the slowest send kept nonzero (#7), unknown pending work never a zero
stall (#8), the run store's record shapes (#12), and connection absence over a span (C34)."""

import json
import tempfile
import unittest
from pathlib import Path

from pulsarlab import runs
from tests import test_runs as base

T0 = base.T0


def lab_point(t, *, recv=50, acked=50, inflight=3, unconsumed=0, reordered=0, dups=0, unclassified=0,
              t_from=None, dt=1.0, clock_step_s=None):
    """A series point shaped exactly as the lab's tick_once produces it after round 9 (C13, C31,
    C33): wall endpoints t_from/t_to (t = t_to), dt monotonic, clock_step_s = (t_to - t_from) - dt,
    counts with unclassified (null: coverage unknown) and anomalies_lower_bound."""
    t_from = t - dt if t_from is None else t_from
    counts = {"acked": acked, "errors": 0, "recv": recv, "recv_errors": 0, "ooo": 0, "reordered": reordered,
              "dup_reordered": 0, "dups": dups, "redelivered": 0, "unclassified": unclassified}
    return {"t": t, "t_from": t_from, "t_to": t, "dt": dt,
            "clock_step_s": (t - t_from) - dt if clock_step_s is None else clock_step_s,
            "acked": acked, "recv": recv, "errors": 0, "inflight": inflight, "unconsumed": unconsumed,
            "reordered": reordered, "dups": dups, "counts": counts,
            "anomalies_lower_bound": None if unclassified is None else unclassified > 0,
            "published_at": t + 0.01}


def measure(series, spec="order"):
    """A Measure whose baseline window is (100, 200]."""
    run = runs.Run("20260101-000000-abcd", runs.SPECS[spec], "", {}, 0)
    run.marks.update(baseline=100.0, inject=200.0)
    run.mono.update(baseline=100.0, inject=200.0)
    run.series = series
    return runs.Measure(run)


# ---- #1 / C31 ---------------------------------------------------------------------------------

class ClassificationCoverageTest(unittest.TestCase):
    """#1: deliveries the classifier did not check make the anomaly counts lower bounds."""

    def test_the_audit_reproduction_is_not_none(self):
        # untracked=2 of recv=3, anomaly counters all zero
        d = measure([lab_point(100 + i, recv=3, unclassified=2) for i in range(1, 11)]).summary("baseline")
        self.assertEqual((d["reordered"], d["dups"], d["unclassified"]), (0, 0, 20))
        self.assertTrue(d["anomalies_lower_bound"])

    def test_complete_coverage_is_not_a_lower_bound(self):
        # the whole window (100, 200] counted (C44: uncounted ends would make it a lower bound too)
        d = measure([lab_point(100 + i) for i in range(1, 101)]).summary("baseline")
        self.assertEqual((d["unclassified"], d["unclassified_unknown_s"], d["anomalies_lower_bound"]), (0, 0.0, False))

    def test_unknown_coverage_is_a_lower_bound(self):
        ser = [lab_point(100 + i) for i in range(1, 9)] + [lab_point(109, unclassified=None),
                                                           lab_point(110, unclassified=None)]
        d = measure(ser).summary("baseline")
        self.assertEqual((d["unclassified"], d["unclassified_unknown_s"], d["anomalies_lower_bound"]), (0, 2.0, True))

    def test_a_point_from_before_c31_has_unknown_coverage(self):
        p = lab_point(101)
        del p["counts"]["unclassified"]
        d = runs.coverage([p])
        self.assertEqual((d["unclassified"], d["unclassified_unknown_s"], d["anomalies_lower_bound"]), (None, 1.0, True))

    def test_the_points_own_flag_is_honoured(self):
        p = lab_point(101)
        p["anomalies_lower_bound"] = True
        self.assertTrue(runs.coverage([p])["anomalies_lower_bound"])

    def test_no_deliveries_needs_no_coverage(self):
        self.assertFalse(runs.coverage([lab_point(101, recv=0, unclassified=None)])["anomalies_lower_bound"])


class OrderVerdictCoverageTest(base.Fixture):
    """#1 through the judge: judge_order never concludes "none" without complete classification."""

    def test_untracked_deliveries_make_the_order_run_inconclusive(self):
        self.lab.unclassified = 2
        rec = self.run_exp("order")
        v = rec["verdict"]
        self.assertEqual(v["outcome"], "inconclusive")
        self.assertNotIn("none first delivered", v["text"])
        self.assertIn("deliveries not checked", v["text"])
        got = {m["name"]: m for m in v["measurements"]}
        self.assertGreater(got["deliveries the anomaly classifier did not check"]["value"], 0)
        self.assertIn("at least 0", got["duplicate deliveries"]["note"])
        self.assertTrue(got["duplicate deliveries"]["lower_bound"])  # C38

    def test_unknown_coverage_makes_it_inconclusive(self):
        self.lab.unclassified = None
        v = self.run_exp("order")["verdict"]
        self.assertEqual(v["outcome"], "inconclusive")
        self.assertIn("an unknown number of deliveries not checked", v["text"])

    def test_counted_reordering_is_at_least(self):
        self.lab.unclassified = 1
        self.lab.at(1, lambda: self.lab.traffic.update(ooo=2, reordered=2))
        v = self.run_exp("order")["verdict"]
        self.assertEqual(v["outcome"], "measured")
        self.assertRegex(v["text"], r"at least [0-9]+ of [0-9]+ deliveries were first deliveries")
        self.assertIn("deliveries not checked", v["text"])

    def test_complete_coverage_still_concludes_none(self):
        v = self.run_exp("order")["verdict"]
        self.assertIn("none first delivered after a later message", v["text"])


# ---- #3 / C33 ---------------------------------------------------------------------------------

class IntervalEndpointsTest(unittest.TestCase):
    """#3: the interval is the point's own t_from / t_to, never t - dt mixed across clocks."""

    def test_the_audit_reproduction(self):
        p = {"t": 110, "t_from": 100, "t_to": 110, "dt": 1, "counts": {"acked": 9}, "clock_step_s": 9}
        self.assertEqual(runs.span_of(p), (100, 110))
        self.assertEqual(runs.series_window([p], 109, 110), [])
        self.assertIsNone(runs.total(runs.series_window([p], 50, 200), "acked"))

    def test_a_stepped_point_inside_a_window_counts_nothing(self):
        p = lab_point(110, t_from=100)  # clock_step_s worked out as 9
        self.assertTrue(runs.stepped(p))
        self.assertFalse(runs.known(p))
        self.assertIsNone(runs.total([p], "acked"))

    def test_the_step_is_recomputed_when_the_point_does_not_say(self):
        p = lab_point(110, t_from=100)
        p["clock_step_s"] = 0.0  # claims no step; its own endpoints say otherwise
        self.assertTrue(runs.stepped(p))
        q = lab_point(110, t_from=100)
        del q["clock_step_s"]
        self.assertTrue(runs.stepped(q))

    def test_an_unusable_step_is_not_attributed(self):
        p = lab_point(110)
        p["t_from"] = None
        p["clock_step_s"] = None
        self.assertTrue(runs.stepped(p))

    def test_small_jitter_is_attributed(self):
        p = lab_point(110, t_from=109.2)  # 0.2 s step: within STEP_POINT_S
        self.assertFalse(runs.stepped(p))
        self.assertEqual(runs.total([p], "acked"), 50)

    def test_an_older_point_falls_back_to_t_minus_dt(self):
        p = {"t": 110, "dt": 2, "counts": {"acked": 3}}
        self.assertEqual(runs.span_of(p), (108, 110))
        self.assertFalse(runs.stepped(p))

    def test_a_backward_step_breaks_a_stall_and_is_reported(self):
        # zero acks with sends pending; the middle interval saw the wall clock go back 0.9 s, so its
        # endpoints touch its neighbours' but its counts belong to no window
        ser = [lab_point(101, acked=0), lab_point(102, acked=0), lab_point(102.1, acked=0, t_from=102),
               lab_point(103.1, acked=0, t_from=102.1), lab_point(104.1, acked=0, t_from=103.1)]
        self.assertTrue(runs.stepped(ser[2]))
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual(st["s"], 2.0)
        d = measure(ser).summary("baseline")
        self.assertEqual((d["clock_step_intervals"], d["clock_step_unattributed_s"]), (1, 1.0))
        self.assertEqual(d["acked"], 0)
        self.assertEqual(d["covered_s"], 4.0)

    def test_touching_uses_the_endpoints(self):
        a, b = lab_point(101), lab_point(102.6, t_from=101, dt=1.6)
        self.assertTrue(runs.touches(a, b))
        self.assertEqual(runs.counter_gaps([a, b]), [])

    def test_instants_skip_stepped_points(self):
        self.assertEqual(runs.instants([lab_point(150, t_from=140)], 100, 200), [])


# ---- #7 ---------------------------------------------------------------------------------------

class SlowestSendTest(unittest.TestCase):
    """#7: the slowest acknowledged send is never rounded to 0."""

    def test_the_audit_reproduction(self):
        r = runs.Reservoir()
        r.add(0.04, 101)
        self.assertEqual(r.view()["max"], 0.04)
        self.assertEqual(r.view(100, 102)["max"], 0.04)
        self.assertEqual(r.view()["p50"], 0.04)

    def test_larger_values_keep_one_decimal(self):
        r = runs.Reservoir()
        r.add(12.345, 101)
        self.assertEqual(r.view()["max"], 12.3)

    def test_no_round_on_a_measured_value_remains(self):
        src = Path(runs.__file__).read_text()
        # the only two: a count rebuilt from rates (C13, marked approximate) and a bound's own text
        self.assertEqual(src.count("round("), 2)

    def test_short_spans_and_stalls_stay_nonzero(self):
        self.assertEqual(runs.covered([lab_point(101, dt=0.04, t_from=100.96)]), 0.04)
        self.assertEqual(runs.fs(0.04), "0.04 s")


# ---- #8 ---------------------------------------------------------------------------------------

class UnknownWorkTest(unittest.TestCase):
    """#8: a zero count whose pending work is not known is an evidence gap, never "no stall"."""

    def test_the_audit_reproduction(self):
        ser = [lab_point(100 + i, recv=0, unconsumed=None) for i in range(1, 6)]
        st = runs.stall_runs(ser, "recv", runs.unconsumed)
        self.assertIsNone(st["s"])
        self.assertFalse(st["lower_bound"])  # C36: a lower bound only of an established stall
        self.assertEqual(st["unknown_s"], 5.0)
        self.assertIsNone(st["tail_s"])
        self.assertIsNone(st["ongoing"])

    def test_through_the_summary(self):
        d = measure([lab_point(100 + i, recv=0, unconsumed=None) for i in range(1, 6)]).summary("baseline")
        self.assertIsNone(d["consume_stall_s"])
        self.assertFalse(d["consume_stall_lower_bound"])  # C36: no stall established, s null instead
        self.assertEqual(d["consume_stall_unknown_s"], 5.0)
        items = {m["name"]: m for m in runs.traffic_items(d, "baseline")}
        self.assertIn("not known: 5.0 s counted nothing", items["longest consume stall (baseline: backlog, nothing received)"]["note"])

    def test_a_partly_established_stall_is_a_lower_bound(self):
        ser = ([lab_point(100 + i, recv=0, unconsumed=7) for i in range(1, 4)]
               + [lab_point(104, recv=0, unconsumed=None), lab_point(105, recv=0, unconsumed=None)])
        st = runs.stall_runs(ser, "recv", runs.unconsumed)
        self.assertEqual((st["s"], st["lower_bound"], st["unknown_s"]), (3.0, True, 2.0))
        self.assertIsNone(st["ongoing"])  # unknown work right after it: whether it went on is not known
        self.assertIsNone(st["tail_s"])
        self.assertIn("at least 3.0 s", runs.stall_bound(st["s"], st["lower_bound"], st["unknown_s"]))

    def test_known_work_after_an_unknown_stretch_ends_the_doubt(self):
        ser = ([lab_point(101, recv=0, unconsumed=7), lab_point(102, recv=0, unconsumed=None),
                lab_point(103, recv=5, unconsumed=0)])
        st = runs.stall_runs(ser, "recv", runs.unconsumed)
        self.assertEqual((st["s"], st["ongoing"], st["tail_s"], st["lower_bound"]), (1.0, False, 0.0, True))

    def test_fully_known_work_is_exact(self):
        ser = [lab_point(100 + i, recv=0, unconsumed=0) for i in range(1, 4)]
        st = runs.stall_runs(ser, "recv", runs.unconsumed)
        self.assertEqual((st["s"], st["lower_bound"], st["unknown_s"]), (0.0, False, 0.0))

    def test_the_publish_predicate_is_tri_state(self):
        self.assertIs(runs.pending(lab_point(101, inflight=0)), False)
        self.assertIs(runs.pending(lab_point(101, inflight=2)), True)
        p = lab_point(101, inflight=None)
        p["inflight"] = None
        self.assertIsNone(runs.pending(p))
        q = lab_point(101, inflight=0)
        del q["counts"]["errors"]
        self.assertIsNone(runs.pending(q))
        self.assertIsNone(runs.in_flight(p))


# ---- #12 --------------------------------------------------------------------------------------

class RunStoreShapeTest(unittest.TestCase):
    """#12: a saved file that is valid JSON but not a run record is kept, reported, and never stops
    the lab starting."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.root = Path(self.dir.name)

    def tearDown(self):
        self.dir.cleanup()

    def write(self, rid, body):
        (self.root / f"{rid}.json").write_text(body)

    def test_the_audit_reproduction(self):
        self.write("20260101-000000-aaaa", "null")
        self.write("20260101-000000-bbbb", "[1, 2]")
        self.write("20260101-000000-cccc", json.dumps({"id": "20260101-000000-cccc", "state": "running",
                                                       "phases": [None]}))
        self.write("20260101-000000-dddd", json.dumps({"id": "20260101-000000-dddd", "state": "done",
                                                       "prediction": 7}))
        self.write("20260101-000000-eeee", json.dumps({"id": "someone-else", "state": "done"}))
        good = {"id": "20260101-000000-ffff", "experiment": "kill", "state": "done", "verdict": None}
        self.write("20260101-000000-ffff", json.dumps(good))
        clock = base.FakeClock()
        runner = runs.Runner(base.FakeLab(clock), runs.Store(self.dir.name), clock=clock)  # does not raise
        got = {s["id"]: s for s in runner.summaries()}
        self.assertEqual(got["20260101-000000-ffff"]["state"], "done")
        for rid in ("aaaa", "bbbb", "cccc", "dddd", "eeee"):
            s = got[f"20260101-000000-{rid}"]
            self.assertEqual(s["state"], "unreadable")
            self.assertIn("not a run record", s["error"])
            self.assertTrue((self.root / f"20260101-000000-{rid}.json").exists())  # kept
        self.assertEqual(len(runner.store.status()["bad_files"]), 5)
        self.assertIsNone(runner.get("20260101-000000-aaaa"))
        self.assertIsNone(runner.get("20260101-000000-cccc"))
        # the malformed "running" record was not rewritten
        self.assertEqual(json.loads((self.root / "20260101-000000-cccc.json").read_text())["state"], "running")

    def test_a_record_problem_names_the_field(self):
        self.assertIn("verdict text", runs.record_problem({"id": "x", "state": "done", "verdict": {"text": 3}}, "x"))
        self.assertIn("started", runs.record_problem({"id": "x", "state": "done", "started": True}, "x"))
        self.assertEqual(runs.record_problem({"id": "x", "state": "done", "started": 1.5}, "x"), "")

    def test_a_record_repaired_on_disk_is_read_again(self):
        st = runs.Store(self.dir.name)
        self.write("20260101-000000-aaaa", "null")
        self.assertIsNone(st.load("20260101-000000-aaaa"))
        self.assertIn("20260101-000000-aaaa.json", st.status()["bad_files"])
        self.write("20260101-000000-aaaa", json.dumps({"id": "20260101-000000-aaaa", "state": "done"}))
        self.assertEqual(st.load("20260101-000000-aaaa")["state"], "done")
        self.assertEqual(st.status()["bad_files"], {})


# ---- C34 --------------------------------------------------------------------------------------

class ConnectionSpanTest(unittest.TestCase):
    """C34 sweep: a registration's connected false is kept with the span of the lists read, and
    nothing in runs takes it as disconnection."""

    def test_compact_keeps_the_span(self):
        r = base.FakeLab(base.FakeClock()).reading()
        r["zk"]["regs"] = {"broker-1": {"connected": False, "bundles": [], "sid": "0x1", "conns_from": 99.0,
                                        "conns_to": 100.5}}
        r["zk"].update(conns_from=99.0, conns_to=100.5)
        s = runs.compact(r, "observe")
        self.assertEqual(s["zk"]["regs"]["broker-1"]["conns_from"], 99.0)
        self.assertEqual((s["zk"]["conns_from"], s["zk"]["conns_to"]), (99.0, 100.5))

    def test_no_consumer_reads_connected_false(self):
        src = Path(runs.__file__).read_text()
        self.assertNotIn('["connected"] is False', src)
        self.assertNotIn('get("connected") is False', src)
        self.assertNotIn('get("connected") is not True', src)


if __name__ == "__main__":
    unittest.main()
