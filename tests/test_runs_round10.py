"""Round 10 audit regressions for runs.py: unknown receive intervals in classification coverage
(#1, C31), grace-excluded older-ledger acks kept and named (#5), unknown counters qualify stalls
(#8, C36), the runner's delivery cursor (#10, C35), strict and shaped run records (#12), and pruning
that never deletes a malformed file (#13)."""

import json
import tempfile
import unittest
from pathlib import Path

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round9 import lab_point, measure

T0 = base.T0


def gap_point(t, dt=1.0):
    """A counter-gap point shaped exactly as the lab's rates() makes it when a counter went
    backwards: every rate and count null, `gap` saying why, coverage unknown."""
    p = lab_point(t, dt=dt)
    for k in runs.COUNTER_KEYS:
        p[k] = None
    p["counts"] = dict.fromkeys(p["counts"])
    p.update(gap="a counter went backwards: no rates this second; the baseline restarts",
             anomalies_lower_bound=None)
    return p


# ---- #1 / C31 ---------------------------------------------------------------------------------

class UnknownReceiveCoverageTest(unittest.TestCase):
    """#1: an interval whose receive count is unknown is counted as unknown coverage before any
    filtering, so the window is never described as completely classified."""

    def audit_series(self):
        # a 100-second window, 99 counted seconds of 50 deliveries, one counter-gap interval
        return [lab_point(100 + i) for i in range(1, 50)] + [gap_point(150)] + \
               [lab_point(100 + i) for i in range(51, 101)]

    def test_the_audit_reproduction(self):
        d = measure(self.audit_series()).summary("baseline")
        self.assertEqual(d["covered_s"], 99.0)
        self.assertEqual(d["unclassified_unknown_s"], 1.0)
        self.assertTrue(d["anomalies_lower_bound"])
        self.assertEqual(d["reordered_unread_s"], 1.0)

    def test_a_stepped_interval_is_unknown_coverage_too(self):
        ser = [lab_point(100 + i) for i in range(1, 10)] + [lab_point(111, t_from=109, dt=1.0)]
        self.assertTrue(runs.stepped(ser[-1]))
        d = runs.coverage(ser)
        self.assertEqual(d["unclassified_unknown_s"], 1.0)
        self.assertTrue(d["anomalies_lower_bound"])

    def test_the_order_judge_does_not_conclude_none(self):
        m = measure(self.audit_series())
        m.summary = lambda name, cut=True, _s=m.summary: _s("baseline")  # judge the baseline window
        outcome, text, items = runs.judge_order(m)
        self.assertEqual(outcome, "inconclusive")
        self.assertNotIn("none first delivered after a later message", text)
        got = {x["name"]: x for x in items}
        self.assertEqual(got["seconds whose order counters were not read"]["value"], 1.0)

    def test_uncounted_time_blocks_none_too(self):
        # every interval classified, but 5 s between two intervals nobody counted
        ser = [lab_point(100 + i) for i in range(1, 50)] + [lab_point(100 + i) for i in range(55, 101)]
        m = measure(ser)
        d = m.summary("baseline")
        # round 13 (C42): uncounted time makes the anomaly totals lower bounds too
        self.assertTrue(d["anomalies_lower_bound"])
        self.assertEqual(d["counter_gap_s"], 5.0)
        m.summary = lambda name, cut=True, _s=m.summary: _s("baseline")
        outcome, text, _ = runs.judge_order(m)
        self.assertEqual(outcome, "inconclusive")
        self.assertIn("no interval counted", text)

    def test_complete_classification_still_concludes_none(self):
        m = measure([lab_point(100 + i) for i in range(1, 101)])
        m.summary = lambda name, cut=True, _s=m.summary: _s("baseline")
        outcome, text, _ = runs.judge_order(m)
        self.assertEqual(outcome, "measured")
        self.assertIn("none first delivered after a later message", text)


# ---- #5 ---------------------------------------------------------------------------------------

class GraceAckTest(base.Fixture):
    """#5: an ack on an older ledger within the grace is kept apart, counted and timed, and the text
    never says none arrived."""

    def test_the_audit_reproduction(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks.update(baseline=100.0)
        self.runner.current = run
        self.runner.on_ack(101.0, 0, 11, 5.0)
        self.runner.on_ack(101.5, 0, 10, 5.0)  # older ledger, 0.5 s later: within the 1 s grace
        self.assertEqual(dict(run.stale_acks), {})
        self.assertEqual(dict(run.grace_acks), {0: 1})
        self.assertEqual(run.grace_times, {0: [101.5]})
        rec = self.runner._record(run)
        self.assertEqual(rec["stale_acks_in_grace"], {"0": {"n": 1, "times": [101.5]}})
        m = runs.Measure(run)
        self.assertEqual(m.grace_acks(100, 102), {"0": 1})
        text = runs.stale_phrase(m, m.stale_acks(100, 102), {"acked": 2, "approx": False}, m.grace_acks(100, 102))
        self.assertNotIn("no acknowledgement arrived on an older ledger after a newer one", text)
        self.assertIn("1 acknowledgements on an older ledger did arrive within 1 s", text)
        self.assertIn("callback timing", text)

    def test_a_late_older_ledger_ack_is_still_stale(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks.update(baseline=100.0)
        self.runner.current = run
        self.runner.on_ack(101.0, 0, 11, 5.0)
        self.runner.on_ack(103.0, 0, 10, 5.0)
        self.assertEqual(dict(run.stale_acks), {0: 1})
        self.assertEqual(dict(run.grace_acks), {})



class GraceFencingTest(base.Fixture):
    """#5 through the isolation judge: fencing text qualifies itself by the excluded acks."""

    def test_the_fencing_text_names_the_excluded_acks(self):
        base.IsolationRunTest.script(self)  # the isolation story whose fencing evidence is complete
        seen = []
        self.lab.at(32, lambda: (seen.append(self.clock.t), self.lab.extra_acks.append((self.clock.t, 0, 10))))
        rec = self.run_exp("isolation")
        text = rec["verdict"]["text"]
        self.assertEqual(rec["stale_acks"], {})
        self.assertEqual(rec["stale_acks_in_grace"], {"0": {"n": 1, "times": seen}})
        self.assertIn("Fencing evidence", text)
        self.assertNotIn("no acknowledgement on an older ledger arrived after a newer one in the window", text)
        self.assertIn("That evidence excludes what the grace kept apart: 1 acknowledgements on an older ledger "
                      "did arrive within 1 s", text)
        got = {m["name"]: m["value"] for m in rec["verdict"]["measurements"]}
        self.assertEqual(got["acks on an older ledger within the 1 s grace (per partition)"], {"0": 1})


# ---- #8 / C36 ---------------------------------------------------------------------------------

class UnknownCounterStallTest(unittest.TestCase):
    """#8, C36: an interval whose counter is unknown qualifies the stall like unknown work."""

    def test_the_audit_reproduction(self):
        mid = lab_point(102, acked=0)
        mid["counts"]["acked"] = None
        mid["acked"] = None
        ser = [lab_point(101, acked=0), mid, lab_point(103, acked=0)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["lower_bound"], st["unknown_s"], st["counter_unknown_s"]), (1.0, True, 0.0, 1.0))

    def test_no_stall_established_with_an_unknown_counter_is_not_zero(self):
        ser = [lab_point(101), gap_point(102), lab_point(103)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertIsNone(st["s"])
        self.assertFalse(st["lower_bound"])
        self.assertEqual(st["counter_unknown_s"], 1.0)

    def test_uncounted_time_between_intervals_is_an_unknown_counter(self):
        ser = [lab_point(101, acked=0), lab_point(105, acked=0)]  # 3 s that no interval covers
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["lower_bound"], st["counter_unknown_s"]), (1.0, True, 3.0))

    def test_a_trailing_unknown_counter_makes_ongoing_and_tail_unknown(self):
        ser = [lab_point(101, acked=0), lab_point(102, acked=0), gap_point(103)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["ongoing"], st["tail_s"]), (2.0, None, None))

    def test_flow_after_the_gap_settles_ongoing(self):
        ser = [lab_point(101, acked=0), gap_point(102), lab_point(103)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["ongoing"], st["tail_s"], st["lower_bound"]), (1.0, False, 0.0, True))

    def test_fully_counted_is_exact(self):
        st = runs.stall_runs([lab_point(101, acked=0), lab_point(102, acked=0), lab_point(103)],
                             "acked", runs.pending)
        self.assertEqual((st["s"], st["lower_bound"], st["counter_unknown_s"]), (2.0, False, 0.0))

    def test_through_the_summary_and_the_words(self):
        mid = gap_point(102)
        d = measure([lab_point(101, acked=0), mid, lab_point(103, acked=0)]).summary("baseline")
        self.assertEqual((d["publish_stall_s"], d["publish_stall_lower_bound"], d["publish_stall_counter_unknown_s"]),
                         (1.0, True, 1.0))
        self.assertIn("at least 1.0 s", runs.stall_phrase(d))
        self.assertIn("whose counter was not counted", runs.stall_phrase(d))
        items = {m["name"]: m for m in runs.traffic_items(d, "baseline")}
        self.assertIn("a lower bound", items["longest publish stall (baseline: sends pending, none acknowledged)"]["note"])


# ---- #10 / C35 --------------------------------------------------------------------------------

def cursor_point(t, seq, inc="inc-a", **kw):
    """A series point shaped as the lab produces it after C35: its incarnation and seq."""
    return {**lab_point(t, **kw), "inc": inc, "seq": seq}


class DeliveryCursorTest(unittest.TestCase):
    """#10: the runner takes points by (inc, seq), never by wall time."""

    def test_a_backward_wall_step_does_not_hide_points(self):
        got, cur, bad = runs.take_series([cursor_point(1000, 1), cursor_point(1001, 2)], runs.NO_CURSOR)
        self.assertEqual((len(got), cur, bad), (2, ("inc-a", 2), 0))
        # the wall clock went back 100 s: the step-bearing point and the next ones still arrive
        stepped = cursor_point(901.5, 3, t_from=1001, dt=1.0)
        more, cur, _ = runs.take_series([stepped, cursor_point(902.5, 4, t_from=901.5)], cur)
        self.assertEqual([p["seq"] for p in more], [3, 4])
        self.assertTrue(runs.stepped(more[0]))
        self.assertEqual(cur, ("inc-a", 4))

    def test_repeats_are_skipped_and_a_new_incarnation_is_new(self):
        pts = [cursor_point(100, 1), cursor_point(101, 2)]
        got, cur, _ = runs.take_series(pts, ("inc-a", 1))
        self.assertEqual([p["seq"] for p in got], [2])
        got, cur, _ = runs.take_series([cursor_point(50, 1, inc="inc-b")], cur)
        self.assertEqual((len(got), cur), (1, ("inc-b", 1)))

    def test_a_point_without_a_cursor_is_dropped_and_counted(self):
        got, cur, bad = runs.take_series([lab_point(100), cursor_point(101, 7)], runs.NO_CURSOR)
        self.assertEqual(([p["seq"] for p in got], cur, bad), ([7], ("inc-a", 7), 1))


class RunnerCursorTest(base.Fixture):
    """#10 through the runner: after a backward wall step the run still gets every point."""

    def test_the_runner_passes_the_cursor_and_keeps_stepped_points(self):
        asked = []
        orig = self.lab.series_after

        def spy(cursor):
            asked.append(cursor)
            return orig(cursor)
        self.lab.series_after = spy
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        self.runner.tick(run)
        n0 = len(run.series)
        self.assertGreater(n0, 0)
        # the lab's next point is measured at a wall time 50 s before the previous one
        self.lab.series.append(self.lab.point(run.series[-1]["t"] - 50))
        self.runner.tick(run)
        self.assertTrue(all(isinstance(c, tuple) for c in asked))
        self.assertEqual(asked[0], runs.NO_CURSOR)
        self.assertEqual(len(run.series), len({p["seq"] for p in run.series}))
        self.assertTrue(any(p["t"] < run.series[n0 - 1]["t"] for p in run.series[n0:]))
        self.assertEqual(run.series_cursor, (self.lab.inc, self.lab.seq))
        self.assertEqual(run.dropped["series cursor resets"], 0)  # the first reply's reset is no loss

    def test_a_reset_against_a_known_incarnation_is_counted(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        self.runner.tick(run)
        self.lab.inc = "lab-inc-2"  # the lab's count restarted
        self.lab.series.append(self.lab.point(run.series[-1]["t"] + 1))
        n = len(run.series)
        self.runner.tick(run)
        self.assertEqual(run.dropped["series cursor resets"], 1)
        self.assertEqual(run.series_cursor[0], "lab-inc-2")
        self.assertGreater(len(run.series), n)


# ---- #12 / #13 --------------------------------------------------------------------------------

class StoreStrictTest(unittest.TestCase):
    """#12: strict JSON, nested shapes the summaries and the page's renderers read; #13: prune never
    deletes a malformed file."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.root = Path(self.dir.name)

    def tearDown(self):
        self.dir.cleanup()

    def write(self, rid, rec):
        body = rec if isinstance(rec, str) else json.dumps(rec)
        (self.root / f"{rid}.json").write_text(body)

    def rec(self, rid, **kw):
        return {"id": rid, "experiment": "kill", "state": "done", "started": 100.0, **kw}

    def test_the_audit_reproductions(self):
        st = runs.Store(self.dir.name)
        self.write("20260101-000000-aaaa", '{"id": "20260101-000000-aaaa", "state": "done", "started": NaN}')
        self.write("20260101-000000-bbbb", self.rec("20260101-000000-bbbb", records={"records": 5}))
        self.write("20260101-000000-cccc", self.rec("20260101-000000-cccc",
                                                     verdict={"outcome": "measured", "text": "x",
                                                              "measurements": [None]}))
        for rid, why in (("aaaa", "NaN is not valid JSON"), ("bbbb", "records.records is a int"),
                         ("cccc", "verdict.measurements[0] is missing or null")):
            self.assertIsNone(st.load(f"20260101-000000-{rid}"))
            self.assertIn(why, st.status()["bad_files"][f"20260101-000000-{rid}.json"])
        got = {s["id"]: s for s in st.summaries()}
        self.assertTrue(all(s["state"] == "unreadable" for s in got.values()))

    def test_nested_shapes_the_renderers_read(self):
        for kw, where in ((dict(measurements={"during": [1]}), "measurements['during']"),
                          (dict(recovery={"checks": [3]}), "recovery.checks[0]"),
                          (dict(probes=[{"owned": "x"}]), "probes[0].owned"),
                          (dict(fault_commands={"ended": [{"commands": [None]}]}), "fault_commands.ended[0]"),
                          (dict(reconcile={"window": []}), "reconcile.window"),
                          (dict(actions=[{"commands": "rm"}]), "actions[0].commands")):
            self.assertIn(where, runs.record_problem(self.rec("x", **kw), "x"))

    def test_a_real_record_passes(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            rec = f.run_exp("kill")
            saved = runs.strict_json((Path(f.dir.name) / f"{rec['id']}.json").read_text())
            self.assertEqual(runs.record_problem(saved, rec["id"]), "")
        finally:
            f.tearDown()

    def test_saving_a_non_finite_number_fails_and_says_so(self):
        st = runs.Store(self.dir.name)
        why = st.save(self.rec("20260101-000000-aaaa", started=float("nan")))
        self.assertIn("ValueError", why)
        self.assertFalse((self.root / "20260101-000000-aaaa.json").exists())

    def test_prune_keeps_malformed_files(self):
        st = runs.Store(self.dir.name, cap=1)
        self.write("20260101-000000-aaaa", "null")  # oldest, malformed
        self.write("20260101-000000-bbbb", self.rec("20260101-000000-bbbb"))
        self.write("20260101-000000-cccc", self.rec("20260101-000000-cccc"))
        st.prune()
        self.assertTrue((self.root / "20260101-000000-aaaa.json").exists())
        self.assertFalse((self.root / "20260101-000000-bbbb.json").exists())
        self.assertTrue((self.root / "20260101-000000-cccc.json").exists())
        got = {s["id"]: s["state"] for s in st.summaries()}
        self.assertEqual(got, {"20260101-000000-cccc": "done", "20260101-000000-aaaa": "unreadable"})

    def test_a_malformed_file_beyond_retention_is_still_reported(self):
        st = runs.Store(self.dir.name, cap=1)
        self.write("20260101-000000-aaaa", "[1]")
        self.write("20260101-000000-bbbb", self.rec("20260101-000000-bbbb"))
        got = {s["id"]: s["state"] for s in st.summaries()}
        self.assertEqual(got["20260101-000000-aaaa"], "unreadable")


if __name__ == "__main__":
    unittest.main()
