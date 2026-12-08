"""Round 14 audit regressions for runs.py: uncovered window ends are holes (#1, C44), the scale
judge counts unloads from structured action events with both historical texts still read (#5,
C46), and runs.window_holes agrees with the page's winHoles on the shared C42 table
(tests/c42_cases.json, also run by the page's tests)."""

import json
import unittest
from pathlib import Path

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round5 import IdentityTest
from tests.test_runs_round9 import lab_point, measure
from tests.test_runs_round13 import order_measure

C42_CASES = json.loads((Path(__file__).parent / "c42_cases.json").read_text())


def judged(series):
    out, text, items = runs.judge_order(order_measure(series))
    return out, text, {i["name"]: i for i in items}


# ---- #1 / C44 ---------------------------------------------------------------------------------

class WindowEndsTest(unittest.TestCase):
    """#1: the time between the window's start and its first counted interval, and between its last
    counted interval and its end, is uncounted time like a gap between intervals."""

    def test_the_audit_reproduction(self):
        # window 100-200 (measure's baseline), complete intervals covering only 119-200
        ser = [lab_point(t) for t in range(120, 201)]
        d = measure(ser).summary("baseline")
        self.assertEqual((d["covered_s"], d["recv"], d["reordered"]), (81.0, 4050, 0))
        self.assertEqual((d["counter_gap_s"], d["between_gap_s"], d["edge_gap_s"]), (19.0, 0.0, 19.0))
        self.assertEqual((d["edge_gaps"], d["counter_gaps"], d["counter_gaps_n"]), ([[100.0, 119.0]],) * 2 + (1,))
        self.assertTrue(d["anomalies_lower_bound"])
        self.assertEqual(runs.window_holes(d), ["19.0 s at the window's ends, before its first or after its last "
                                                "counted interval"])
        out, text, items = judged(ser)
        self.assertEqual(out, "measured")
        self.assertNotIn("Measured: 4050 messages", text)  # the audit's whole-window "none"
        self.assertIn("Measured: in the counted intervals (81.0 s of the window's 100.0 s), 4050 messages", text)
        self.assertIn("the window's ends are not covered by this", text)
        dup = items["duplicate deliveries"]
        self.assertEqual((dup["value"], dup["lower_bound"], dup["unchecked"]), (0, True, None))
        self.assertIn("at least 0: deliveries in 19.0 s at the window's ends", dup["note"])
        unc = items["uncounted time in the window (during: between counter intervals and at its ends)"]
        self.assertEqual(unc["value"], 19.0)
        self.assertIn("0.0 s between counter intervals, 19.0 s at the window's ends", unc["note"])

    def test_the_tail_end(self):
        d = measure([lab_point(t) for t in range(101, 181)]).summary("baseline")
        self.assertEqual((d["edge_gaps"], d["edge_gap_s"], d["counter_gap_s"]), ([[180.0, 200.0]], 20.0, 20.0))
        self.assertTrue(d["anomalies_lower_bound"])

    def test_an_interval_straddling_the_start_is_uncounted_there(self):
        straddle = lab_point(100.5)  # 99.5-100.5: its counts belong to neither side
        ser = [straddle] + [lab_point(t + 0.5) for t in range(101, 200)]
        d = measure(ser).summary("baseline")
        self.assertEqual(d["edge"]["seconds"], 1)  # the start's straddler
        self.assertEqual(d["edge_gaps"], [[100.0, 100.5], [199.5, 200.0]])
        self.assertEqual(d["edge_gap_s"], 1.0)

    def test_nothing_counted_is_all_uncounted(self):
        d = measure([]).summary("baseline")
        self.assertEqual((d["edge_gaps"], d["counter_gap_s"], d["recv"]), ([[100.0, 200.0]], 100.0, None))

    def test_full_coverage_is_still_exact(self):
        ser = [lab_point(t) for t in range(101, 201)]
        d = measure(ser).summary("baseline")
        self.assertEqual((d["edge_gaps"], d["edge_gap_s"], d["counter_gap_s"]), ([], 0.0, 0.0))
        self.assertFalse(d["anomalies_lower_bound"])
        self.assertFalse(d["anomalies_flagged"])
        out, text, items = judged(ser)
        self.assertEqual(out, "measured")
        self.assertIn("Measured: 5000 messages with a Shared subscription, none first delivered", text)
        self.assertEqual(items["duplicate deliveries"]["lower_bound"], False)

    def test_an_inner_gap_with_uncounted_ends_stays_inconclusive_and_scoped(self):
        ser = [lab_point(t) for t in range(120, 150)] + [lab_point(t) for t in range(151, 201)]
        d = measure(ser).summary("baseline")
        self.assertEqual((d["between_gap_s"], d["edge_gap_s"], d["counter_gap_s"]), (1.0, 19.0, 20.0))
        out, text, _ = judged(ser)
        self.assertEqual(out, "inconclusive")
        self.assertIn("in the counted intervals (80.0 s of the window's 100.0 s)", text)
        self.assertIn("1.0 s between counter intervals that no interval counted and 19.0 s at the window's ends",
                      text)

    def test_a_point_flag_beside_uncounted_ends_still_blocks_none(self):
        ser = [lab_point(t) for t in range(120, 201)]
        ser[5]["anomalies_lower_bound"] = True
        out, text, _ = judged(ser)
        self.assertEqual(out, "inconclusive")
        self.assertIn("marked some of them as not fully checked", text)

    def test_too_few_with_uncounted_ends_says_its_scope(self):
        out, text, _ = judged([lab_point(t, recv=1) for t in range(120, 201)])
        self.assertEqual(out, "inconclusive")
        self.assertIn("only 81 messages arrived in the counted intervals (81.0 s of the window's 100.0 s)", text)

    def test_an_older_record_counts_between_only(self):
        self.assertEqual(runs.window_holes({"counter_gap_s": 3.0, "counter_gaps_n": 1}),
                         ["3.0 s between counter intervals that no interval counted"])
        self.assertIn("not included (an older record)", runs.uncounted_note({"counter_gap_s": 3.0,
                                                                            "counter_gaps_n": 1}))


# ---- C42 parity -------------------------------------------------------------------------------

class SharedHoleCasesTest(unittest.TestCase):
    """tests/c42_cases.json: a window summary -> whether it has holes; the page's winHoles is tested
    against the same table."""

    def test_the_shared_cases(self):
        self.assertGreater(len(C42_CASES), 15)
        for c in C42_CASES:
            with self.subTest(c["name"]):
                self.assertEqual(bool(runs.window_holes(c["window"])), c["holes"], runs.window_holes(c["window"]))

    def test_a_null_gap_without_a_count_is_a_hole(self):
        self.assertEqual(runs.window_holes({"counter_gap_s": None}),
                         ["uncounted time between counter intervals, of a length not known"])
        d = {"counter_gap_s": None, "unclassified": 0, "unclassified_unknown_s": 0.0}
        self.assertTrue(runs.window_holes(d))

    def test_a_summary_never_contradicts_the_table_rule(self):
        # every summary runs makes: anomalies_lower_bound covers its holes
        for ser in ([], [lab_point(t) for t in range(101, 201)], [lab_point(t) for t in range(120, 201)],
                    [lab_point(101), {"t": 105.0}, lab_point(110)]):
            d = measure(ser).summary("baseline")
            if runs.window_holes(d):
                self.assertTrue(d["anomalies_lower_bound"])


# ---- #5 / C46 ---------------------------------------------------------------------------------

def act(accepted, status, scope="namespace", target="pulsar-lab/lab", kind="unload"):
    return {"kind": kind, "scope": scope, "target": target, "accepted": accepted, "status": status}


class UnloadEventTest(unittest.TestCase):
    """#5: an unload is counted from the event's structured action (C46); older records by either
    historical text."""

    def test_structured_actions(self):
        self.assertEqual(runs.unload_action({"msg": "x", "action": act(True, 204)}),
                         {"scope": "namespace", "target": "pulsar-lab/lab", "accepted": True, "status": 204,
                          "from": "action"})
        self.assertIs(runs.unload_action({"msg": "x", "action": act(False, 403)})["accepted"], False)
        self.assertIsNone(runs.unload_action({"msg": "x", "action": act(None, None)})["accepted"])
        self.assertEqual(runs.unload_action({"msg": "x", "action": act(True, 204, "partition", 2)})["target"], 2)

    def test_an_action_of_another_kind_is_no_unload_whatever_its_text(self):
        e = {"msg": "unloaded namespace pulsar-lab/lab", "action": act(True, 204, "topic", None, "add_partition")}
        self.assertIsNone(runs.unload_action(e))
        self.assertIsNone(runs.unload_action({"msg": "unloaded namespace x", "action": "unload"}))

    def test_both_historical_texts(self):
        for msg in ("unloaded namespace pulsar-lab/lab: every bundle gets reassigned",
                    "unloaded partition 2: its topic is closed and reloaded",
                    "unload of namespace pulsar-lab/lab accepted by the admin API (HTTP 204); whether its bundles "
                    "were released and who owns them now is shown only from the lab's later ownership readings",
                    "unload of partition 1 accepted by the admin API (HTTP 204); whether its topic was closed"):
            with self.subTest(msg):
                u = runs.unload_action({"msg": msg})
                self.assertEqual((u["accepted"], u["from"]), (True, "text"))
        for msg in ("unload of partition 1 failed", "reconciliation started", None, 5):
            self.assertIsNone(runs.unload_action({"msg": msg}))

    def test_the_phrase(self):
        us = [runs.unload_action({"action": act(a, s)}) for a, s in ((True, 204), (False, 409), (None, None))]
        self.assertEqual(runs.unloads_phrase(us), "3 unloads were requested from the lab: 1 accepted by the admin "
                                                  "API, 1 refused by it, 1 with no answer (whether it arrived is "
                                                  "not known)")
        self.assertEqual(runs.unloads_phrase([]), "0 unloads were requested from the lab")
        self.assertTrue(runs.unloads_phrase(us[:1], lost=4).startswith("at least 1 unload was requested"))


class ScaleUnloadsTest(base.Fixture):
    """#5 through judge_scale: the round-13 producer's events are counted (the audit saw 0)."""

    def scale_run(self, events, dropped=0):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["scale"], "", {}, 0)
        run.marks.update(baseline=80.0, inject=100.0, restore=140.0, end=150.0)
        run.target = {"brokers_before": ["broker-1", "broker-2"], "count": 2}
        run.samples = [IdentityTest.compact_at(self, 100.0 + i, "broker-3") for i in range(1, 10)]
        run.events, run.events_dropped = events, dropped
        return runs.Measure(run)

    def judge(self, events, dropped=0):
        out, text, items = runs.judge_scale(self.scale_run(events, dropped))
        # the row names its interval (round 15, finding 10): looked up by its stem here
        return out, text, {("unloads requested from the lab in the window" if i["name"].startswith(
            "unloads requested from the lab") else i["name"]): i for i in items}

    def test_round13_and_structured_events_are_counted(self):
        evs = [{"id": 1, "t": 102.0, "kind": "action", "msg": "unload of namespace pulsar-lab/lab accepted by the "
                "admin API (HTTP 204); whether its bundles were released ..."},
               {"id": 2, "t": 103.0, "kind": "action", "msg": "unload of partition 1 ...", "action":
                act(True, 204, "partition", 1)},
               {"id": 3, "t": 104.0, "kind": "action", "msg": "unload of partition 2 refused", "action":
                act(False, 409, "partition", 2)},
               {"id": 4, "t": 99.0, "kind": "action", "msg": "x", "action": act(True, 204)},  # before it joined
               {"id": 5, "t": 105.0, "kind": "action", "msg": "x", "action": act(True, 200, "topic", None,
                                                                                 "add_partition")}]
        out, text, items = self.judge(evs)
        self.assertEqual(out, "measured")
        row = items["unloads requested from the lab in the window"]
        self.assertEqual(row["value"], 3)
        self.assertIn("3 unloads were requested from the lab: 2 accepted by the admin API, 1 refused by it", text)

    def test_dropped_events_make_the_count_unknown(self):
        out, text, items = self.judge([], dropped=7)
        self.assertIsNone(items["unloads requested from the lab in the window"]["value"])
        self.assertIn("at least 0 unloads were requested from the lab (7 of the lab's events", text)


if __name__ == "__main__":
    unittest.main()
