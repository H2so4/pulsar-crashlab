"""Round 13 audit regressions for runs.py: one delivery-evidence rule shared with the page (#1, C41,
tests/c41_cases.json), anomaly coverage that counts temporal holes, unplaced points and clock-stepped
intervals (#3, C42), saved loss claims checked against the retained count (#4, C39), per-path
counted cutoffs (#7, C43), and stall aggregation total over unplaced points (#8)."""

import json
import unittest
from pathlib import Path

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round9 import lab_point, measure
from tests.test_runs_round11 import delivery, ledger_report
from tests.test_runs_round12 import StoreRunner, saved_run

CASES = json.loads((Path(__file__).parent / "c41_cases.json").read_text())


def contradictory_report():
    """The audit's report: identity_complete true beside totals.unreadable 1, accounting complete,
    processing complete and one acknowledged message not observed delivered (a loss finding)."""
    rep = ledger_report()
    rep["totals"]["unreadable"] = 1
    rep["processing"] = {"complete": True, "unprocessed": 0}
    for f in rep["findings"]:
        f["kind"] = "loss"
    return rep


# ---- #1 / C41 ---------------------------------------------------------------------------------

class DeliveryEvidenceTest(unittest.TestCase):
    """#1: one predicate set (C41), the same the page implements, over the shared case table."""

    def test_the_shared_cases(self):
        self.assertGreater(len(CASES), 20)
        for c in CASES:
            with self.subTest(c["name"]):
                ev = runs.delivery_evidence(c["report"])
                self.assertEqual({k: ev[k] for k in c["expect"]}, c["expect"])
                self.assertEqual(bool(ev["contradictions"]), bool(c.get("contradictory")), ev["contradictions"])
                for pred in ("loss", "held", "processing"):  # every failing reason is said
                    self.assertEqual(bool(ev["not"][pred]), not ev[pred], (pred, ev["not"]))

    def test_the_audit_reproduction_through_the_live_verdict(self):
        text, items = delivery(contradictory_report())
        self.assertNotIn("were not delivered", text)
        self.assertIn("Loss not established", text)
        self.assertIn("1 deliveries could not be identified", text)
        self.assertIn("contradictory: the report says every delivery was identified, but counts 1", text)
        self.assertIs(items["every delivery identified"]["value"], False)

    def test_the_audit_reproduction_through_a_served_record(self):
        rec = saved_run("Measured: x. After a complete drain, 1 acknowledged messages were not delivered.",
                        contradictory_report())
        sr = StoreRunner(rec)
        try:
            r = sr.runner.get(rec["id"])["reassessed"]
            self.assertEqual(sr.store.summaries()[0]["reassessed"], r)
        finally:
            sr.close()
        self.assertEqual((r["loss"], r["processing"]), ("not_supported", "not_supported"))
        self.assertTrue(any("contradicts itself" in w for w in r["why"]), r["why"])

    def test_a_saved_held_report_with_a_missing_message(self):
        # the audit's second reproduction: verdict "held", identity false, unreadable 1, one missing
        rep = ledger_report(unreadable=1)
        rep["verdict"] = "held"
        ev = runs.delivery_evidence(rep)
        self.assertEqual((ev["held"], ev["loss"]), (False, False))
        self.assertIn("1 acknowledged messages were not observed delivered", ev["not"]["held"])
        # and a saved runner text claiming none missing is refuted by the retained count
        r = runs.reassess(saved_run("After a complete drain, 0 acknowledged messages were not delivered.", rep))
        self.assertEqual(r["loss"], "not_supported")

    def test_held_exempts_identity_only_by_zero_missing(self):
        rep = ledger_report(unreadable=1, delivered=1)
        ev = runs.delivery_evidence(rep)
        self.assertEqual((ev["identity"], ev["held"], ev["loss"]), (False, True, False))
        self.assertIn("After a complete drain, 0 acknowledged messages", delivery(rep)[0])

    def test_through_a_whole_run(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            f.lab.reconcile_report["window"]["acked_not_received"] = 2
            f.lab.reconcile_report["totals"]["unreadable"] = 1  # beside identity_complete true
            rec = f.run_exp("kill")
            self.assertNotIn("were not delivered", rec["verdict"]["text"])
            self.assertIn("contradictory", rec["verdict"]["text"])
            self.assertIsNone(rec["reassessed"]["loss"])  # the cautious wording makes no claim
        finally:
            f.tearDown()


# ---- #4 / C39 ---------------------------------------------------------------------------------

class ReassessNumberTest(unittest.TestCase):
    """#4: a saved loss claim's number is checked against the retained acked_not_received."""

    def rec(self, text, missing, rows=()):
        rep = ledger_report()
        if missing is None:
            rep["window"].pop("acked_not_received")
        else:
            rep["window"]["acked_not_received"] = missing
        return saved_run(text, rep, rows)

    def test_the_audit_reproduction(self):
        rec = self.rec("After a complete drain, 7 acknowledged messages were not delivered.", 0)
        sr = StoreRunner(rec)
        try:
            got = sr.runner.get(rec["id"])
        finally:
            sr.close()
        r = got["reassessed"]
        self.assertEqual(r["loss"], "not_supported")
        self.assertIn("it says 7 acknowledged messages were not delivered, but the retained report counts 0 not "
                      "observed delivered", r["why"])
        self.assertEqual(got["verdict"]["text"], rec["verdict"]["text"])

    def test_a_matching_number_is_supported(self):
        r = runs.reassess(self.rec("After a complete drain, 1 acknowledged messages of the run window were not "
                                   "delivered; of the sends ...", 1))
        self.assertEqual((r["loss"], r["why"]), ("supported", []))

    def test_no_retained_count(self):
        r = runs.reassess(self.rec("After a complete drain, 1 acknowledged messages were not delivered.", None))
        self.assertEqual(r["loss"], "unknown")
        self.assertTrue(any("was not revalidated" in w for w in r["why"]), r["why"])

    def test_an_unreadable_number(self):
        r = runs.reassess(self.rec("After a complete drain, None acknowledged messages were not delivered.", 1))
        self.assertEqual(r["loss"], "unknown")
        self.assertTrue(any("its completeness prerequisites pass; the number it states could not be read" in w
                            for w in r["why"]), r["why"])

    def test_a_row_states_a_number_too(self):
        row = {"name": "acknowledged, not delivered by the end of a complete drain (of the run window)",
               "value": 4, "unit": ""}
        self.assertEqual(runs.reassess(self.rec("Measured: x.", 1, [row]))["loss"], "not_supported")
        self.assertEqual(runs.reassess(self.rec("Measured: x.", 4, [row]))["loss"], "supported")
        self.assertEqual(runs.reassess(self.rec("Measured: x.", 4, [{**row, "value": "4"}]))["loss"], "unknown")


# ---- #3 / C42 ---------------------------------------------------------------------------------

def order_measure(series):
    m = measure(series)
    m.summary = lambda name, cut=True, _s=m.summary: _s("baseline")
    return m


class HoleCoverageTest(unittest.TestCase):
    """#3: time nobody counted, unplaced points and clock-stepped intervals make the anomaly totals
    lower bounds, before measurement items are made."""

    def items(self, m):
        out, text, items = runs.judge_order(m)
        return out, text, {i["name"]: i for i in items}

    def test_the_audit_reproduction(self):
        # two complete intervals separated by an uncounted second
        ser = [lab_point(101), lab_point(103)]
        d = measure(ser).summary("baseline")
        # between_gap_s: the gap between the intervals; counter_gap_s also counts the window's ends (C44)
        self.assertEqual((d["between_gap_s"], d["unclassified"], d["unclassified_unknown_s"]), (1.0, 0, 0.0))
        self.assertTrue(d["anomalies_lower_bound"])
        out, text, items = self.items(order_measure(ser))
        dup = items["duplicate deliveries"]
        self.assertEqual((dup["value"], dup["lower_bound"], dup["unchecked"]), (0, True, None))
        self.assertIn("at least 0", dup["note"])
        self.assertIn("1.0 s between counter intervals that no interval counted", dup["note"])
        self.assertEqual(out, "inconclusive")

    def test_an_unplaced_point(self):
        legacy = {"t": 150.0, "acked": 5.0, "recv": 5.0}
        ser = [lab_point(t) for t in range(101, 150)] + [legacy] + [lab_point(t, t_from=149.0, dt=1.0)
                                                                    for t in (150,)]
        d = measure(ser).summary("baseline")
        self.assertEqual((d["unplaced"], d["between_gap_s"]), (1, 0.0))
        self.assertTrue(d["anomalies_lower_bound"])
        _, _, items = self.items(order_measure(ser))
        self.assertIsNone(items["duplicate deliveries"]["unchecked"])

    def test_a_clock_stepped_interval(self):
        ser = [lab_point(101), lab_point(102), lab_point(103, clock_step_s=3.0), lab_point(104)]
        d = measure(ser).summary("baseline")
        self.assertEqual(d["clock_step_intervals"], 1)
        self.assertTrue(d["anomalies_lower_bound"])

    def test_no_holes_is_still_exact(self):
        # the whole window (100, 200] counted: no hole at its ends either (C44)
        d = measure([lab_point(t) for t in range(101, 201)]).summary("baseline")
        self.assertFalse(d["anomalies_lower_bound"])
        _, _, items = self.items(order_measure([lab_point(t) for t in range(101, 201)]))
        self.assertEqual((items["duplicate deliveries"]["lower_bound"], items["duplicate deliveries"]["unchecked"]),
                         (False, 0))

    def test_window_holes_words(self):
        self.assertEqual(runs.window_holes({}), [])  # an older summary: nothing to add
        self.assertTrue(runs.window_holes({"clock_step_unattributed_s": None, "clock_step_intervals": 1}))
        self.assertTrue(runs.window_holes({"counter_gap_s": None, "counter_gaps_n": 1}))


# ---- #7 / C43 ---------------------------------------------------------------------------------

class PerPathCutoffTest(unittest.TestCase):
    """#7: each path's last counted interval, from its own counter."""

    def series(self):
        # receive counted through 104 with a backlog and nothing received; acks unknown after 102
        ser = [lab_point(t, recv=0, unconsumed=5) for t in (101, 102, 103, 104)]
        for p in ser[2:]:
            p["acked"] = None
            p["counts"]["acked"] = None
        return ser

    def test_the_audit_reproduction(self):
        m = measure(self.series())
        m.run.marks["inject"] = m.run.mono["inject"] = 104.0
        m.marks, m.mono = dict(m.run.marks), dict(m.run.mono)
        d = m.summary("baseline")
        self.assertEqual((d["publish_counted_to"], d["consume_counted_to"], d["counted_to"]), (102.0, 104.0, 102.0))
        self.assertEqual((d["consume_stall_from"], d["consume_stall_to"], d["consume_stall_ongoing"]),
                         (100.0, 104.0, True))
        self.assertEqual(runs.ongoing_phrase(d, path="consume"), "still stalled at the end of the window")
        older = {k: v for k, v in d.items() if not k.startswith("consume_stall_tail")
                 and k != "consume_counted_to"}
        # an older summary without the consume path's own cutoff never borrows the publish one
        self.assertNotIn("2.0 s before", runs.ongoing_phrase(older, path="consume"))
        older.pop("consume_counted_to", None)
        self.assertIn("where that was is not recorded", runs.ongoing_phrase(older, path="consume"))
        older2 = {**older, "consume_counted_to": 104.0}
        self.assertEqual(runs.ongoing_phrase(older2, path="consume"), "still stalled at the end of the window")


# ---- #8 ---------------------------------------------------------------------------------------

class UnplacedStallTest(unittest.TestCase):
    """#8: stall aggregation is total over points with no known start."""

    def test_the_audit_reproduction(self):
        unplaced = {"t": 103.0, "acked": 0, "inflight": 3}  # no endpoints, no dt
        ser = [lab_point(101, acked=0), lab_point(102, acked=0), unplaced, lab_point(104, acked=0)]
        st = runs.stall_runs(ser, "acked", runs.pending)  # was a TypeError
        self.assertTrue(st["lower_bound"])
        self.assertIsNone(st["counter_unknown_s"])
        self.assertGreaterEqual(st["unknown_len_n"], 1)
        self.assertIsNone(st["ended"])

    def test_a_point_without_t(self):
        self.assertEqual(runs.span_of({"dt": 1.0}), (None, None))
        self.assertFalse(runs.placed({"dt": 1.0}))
        st = runs.stall_runs([lab_point(101, acked=0), {"dt": 1.0}, lab_point(103, acked=0)], "acked", runs.pending)
        self.assertTrue(st["lower_bound"])

    def test_counter_gaps_with_an_unplaced_end(self):
        gaps = runs.counter_gaps([lab_point(101), {"t": 105.0}])
        self.assertEqual(gaps, [[101.0, None]])
        self.assertIsNone(runs.gap_seconds(gaps))
        self.assertEqual(runs.gap_seconds([[101.0, 102.5]]), 1.5)


if __name__ == "__main__":
    unittest.main()
