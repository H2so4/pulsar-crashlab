"""Round 12 audit regressions for runs.py: saved verdicts reassessed against their retained
evidence (#1, C39 producer), no stall "ended" or "another stall" across an evidence gap (#3, C40),
no nominal one-second duration for an interval whose length was not measured (#7), and the legacy
`argv` command field normalized into `cmd` (#10)."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round9 import lab_point, measure
from tests.test_runs_round10 import gap_point
from tests.test_runs_round11 import delivery, ledger_report, unknown_counter

RID = "20260101-000000-aaaa"


def saved_run(text, rep, measurements=()):
    """A finished run record as an older lab saved it: its verdict text kept as it was then."""
    return {"id": RID, "experiment": "kill", "title": "t", "state": "done", "started": 100.0, "ended": 200.0,
            "verdict": {"outcome": "measured", "text": text, "measurements": list(measurements)},
            "reconcile": rep}


class StoreRunner:
    """A Runner reading one saved record from a store directory, as the lab serves it."""

    def __init__(self, rec):
        self.dir = tempfile.TemporaryDirectory()
        Path(self.dir.name, f"{rec['id']}.json").write_text(json.dumps(rec))
        self.store = runs.Store(self.dir.name)
        self.runner = runs.Runner(base.FakeLab(base.FakeClock()), self.store, clock=base.FakeClock())

    def close(self):
        self.dir.cleanup()


# ---- #1 / C39 ---------------------------------------------------------------------------------

AUDIT_TEXT = "Measured: x. After a complete drain, 1 acknowledged messages were not delivered."


class ReassessSavedVerdictTest(unittest.TestCase):
    """#1: a saved verdict's loss claim is checked against the record's own reconciliation under
    C37; the saved text is never rewritten."""

    def served(self, rec):
        sr = StoreRunner(rec)
        try:
            return sr.runner.get(rec["id"]), sr.store.summaries(), sr.runner.store.load(rec["id"])
        finally:
            sr.close()

    def test_the_audit_reproduction(self):
        rec = saved_run(AUDIT_TEXT, ledger_report(unreadable=1))
        got, sums, raw = self.served(rec)
        self.assertEqual(got["verdict"]["text"], AUDIT_TEXT)  # historical output, unchanged
        r = got["reassessed"]
        self.assertEqual((r["loss"], r["rules"]), ("not_supported", "C56"))
        self.assertTrue(any("1 deliveries could not be identified" in w for w in r["why"]), r["why"])
        self.assertEqual(sums[0]["verdict"], AUDIT_TEXT)
        self.assertEqual(sums[0]["reassessed"], r)
        self.assertNotIn("reassessed", raw)  # worked out when served, never saved

    def test_the_runners_history_carries_it(self):
        sr = StoreRunner(saved_run(AUDIT_TEXT, ledger_report(unreadable=1)))
        try:
            hist = runs.Runner(base.FakeLab(base.FakeClock()), sr.store, clock=base.FakeClock()).summaries()
            self.assertEqual(hist[0]["reassessed"]["loss"], "not_supported")
        finally:
            sr.close()

    def test_an_older_report_cannot_be_checked(self):
        # the round-1 wording, with a report from before coverage and identity were reported
        old = {"drained": True, "window": {"acked_not_received": 2, "from": "mark"}, "verdict": "violated"}
        r = runs.reassess(saved_run("After a drain, 2 acknowledged messages of the run window were never "
                                    "delivered; 0 sends that failed ambiguously were not stored.", old))
        self.assertEqual(r["loss"], "not_supported")  # the storage claim was never measured
        r = runs.reassess(saved_run("After a drain, 2 acknowledged messages were never delivered.", old))
        self.assertEqual(r["loss"], "unknown")
        self.assertIn("the report does not say delivery accounting was complete", r["why"])
        self.assertIn("the report does not say every delivery was identified", r["why"])

    def test_a_measurement_row_is_a_claim_too(self):
        row = {"name": "acknowledged, never delivered (of the run window)", "value": 1, "unit": ""}
        r = runs.reassess(saved_run("Measured: x.", {"drained": True, "window": {"acked_not_received": 1}},
                                    [row]))
        self.assertEqual(r["loss"], "unknown")

    def test_no_report_kept(self):
        r = runs.reassess(saved_run(AUDIT_TEXT, None))
        self.assertEqual(r["loss"], "unknown")

    def test_supported_and_no_claim(self):
        rep = ledger_report()
        text, _ = delivery(rep)
        self.assertIn("were not delivered", text)
        self.assertEqual(runs.reassess(saved_run(text, rep))["loss"], "supported")
        # the current runner's own cautious wording makes no loss claim
        rep1 = ledger_report(unreadable=1)
        text1, _ = delivery(rep1)
        self.assertEqual(runs.reassess(saved_run(text1, rep1))["loss"], None)
        # nothing acknowledged is missing: an unidentified extra delivery cannot hide a loss
        rep0 = ledger_report(unreadable=1, delivered=1)
        self.assertEqual(runs.reassess(saved_run(delivery(rep0)[0], rep0))["loss"], "supported")

    def test_incomplete_accounting_refutes(self):
        rep = ledger_report()
        rep["coverage"]["complete"] = False
        r = runs.reassess(saved_run(AUDIT_TEXT, rep))
        self.assertEqual(r["loss"], "not_supported")
        self.assertTrue(any("delivery accounting was not complete" in w for w in r["why"]))

    def test_processing(self):
        rep = ledger_report(delivered=1)
        rep["processing"] = {"complete": True, "unprocessed": 0}
        self.assertEqual(runs.reassess(saved_run("x", rep))["processing"], "supported")
        # the audit's reproduction: processing.complete true with an unreadable delivery
        bad = ledger_report(unreadable=1, delivered=1)
        bad["processing"] = {"complete": True, "unprocessed": 0}
        r = runs.reassess(saved_run("x", bad))
        self.assertEqual((r["loss"], r["processing"]), (None, "not_supported"))
        self.assertTrue(any("every received message processed is not established" in w for w in r["why"]))
        # identity not reported (an older report)
        old = {"drained": True, "processing": {"complete": True}, "totals": {}}
        self.assertEqual(runs.reassess(saved_run("x", old))["processing"], "unknown")
        # no processing claim
        rep["processing"]["complete"] = None
        self.assertIsNone(runs.reassess(saved_run("x", rep))["processing"])

    def test_through_a_whole_run(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            f.lab.reconcile_report["window"]["acked_not_received"] = 3
            rec = f.run_exp("kill")
            # the claim the runner makes now is one the reassessment supports
            self.assertIn("3 acknowledged messages of the run window were not delivered", rec["verdict"]["text"])
            self.assertEqual(rec["reassessed"], {"loss": "supported", "processing": None, "order": None, "why": [], "rows": [],
                                                 "rules": "C56"})
            self.assertEqual(f.runner.summaries()[0]["reassessed"], rec["reassessed"])
            # the same saved record, read back after its report is found to have an unreadable delivery
            path = Path(f.dir.name) / f"{rec['id']}.json"
            saved = json.loads(path.read_text())
            saved["reconcile"]["totals"]["unreadable"] = 1
            path.write_text(json.dumps(saved))
            f.runner.recent.clear()
            again = f.runner.get(rec["id"])
            self.assertEqual(again["verdict"]["text"], rec["verdict"]["text"])
            self.assertEqual(again["reassessed"]["loss"], "not_supported")
        finally:
            f.tearDown()


# ---- #3 / C40 ---------------------------------------------------------------------------------

class StallContinuityTest(unittest.TestCase):
    """#3: across an evidence gap a stall is never said to have ended, nor another to have begun."""

    def audit_series(self):
        # 100-101 and 101-102 no acks, 102-103 counter unknown, 103-104 no acks; work pending throughout
        return [lab_point(101, acked=0), lab_point(102, acked=0), unknown_counter(103), lab_point(104, acked=0)]

    def test_the_audit_reproduction(self):
        st = runs.stall_runs(self.audit_series(), "acked", runs.pending)
        self.assertEqual((st["s"], st["tail_s"], st["tail_lower_bound"]), (2.0, 1.0, True))
        self.assertEqual((st["ended"], st["tail_separate"], st["ongoing"]), (None, None, None))
        d = measure(self.audit_series()).summary("baseline")
        self.assertEqual((d["publish_stall_ended"], d["publish_stall_tail_separate"]), (None, None))
        words = runs.ongoing_phrase(d)
        self.assertNotIn("ended;", words)
        self.assertNotIn("another", words)
        self.assertIn("whether the longest stall ended or continued through the unknown interval is not known",
                      words)
        note = {m["name"]: m for m in runs.traffic_items(d, "baseline")}[
            "longest publish stall (baseline: sends pending, none acknowledged)"]["note"]
        self.assertNotIn("ended;", note)
        self.assertNotIn("another", note)

    def test_measured_progress_separates_them(self):
        ser = [lab_point(101, acked=0), lab_point(102, acked=0), lab_point(103), unknown_counter(104),
               lab_point(105, acked=0)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["ended"], st["tail_separate"], st["ongoing"]), (True, True, False))
        self.assertIn("that stall ended; another stall, of at least 1.0 s", runs.ongoing_phrase(
            measure(ser).summary("baseline")))

    def test_measured_absence_of_work_separates_them(self):
        idle = lab_point(103, acked=0, inflight=0)
        ser = [lab_point(101, acked=0), lab_point(102, acked=0), idle, lab_point(104, acked=0)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["ended"], st["tail_separate"]), (True, True))
        self.assertIn("a shorter one of 1.0 s", runs.ongoing_phrase(measure(ser).summary("baseline")))

    def test_only_gaps_after_it(self):
        ser = [lab_point(101, acked=0), lab_point(102, acked=0), unknown_counter(103)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["ended"], st["ongoing"], st["tail_separate"]), (None, None, False))
        words = runs.ongoing_phrase(measure(ser).summary("baseline"))
        self.assertIn("whether it ended or continued through the unknown interval is not known", words)

    def test_ongoing_and_no_distinct_tail(self):
        ser = [lab_point(101), lab_point(102, acked=0), lab_point(103, acked=0)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["ended"], st["ongoing"], st["tail_separate"]), (False, True, False))

    def test_an_older_summary_never_gets_ended(self):
        d = measure([lab_point(101, acked=0), lab_point(102, acked=0), lab_point(103),
                     lab_point(104, acked=0)]).summary("baseline")
        for k in ("publish_stall_ended", "publish_stall_tail_separate"):
            del d[k]
        words = runs.ongoing_phrase(d)
        self.assertNotIn("ended;", words)
        self.assertNotIn("shorter", words)


# ---- #7 ---------------------------------------------------------------------------------------

def no_dt(p):
    return {**p, "dt": None}


class NoNominalDurationTest(unittest.TestCase):
    """#7: an interval without a measured length is never taken to be one second long."""

    def test_the_audit_reproduction(self):
        ser = [lab_point(101, acked=0), no_dt(unknown_counter(102)), lab_point(103, acked=0)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertIsNone(st["counter_unknown_s"])  # never 1.0
        self.assertEqual(st["unknown_len_n"], 1)
        self.assertTrue(st["lower_bound"])
        d = measure(ser).summary("baseline")
        self.assertEqual((d["publish_stall_counter_unknown_s"], d["publish_stall_unknown_len_n"]), (None, 1))
        self.assertIn("1 of them have no measured length", runs.stall_phrase(d))
        only = runs.stall_runs([no_dt(unknown_counter(102))], "acked", runs.pending)
        self.assertEqual((only["s"], only["counter_unknown_s"], only["unknown_len_n"]), (None, None, 1))

    def test_a_counted_point_without_dt_is_not_counted(self):
        p = no_dt(lab_point(102, acked=0))
        self.assertFalse(runs.known(p))
        self.assertIsNone(runs.count(p, "acked"))
        self.assertEqual(runs.covered([lab_point(101), p]), 1.0)

    def test_a_legacy_point_without_endpoints_or_dt_is_placed_nowhere(self):
        legacy = {"t": 150.0, "acked": 5.0, "recv": 5.0}  # a rate, no counts, no t_from/t_to, no dt
        self.assertEqual(runs.span_of(legacy), (None, 150.0))
        self.assertFalse(runs.known(legacy))
        self.assertEqual(runs.series_window([legacy], 100, 200), [])
        self.assertEqual(runs.series_edges([legacy], 100, 200), [])
        d = measure([lab_point(149), legacy, lab_point(151)]).summary("baseline")
        self.assertEqual((d["seconds"], d["unplaced"], d["covered_s"]), (2, 1, 2.0))
        self.assertIn("1 counter intervals measured in it have no known start or length",
                      {m["name"]: m for m in runs.traffic_items(d, "baseline")}[
                          "seconds of client counters (baseline)"]["note"])
        older = {"t": 150.0, "acked": 5.0, "dt": 2.0}  # an older point with a measured dt is still placed
        self.assertEqual(runs.span_of(older), (148.0, 150.0))
        self.assertEqual(runs.count(older, "acked"), 10.0)

    def test_coverage_seconds_are_not_known(self):
        ser = [lab_point(101), no_dt(gap_point(102)), lab_point(103)]
        d = measure(ser).summary("baseline")
        self.assertIsNone(d["unclassified_unknown_s"])
        self.assertIsNone(d["reordered_unread_s"])
        self.assertTrue(d["anomalies_lower_bound"])
        self.assertIn("intervals of a total length not known", runs.not_checked(d))

    def test_the_order_judge_is_inconclusive(self):
        m = measure([lab_point(t) for t in range(101, 110)] + [no_dt(gap_point(110))] +
                    [lab_point(t) for t in range(111, 120)])
        m.run.marks["inject"] = m.run.marks["effect"] = 100.0
        m.run.marks["restore"] = 200.0
        m.marks = m.run.marks
        out, text, items = runs.judge_order(m)
        self.assertEqual(out, "inconclusive")
        self.assertNotIn("1.0 s", text.split("order counters were not read for")[-1][:40])
        self.assertIn("intervals of a total length not known", text)

    def test_clock_step_seconds(self):
        st = lab_point(105, clock_step_s=3.0)
        d = measure([lab_point(104), no_dt(st), lab_point(106)]).summary("baseline")
        self.assertEqual(d["clock_step_intervals"], 1)
        self.assertIsNone(d["clock_step_unattributed_s"])


# ---- #10 --------------------------------------------------------------------------------------

class ArgvCommandTest(unittest.TestCase):
    """#10: a command named only by `argv` is served with the canonical `cmd`, its provenance kept."""

    def test_record_time(self):
        got = runs.norm_commands([{"argv": ["docker", "ps"], "state": None, "rc": None}])[0]
        self.assertEqual((got["cmd"], got["cmd_from"], got["argv"]), (["docker", "ps"], "argv", ["docker", "ps"]))
        self.assertEqual(runs.command_problem(got), "")
        both = runs.norm_command({"cmd": ["a"], "argv": ["b"]})
        self.assertEqual((both["cmd"], both.get("cmd_from")), (["a"], None))
        self.assertEqual(runs.norm_command(["docker", "ps"])["cmd_from"], "bare list")
        self.assertIn("cmd_from is a int", runs.command_problem({"cmd_from": 3}))

    def read_back(self):
        rec = {"id": RID, "state": "done",
               "actions": [{"commands": [{"argv": ["docker", "ps"], "state": None, "rc": None}]}]}
        sr = StoreRunner(rec)
        try:
            return sr.runner.get(RID)["actions"][0]["commands"]
        finally:
            sr.close()

    def test_on_read(self):
        got = self.read_back()[0]
        self.assertEqual((got["cmd"], got["cmd_from"]), (["docker", "ps"], "argv"))

    @unittest.skipUnless(shutil.which("node"), "node not installed")
    def test_store_and_page_together(self):
        from tests.page_fixture import page
        cmds = self.read_back()
        self.assertIn("$ docker ps", page(f"return cmdsHtml({json.dumps(cmds)});"))
        self.assertEqual(page(f"return cmdLine({json.dumps(cmds[0])}, a => a);"), "docker ps")

    def test_through_a_whole_run(self):
        # the fake lab's ops helper answers with argv-only commands, as an older helper did
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            rec = f.run_exp("kill")
            cmds = [c for x in rec.get("actions") or [] for c in x.get("commands") or []]
            for c in cmds:
                if c.get("argv") is not None:
                    self.assertEqual((c["cmd"], c["cmd_from"]), (c["argv"], "argv"))
        finally:
            f.tearDown()


if __name__ == "__main__":
    unittest.main()
