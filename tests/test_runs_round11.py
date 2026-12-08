"""Round 11 audit regressions for runs.py: loss needs every delivery identified (#1, C37 consumer),
reconciliation coverage on the verdict's anomaly measurements (#2, C38), tail-stall uncertainty and
all-unknown counters (#3, C36b), finite run JSON (#9), and command records the page can render (#10)."""

import json
import tempfile
import unittest
from pathlib import Path

from pulsarlab import runs
from pulsarlab.convo import Ledger
from tests import test_runs as base
from tests.test_runs_round9 import lab_point, measure
from tests.test_runs_round10 import gap_point


def ledger_report(unreadable=0, unclassified_extra=0, acked=1, delivered=0):
    """A reconciliation report made by the real convo.Ledger (C31b totals), with C37's
    identity_complete added exactly as the obs side produces it (fx11-obs abc4d6a): on the report,
    in totals and in the window, true
    only when no delivery of the epoch was unidentified (an unreadable payload)."""
    led = Ledger("e1")
    mark = led.mark()
    for _ in range(acked):
        s = led.attempt("c")
        led.acked("c", s)
    for s in range(1, delivered + 1):
        led.received("e1", "c", s)
    for _ in range(unreadable):
        led.unchecked()
    rep = led.reconcile(True, since=mark)
    ident = rep["totals"]["unreadable"] == 0
    rep["identity_complete"] = ident
    rep["totals"]["identity_complete"] = ident
    rep["window"]["identity_complete"] = ident
    for f in rep["findings"]:  # C37: no loss finding without complete identity
        if f["kind"] == "loss" and not ident:
            f["kind"] = "missing"
    return rep


class Holder:
    """What add_delivery reads of a run: its record."""

    def __init__(self, rep):
        self.rec = {"reconcile": rep}


def delivery(rep):
    text, items = runs.Runner.add_delivery(Holder(rep), "Measured: x.", [])
    return text, {m["name"]: m for m in items}


# ---- #1 / C37 ---------------------------------------------------------------------------------

class IdentityCompleteLossTest(unittest.TestCase):
    """#1: after a completed drain, unreadable deliveries may be any of the messages not observed
    delivered, so "were not delivered" needs identity_complete."""

    def test_the_audit_reproduction(self):
        rep = ledger_report(unreadable=1)  # c#1 attempted and acked, one unreadable delivery
        self.assertEqual((rep["verdict"], rep["drained"], rep["window"]["acked_not_received"]),
                         ("inconclusive", True, 1))
        text, items = delivery(rep)
        self.assertNotIn("were not delivered", text)
        self.assertIn("Loss not established", text)
        self.assertIn("1 deliveries could not be identified (unreadable payloads)", text)
        self.assertNotIn("acknowledged, not delivered by the end of a complete drain (of the run window)", items)
        got = items["acknowledged, not observed delivered by the end of a complete drain (of the run window)"]
        self.assertEqual(got["value"], 1)
        self.assertIn("whether they were delivered is not known", got["note"])
        self.assertIs(items["every delivery identified"]["value"], False)

    def test_identified_loss_is_still_said(self):
        text, items = delivery(ledger_report())
        self.assertIn("After a complete drain, 1 acknowledged messages of the run window were not delivered", text)
        self.assertEqual(items["acknowledged, not delivered by the end of a complete drain (of the run window)"]
                         ["value"], 1)

    def test_a_report_without_the_field_is_not_a_yes(self):
        rep = ledger_report()
        rep.pop("identity_complete")
        rep["totals"].pop("identity_complete")
        # round 13 (C41): the window's explicit flag counts too, so it goes as well
        rep["window"].pop("identity_complete")
        text, items = delivery(rep)
        self.assertNotIn("were not delivered", text)
        self.assertIn("the report does not say every delivery was identified", text)
        self.assertIsNone(items["every delivery identified"]["value"])

    def test_incomplete_accounting_is_not_a_loss(self):
        for cov in ({"complete": False}, None):
            rep = ledger_report()
            if cov is None:
                rep.pop("coverage")
            else:
                rep["coverage"].update(cov)
            text, _ = delivery(rep)
            self.assertNotIn("were not delivered", text)
            # round 12: reported incomplete and not reported are told apart
            self.assertIn("delivery accounting was not complete" if cov else "delivery accounting was complete", text)

    def test_the_window_field_is_read_too(self):
        rep = ledger_report()
        rep["window"]["identity_complete"] = False
        self.assertNotIn("were not delivered", delivery(rep)[0])

    def test_nothing_missing_needs_no_identification(self):
        # every acknowledged message was delivered: an unreadable extra delivery cannot hide a loss
        text, _ = delivery(ledger_report(unreadable=1, delivered=1))
        self.assertIn("After a complete drain, 0 acknowledged messages", text)

    def test_through_a_whole_run(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            f.lab.reconcile_report["window"]["acked_not_received"] = 3
            f.lab.reconcile_report["identity_complete"] = False
            f.lab.reconcile_report["totals"].update(identity_complete=False, unreadable=2, unclassified=2,
                                                    classification_complete=False)
            text = f.run_exp("kill")["verdict"]["text"]
            self.assertNotIn("were not delivered", text)
            self.assertIn("3 acknowledged messages of the run window were not observed delivered", text)
            self.assertIn("2 deliveries could not be identified", text)
        finally:
            f.tearDown()


# ---- #2 / C38 ---------------------------------------------------------------------------------

ANOMALY_ROWS = ("out-of-order messages (first delivery)", "messages delivered more than once",
                "messages delivered again after a later message", "messages processed more than once")


class ReconcileCoverageItemsTest(unittest.TestCase):
    """#2: the verdict's four reconciliation anomaly rows carry the report's coverage."""

    def test_the_audit_reproduction(self):
        # two unchecked deliveries (C31b totals as the Ledger counts them), zero classified anomalies
        rep = ledger_report(unreadable=2, delivered=1)
        self.assertEqual((rep["totals"]["unclassified"], rep["totals"]["classification_complete"]), (2, False))
        _, items = delivery(rep)
        for name in ANOMALY_ROWS:
            m = items[name]
            self.assertEqual((m["value"], m["lower_bound"], m["unchecked"]), (0, True, 2), name)
            self.assertTrue(m["note"].startswith("at least 0: 2 deliveries were not checked"), m["note"])

    def test_complete_coverage_is_exact(self):
        _, items = delivery(ledger_report(delivered=1))
        for name in ANOMALY_ROWS:
            self.assertEqual((items[name]["lower_bound"], items[name]["unchecked"]), (False, 0))
            self.assertNotIn("at least", items[name]["note"])

    def test_unknown_coverage_is_a_lower_bound_of_unknown_extent(self):
        rep = ledger_report(delivered=1)
        rep.pop("totals")
        _, items = delivery(rep)
        for name in ANOMALY_ROWS:
            self.assertEqual((items[name]["lower_bound"], items[name]["unchecked"]), (True, None))
            self.assertIn("is not known", items[name]["note"])

    def test_an_unknown_count_is_not_a_lower_bound(self):
        rep = ledger_report(unreadable=1)
        rep["window"]["reordered"] = None  # past the accounting limit
        _, items = delivery(rep)
        self.assertFalse(items["out-of-order messages (first delivery)"]["lower_bound"])

    def test_the_order_judge_items_carry_it_too(self):
        # the whole window (100, 200] counted: uncounted ends would leave the count not known (C44)
        m = measure([lab_point(100 + i, recv=3, unclassified=2) for i in range(1, 101)])
        m.summary = lambda name, cut=True, _s=m.summary: _s("baseline")
        _, _, items = runs.judge_order(m)
        got = {x["name"]: x for x in items}
        for name in ("first deliveries after a later message of the same conversation", "duplicate deliveries",
                     "repeat deliveries after a later message of the same conversation"):
            self.assertEqual((got[name]["lower_bound"], got[name]["unchecked"]), (True, 200))
        # coverage unknown over some seconds: the count of unchecked deliveries is not known
        m = measure([lab_point(101), gap_point(102), lab_point(103)])
        m.summary = lambda name, cut=True, _s=m.summary: _s("baseline")
        got = {x["name"]: x for x in runs.judge_order(m)[2]}
        self.assertEqual((got["duplicate deliveries"]["lower_bound"], got["duplicate deliveries"]["unchecked"]),
                         (True, None))

    def test_saved_and_validated(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            f.lab.reconcile_report["totals"].update(unclassified=4, classification_complete=False)
            rec = f.run_exp("kill")
            saved = runs.strict_json((Path(f.dir.name) / f"{rec['id']}.json").read_text())
            self.assertEqual(runs.record_problem(saved, rec["id"]), "")
            got = {m["name"]: m for m in saved["verdict"]["measurements"]}
            self.assertEqual((got["messages delivered more than once"]["lower_bound"],
                              got["messages delivered more than once"]["unchecked"]), (True, 4))
        finally:
            f.tearDown()
        bad = {"id": "x", "state": "done", "verdict": {"outcome": "measured", "text": "",
                                                       "measurements": [{"name": "n", "unchecked": "2"}]}}
        self.assertIn("unchecked is not a count", runs.record_problem(bad, "x"))


# ---- #3 / C36b --------------------------------------------------------------------------------

def unknown_counter(t):
    p = lab_point(t, acked=0)
    p["acked"] = None
    p["counts"]["acked"] = None
    return p


class TailStallCoverageTest(unittest.TestCase):
    """#3: a tail stall next to an evidence gap is a lower bound and is never called shorter."""

    def audit_series(self):
        # a measured 2 s stall ends; then a zero-ack second, an unknown-counter second, a zero-ack second
        return [lab_point(101, acked=0), lab_point(102, acked=0), lab_point(103),
                lab_point(104, acked=0), unknown_counter(105), lab_point(106, acked=0)]

    def test_the_audit_reproduction(self):
        st = runs.stall_runs(self.audit_series(), "acked", runs.pending)
        self.assertEqual((st["s"], st["lower_bound"], st["ongoing"], st["tail_s"], st["tail_lower_bound"]),
                         (2.0, True, False, 1.0, True))
        d = measure(self.audit_series()).summary("baseline")
        self.assertTrue(d["publish_stall_tail_lower_bound"])
        self.assertEqual(d["publish_stall_tail_s"], 1.0)
        words = runs.ongoing_phrase(d)
        self.assertNotIn("shorter", words)
        self.assertIn("of at least 1.0 s", words)
        self.assertIn("which of the two was longer is not known", words)
        note = {m["name"]: m for m in runs.traffic_items(d, "baseline")}[
            "longest publish stall (baseline: sends pending, none acknowledged)"]["note"]
        self.assertNotIn("shorter", note)

    def test_exact_lengths_are_still_compared(self):
        ser = [lab_point(101, acked=0), lab_point(102, acked=0), lab_point(103), lab_point(104, acked=0)]
        d = measure(ser).summary("baseline")
        self.assertFalse(d["publish_stall_tail_lower_bound"])
        self.assertIn("a shorter one of 1.0 s", runs.ongoing_phrase(d))

    def test_a_lower_bound_longest_is_not_compared(self):
        # the gap is before the longest stall, not next to the tail: the tail is exact, the longest not
        ser = [unknown_counter(101), lab_point(102, acked=0), lab_point(103, acked=0), lab_point(104),
               lab_point(105, acked=0)]
        d = measure(ser).summary("baseline")
        self.assertEqual((d["publish_stall_lower_bound"], d["publish_stall_tail_lower_bound"]), (True, False))
        words = runs.ongoing_phrase(d)
        self.assertNotIn("shorter", words)
        self.assertIn("another stall, of 1.0 s", words)

    def test_every_counter_unknown_keeps_its_seconds(self):
        ser = [unknown_counter(101), unknown_counter(102), unknown_counter(103)]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["counter_unknown_s"], st["lower_bound"], st["ongoing"], st["tail_s"]),
                         (None, 3.0, False, None, None))
        d = measure(ser).summary("baseline")
        self.assertEqual((d["publish_stall_s"], d["publish_stall_counter_unknown_s"]), (None, 3.0))
        self.assertIn("not known", runs.stall_phrase(d))
        self.assertIn("3.0 s whose counter was not counted", runs.stall_phrase(d))


# ---- #9 ---------------------------------------------------------------------------------------

class FiniteJsonTest(unittest.TestCase):
    """#9: numbers that overflow to infinity are not finite evidence."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.root = Path(self.dir.name)

    def tearDown(self):
        self.dir.cleanup()

    def test_the_audit_reproduction(self):
        text = '{"id":"20260101-000000-aaaa","state":"done","started":1e999}'
        with self.assertRaises(ValueError):
            runs.strict_json(text)
        (self.root / "20260101-000000-aaaa.json").write_text(text)
        st = runs.Store(self.dir.name)
        self.assertIsNone(st.load("20260101-000000-aaaa"))
        self.assertIn("out of range", st.status()["bad_files"]["20260101-000000-aaaa.json"])

    def test_overflow_anywhere_and_huge_integers(self):
        for text in ('{"a": [1, {"b": -1e400}]}', '{"a": ' + "9" * 400 + "}"):
            with self.assertRaises(ValueError, msg=text):
                runs.strict_json(text)
        self.assertEqual(runs.strict_json('{"a": 1.5e10, "b": 12}'), {"a": 1.5e10, "b": 12})

    def test_a_record_built_in_memory_is_checked_recursively(self):
        rec = {"id": "x", "state": "done", "measurements": {"during": {"edge": {"x": [float("inf")]}}}}
        self.assertIn("measurements.during.edge.x[0] is inf", runs.record_problem(rec, "x"))
        rec = {"id": "x", "state": "done", "params": {"n": 10 ** 400}}
        self.assertIn("params.n is an integer out of range", runs.record_problem(rec, "x"))

    def test_prune_keeps_an_overflowing_file(self):
        st = runs.Store(self.dir.name, cap=1)
        (self.root / "20260101-000000-aaaa.json").write_text(
            '{"id":"20260101-000000-aaaa","state":"done","started":1e999}')
        for rid in ("20260101-000000-bbbb", "20260101-000000-cccc"):
            (self.root / f"{rid}.json").write_text(json.dumps({"id": rid, "state": "done", "started": 1.0}))
        st.prune()
        self.assertTrue((self.root / "20260101-000000-aaaa.json").exists())
        self.assertEqual({s["id"]: s["state"] for s in st.summaries()},
                         {"20260101-000000-cccc": "done", "20260101-000000-aaaa": "unreadable"})


# ---- #10 --------------------------------------------------------------------------------------

def ops_command(**kw):
    """A command record exactly as ops.call() builds it."""
    return {"cmd": ["docker", "kill", "broker-1"], "line": "docker kill broker-1", "env": None, "rc": 0,
            "state": "done", "error": None, "out": "broker-1", "t": 1000.0, "dur_s": 0.2, "by": "run", "seq": 4,
            "rev": 5, "persist_error": None, **kw}


class CommandRecordTest(unittest.TestCase):
    """#10: command objects are validated for the fields the page's cmdState/cmdLine/cmdsHtml read;
    a legacy argv list becomes a command record whose state and exit code are not known."""

    def rec(self, cmds, where="actions"):
        base_rec = {"id": "x", "state": "done"}
        if where == "actions":
            return {**base_rec, "actions": [{"commands": cmds}]}
        return {**base_rec, "fault_commands": {"ended": [{"label": "broker-1", "commands": cmds}]}}

    def test_the_audit_reproduction(self):
        why = runs.record_problem(self.rec([{"cmd": "docker ps"}]), "x")
        self.assertIn("actions[0].commands[0] is cmd is not a list of strings", why)

    def test_field_types(self):
        for bad, frag in (({"line": 3}, "line is a int"), ({"rc": "0"}, "rc is a str"), ({"rc": True}, "rc is a bool"),
                          ({"env": {"A": {"x": 1}}}, "env is not"), ({"env": "A=1"}, "env is not"),
                          ({"cmd": ["a", 1]}, "cmd is not"), ({"t": "now"}, "t is not a finite"),
                          ({"state": 1}, "state is a int"), ({"out": ["x"]}, "out is a list")):
            self.assertIn(frag, runs.record_problem(self.rec([ops_command(**bad)], "fault"), "x"), bad)
        self.assertEqual(runs.record_problem(self.rec([ops_command(), {"argv": ["docker", "ps"], "rc": 0},
                                                       ["docker", "start", "x"]]), "x"), "")
        self.assertIn("is a int, not an object", runs.record_problem(self.rec([5]), "x"))

    def test_a_legacy_argv_list_is_served_as_a_command_record(self):
        with tempfile.TemporaryDirectory() as d:
            rid = "20260101-000000-aaaa"
            Path(d, f"{rid}.json").write_text(json.dumps({"id": rid, "state": "done",
                                                          "actions": [{"commands": [["docker", "ps"]]}]}))
            got = runs.Store(d).load(rid)["actions"][0]["commands"][0]
        self.assertEqual((got["cmd"], got["state"], got["rc"], got["line"]), (["docker", "ps"], None, None, None))
        self.assertIn("not recorded", got["legacy"])
        self.assertEqual(runs.command_problem(got), "")

    def test_the_runner_records_what_the_helper_sent_in_a_renderable_shape(self):
        got = runs.norm_commands([ops_command(), {"cmd": "docker ps"}, ["docker", "ps"]])
        self.assertEqual(got[0], ops_command())
        self.assertIsNone(got[1]["cmd"])
        self.assertIn("cmd is not a list of strings", got[1]["unreadable"])
        self.assertIn("docker ps", got[1]["raw"])
        self.assertEqual(got[2]["cmd"], ["docker", "ps"])
        self.assertIsNone(runs.norm_commands(None))  # none sent: not known, never "no commands"
        self.assertIn("not a list", runs.norm_commands("docker ps")[0]["unreadable"])
        for c in got:
            self.assertEqual(runs.command_problem(c), "")

    def test_through_a_whole_run(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            real = f.lab.ops_call

            def ops_call(body, path, origin=None):
                reply = real(body, path, origin)
                if path == "/fault":
                    reply["commands"] = [{"cmd": "docker ps"}]
                return reply
            f.lab.ops_call = ops_call
            rec = f.run_exp("kill")
            saved = runs.strict_json((Path(f.dir.name) / f"{rec['id']}.json").read_text())
            self.assertEqual(runs.record_problem(saved, rec["id"]), "")
            self.assertIn("unreadable", saved["actions"][0]["commands"][0])
        finally:
            f.tearDown()


if __name__ == "__main__":
    unittest.main()
