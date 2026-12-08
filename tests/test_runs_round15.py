"""Round 15 audit regressions for runs.py: saved order verdicts and exact anomaly rows reassessed
under the current coverage rules (#1, C49); guided-run freshness from the lab's monotonic ages
(#5, C51); every positive uncovered stretch is a hole, from an interval union (#6); the scale
judge's unload count covers the interval its sentence names (#10); docker pause is the cgroup
freezer, not SIGSTOP (#12)."""

import json
import tempfile
import unittest

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round9 import lab_point, measure
from tests.test_runs_round13 import order_measure

NONE_TEXT = ("Measured: 4050 messages with a Shared subscription, none first delivered after a later message of "
             "the same conversation.")
ROWS = [{"name": "first deliveries after a later message of the same conversation", "value": 0, "unit": "",
         "note": "", "lower_bound": False, "unchecked": 0},
        {"name": "duplicate deliveries", "value": 0, "unit": "", "note": "", "lower_bound": False, "unchecked": 0}]
COMPLETE = [{"what": "series", "dropped": 0, "without_cursor": 0, "cursor_resets": 0}]


def saved(during, text=NONE_TEXT, rows=ROWS, series=None, capture=None, outcome="measured"):
    """A saved order record as the store keeps it (round 13 shape unless a test adds fields)."""
    rec = {"id": "20260101-000000-abcd", "experiment": "order", "state": "done", "started": 90.0, "ended": 210.0,
           "verdict": {"outcome": outcome, "text": text, "measurements": [dict(r) for r in rows]},
           "measurements": {"during": dict(during)}}
    if series is not None:
        rec["series"] = series
    if capture is not None:
        rec["capture"] = capture
    return rec


# the audit's round-13 record: 81 s of a 100 s window counted, no C44 fields, an exact zero
AUDIT = {"from": 100.0, "to": 200.0, "covered_s": 81.0, "span_s": 100.0, "counter_gap_s": 0, "counter_gaps_n": 0,
         "anomalies_lower_bound": False, "unclassified": 0, "unclassified_unknown_s": 0, "reordered": 0,
         "recv": 4050}


# ---- #1 / C49 ---------------------------------------------------------------------------------

class SavedOrderTest(unittest.TestCase):
    """#1: a saved order verdict's "none" claim and its exact anomaly rows are reassessed."""

    def test_the_audit_record(self):
        r = runs.reassess(saved(AUDIT))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("none first delivered out of order over the window", r["why"][0])
        self.assertIn("19.0 s of the window's 100.0 s not counted", r["why"][0])
        self.assertEqual([(x["name"], x["value"], x["lower_bound"], x["completeness"]) for x in r["rows"]],
                         [(ROWS[0]["name"], 0, True, "holes"), ("duplicate deliveries", 0, True, "holes")])
        self.assertTrue(r["rows"][0]["note"].startswith("at least 0: the window has 19.0 s"))

    def test_through_the_store_and_the_runner(self):
        with tempfile.TemporaryDirectory() as d:
            store = runs.Store(d)
            rec = saved(AUDIT)
            self.assertEqual(store.save(rec), "")
            hist = store.summaries()
            self.assertEqual(hist[0]["reassessed"]["order"], "not_supported")
            runner = runs.Runner(base.FakeLab(base.FakeClock()), store)
            got = runner.get(rec["id"])
            self.assertEqual(got["reassessed"]["order"], "not_supported")
            self.assertEqual(got["verdict"]["text"], NONE_TEXT)  # the historical text is kept as it was

    def test_rebuilt_from_the_retained_series(self):
        # no covered_s / span_s kept; the series shows 100-119 uncounted
        d = {k: v for k, v in AUDIT.items() if k not in ("covered_s", "span_s")}
        r = runs.reassess(saved(d, series=[lab_point(t) for t in range(120, 201)], capture=COMPLETE))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("19.0 s at the window's ends", r["why"][0])
        self.assertIn("rebuilt from the retained series", r["why"][0])

    def test_a_series_that_may_be_incomplete_leaves_it_unknown(self):
        d = {k: v for k, v in AUDIT.items() if k not in ("covered_s", "span_s")}
        cap = [{"what": "series", "dropped": 3, "without_cursor": 0, "cursor_resets": 0}]
        r = runs.reassess(saved(d, series=[lab_point(t) for t in range(120, 201)], capture=cap))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("may not have kept every series point", r["why"][0])
        self.assertEqual(r["rows"][0]["completeness"], "holes")  # "at least" is true either way

    def test_an_older_record_without_any_coverage_evidence(self):
        d = {k: v for k, v in AUDIT.items() if k not in ("covered_s", "span_s")}
        r = runs.reassess(saved(d))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("whole-window completeness is not known for this older record", r["why"][0])
        self.assertEqual({x["completeness"] for x in r["rows"]}, {"unknown"})

    def test_complete_retained_coverage_supports_it(self):
        d = {**AUDIT, "covered_s": 100.0}
        r = runs.reassess(saved(d, series=[lab_point(t) for t in range(101, 201)], capture=COMPLETE))
        self.assertEqual((r["order"], r["rows"], r["why"]), ("supported", [], []))

    def test_a_hole_under_the_old_touching_tolerance(self):
        # #6 on a saved record: its summary says no holes (0.25 s tolerance), the series shows 0.2 s
        ser = [lab_point(t) for t in range(101, 151)] + [lab_point(151.2, t_from=150.2 + 0.2, dt=0.8)] + \
              [lab_point(t + 0.2) for t in range(151, 200)] + [lab_point(200.0, t_from=199.2, dt=0.8)]
        d = {**AUDIT, "covered_s": 99.8, "span_s": 100.0, "edge_gap_s": 0.0, "between_gap_s": 0.0,
             "edge_gaps": []}
        r = runs.reassess(saved(d, series=ser, capture=COMPLETE))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("0.2 s between counter intervals", r["why"][0])

    def test_a_scoped_claim_stands_with_only_its_ends_uncounted(self):
        text = ("Measured: in the counted intervals (81.0 s of the window's 100.0 s), 4050 messages with a Shared "
                "subscription, none first delivered after a later message of the same conversation; deliveries in "
                "19.0 s at the window's ends ... were not counted or classified, so the window's ends are not "
                "covered by this.")
        d = {**AUDIT, "counter_gap_s": 19.0, "counter_gaps_n": 1, "edge_gap_s": 19.0, "between_gap_s": 0.0,
             "anomalies_lower_bound": True}
        rows = [{**x, "lower_bound": True} for x in ROWS]
        r = runs.reassess(saved(d, text=text, rows=rows, series=[lab_point(t) for t in range(120, 201)],
                                capture=COMPLETE))
        self.assertEqual((r["order"], r["rows"]), ("supported", []))
        # an inner hole the summary missed (the old tolerance) refutes even the scoped claim
        ser = [lab_point(t) for t in range(120, 160)] + [lab_point(t + 0.2) for t in range(160, 200)]
        r = runs.reassess(saved(d, text=text, rows=rows, series=ser, capture=COMPLETE))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("in the counted intervals", r["why"][0])

    def test_unclassified_deliveries(self):
        d = {**AUDIT, "covered_s": 100.0, "unclassified": 7}
        r = runs.reassess(saved(d))
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("7 deliveries not checked", r["why"][0])
        # a pre-C31 record: its intervals cover the window, but their classification coverage is not kept
        d = {k: v for k, v in AUDIT.items() if k not in ("unclassified_unknown_s", "unclassified")}
        r = runs.reassess(saved({**d, "covered_s": 100.0}, series=[lab_point(t, unclassified=None)
                                                                   for t in range(101, 201)], capture=COMPLETE))
        self.assertEqual(r["order"], "unknown")
        self.assertIn("an unknown number of deliveries not checked over 100.0 s", r["why"][0])
        self.assertEqual(r["rows"][0]["completeness"], "unknown")
        # a rounded covered_s equal to span_s does not establish that no stretch went uncounted
        r = runs.reassess(saved({**AUDIT, "covered_s": 100.0}))
        self.assertEqual(r["order"], "unknown")

    def test_a_count_claim_and_no_claim(self):
        text = ("Measured: with a Shared subscription 12 of 4050 deliveries were first deliveries after a later "
                "message of the same conversation.")
        rows = [{**ROWS[0], "value": 12}]
        # round 17 (audit round 16, finding 3): checked against the window's own count, which says 12
        r = runs.reassess(saved({**AUDIT, "reordered": 12}, text=text, rows=rows))
        # round 18 (audit r17 2): the count agrees, but this window has a 19 s shortfall, so the exact
        # claim is not established: only at least 12 is
        self.assertEqual(r["order"], "not_supported")
        self.assertIn("only at least 12 is established", r["why"][0])
        self.assertEqual(r["rows"][0]["note"][:13], "at least 12: ")
        # the record's window counts 0: disputed, never "at least 12"
        r = runs.reassess(saved(AUDIT, text=text, rows=rows))
        self.assertEqual(r["order"], "not_supported")
        self.assertEqual((r["rows"][0]["completeness"], r["rows"][0]["lower_bound"]), ("disputed", None))
        r = runs.reassess(saved(AUDIT, text="Inconclusive: only 40 messages arrived, none first delivered out of "
                                            "order: too few to tell.", rows=[], outcome="inconclusive"))
        self.assertEqual((r["order"], r["rows"]), (None, []))
        r = runs.reassess({"id": "x", "verdict": {"outcome": "measured", "text": "Measured: something else."}})
        self.assertEqual((r["order"], r["rows"]), (None, []))

    def test_older_wordings(self):
        for text in ("Measured: 400 messages with a Shared subscription, none observed delivered after a later "
                     "message of the same conversation.",
                     "Measured: 400 messages with a Shared subscription, none out of order."):
            self.assertEqual(runs.reassess(saved(AUDIT, text=text, rows=[]))["order"], "not_supported", text)

    def test_a_new_record_from_the_judge(self):
        # the judge's own output saved and reassessed agrees with it
        ser = [lab_point(t) for t in range(101, 201)]
        m = order_measure(ser)
        out, text, items = runs.judge_order(m)
        rec = saved(m.summary("baseline"), text=text, rows=items, series=ser, capture=COMPLETE)
        self.assertEqual((out, runs.reassess(rec)["order"]), ("measured", "supported"))


# ---- #6 -------------------------------------------------------------------------------------

class IntervalUnionTest(unittest.TestCase):
    """#6: TOUCH_S is adjacency only; every positive uncovered stretch is a hole, overlaps never
    cancel one."""

    def test_the_audit_reproduction(self):
        # 99.8 s of a 100 s window counted, a 0.2 s internal hole at 150-150.2
        ser = [lab_point(t) for t in range(101, 151)] + [lab_point(t + 0.2) for t in range(151, 200)] + \
              [lab_point(200.0, t_from=199.2, dt=0.8)]
        d = measure(ser).summary("baseline")
        self.assertEqual((d["counter_gaps"], d["counter_gaps_n"], d["counter_gap_s"]), ([[150.0, 150.2]], 1, 0.2))
        self.assertTrue(d["anomalies_lower_bound"])
        out, text, _ = runs.judge_order(order_measure(ser))
        self.assertEqual(out, "inconclusive")
        self.assertNotIn("Measured: 5000", text)
        self.assertIn("0.2 s between counter intervals", text)

    def test_overlaps_never_cancel_a_hole(self):
        a, b = lab_point(110, t_from=100.0, dt=10.0), lab_point(112, t_from=109.5, dt=2.5)  # overlap 0.5 s
        c = lab_point(120, t_from=112.5, dt=7.5)  # hole 112-112.5
        self.assertEqual(runs.counter_gaps([a, b, c]), [[112.0, 112.5]])
        self.assertEqual(runs.gap_seconds(runs.counter_gaps([a, b, c])), 0.5)
        self.assertEqual(runs.covered([a, b, c]), 19.5)  # the overlap counted once
        # an interval nested inside another leaves no false hole after it
        self.assertEqual(runs.counter_gaps([a, lab_point(105, t_from=104.0, dt=1.0), lab_point(111, t_from=110.0)]),
                         [])

    def test_touching_is_still_adjacency_for_stalls(self):
        ser = [lab_point(101, acked=0, inflight=3), lab_point(102.1, t_from=101.1, dt=1.0, acked=0, inflight=3)]
        self.assertTrue(runs.touches(*ser))
        self.assertEqual(runs.counter_gaps(ser), [[101.0, 101.1]])


# ---- #5 / C51 ---------------------------------------------------------------------------------

class MonotonicAgesTest(unittest.TestCase):
    """#5: the runner admits connections, bookie facts and the other reading-time evidence by the
    lab's monotonic ages, the wall difference only where no age is given."""

    def test_the_audit_connection(self):
        c = {"connected": True, "conn_read_at": 999.0, "conn_read_age_s": 100.0}
        self.assertIsNone(runs.client_connected(c, 1000.0))
        self.assertTrue(runs.client_connected({**c, "conn_read_age_s": 1.0}, 1000.0))
        self.assertTrue(runs.client_connected({"connected": True, "conn_read_at": 999.0}, 1000.0))  # older lab
        self.assertIsNone(runs.client_connected({**c, "conn_read_age_s": None}, 1000.0))  # explicit unknown
        self.assertIsNone(runs.client_connected({"connected": True, "conn_read_at": 1001.0}, 1000.0))  # negative
        # a fresh monotonic age wins over a wall stamp a backward step put in the future
        self.assertTrue(runs.client_connected({**c, "conn_read_at": 1003.0, "conn_read_age_s": 0.5}, 1000.0))

    def test_bookie_facts(self):
        f = {"registered": True, "rw_read_at": 999.5, "rw_err": None, "rw_age_s": 100.0,
             "reachable": True, "port_read_at": 999.7, "port_err": None, "port_age_s": 0.3}
        srcs = {"bookie registry": {"stale_after": 10}, "bookie ports": {"stale_after": 10}}
        self.assertEqual(runs.bookie_now(f, 1000.0, srcs), (None, True))
        kept = runs.bookie_fact(f, 1000.0)
        self.assertEqual(kept[6:], [100.0, 0.3])
        reg = runs.fact_said(kept[0], kept[1], kept[2], 990.0, 1000.0, 10, kept[6])
        self.assertEqual(reg, (None, "read 100.0 s before the reading, older than its source's limit"))
        # an older record's six-column fact: the wall difference
        self.assertEqual(runs.fact_said(True, 999.5, None, 990.0, 1000.0, 10), (True, "yes"))

    def test_partitions_and_zookeeper(self):
        p = {"n": 0, "state": "owned", "owner": "broker-1", "ledger": 5, "ensemble": ["bookie-1"],
             "ledger_state": "OPEN", "ledger_error": None, "ledger_read_started": 998.0, "ledger_read_at": 999.0,
             "ledger_listed_at": 997.0, "ledger_listed_age_s": 3.0, "ledger_listing_error": None, "ledger_unresolved": 0,
             "ledger_read_age_s": 50.0, "backlog": 3, "stats_error": None, "stats_read_at": 999.5,
             "stats_read_age_s": 50.0}
        self.assertFalse(runs.ledger_ok(p, 1000.0))
        self.assertFalse(runs.backlog_ok(p, 1000.0))
        self.assertTrue(runs.ledger_ok({**p, "ledger_read_age_s": 1.0}, 1000.0))
        self.assertTrue(runs.backlog_ok({k: v for k, v in p.items() if k != "stats_read_age_s"}, 1000.0))
        m = {"name": "zk1", "serving": True, "read_at": 999.7, "read_age_s": 40.0, "error": None}
        self.assertEqual(runs.member_evidence(m, 1000.0, 3), (None, None))
        self.assertEqual(runs.member_evidence({**m, "read_age_s": 0.3}, 1000.0, 3), (True, 999.7))

    def reading(self, lab, **ages):
        r = base.FakeLab.reading(lab)
        for c in r["clients"]:
            c.setdefault("conn_read_age_s", ages.get("conn", 0.2))
        for f in r["bookies"].values():
            f.update(rw_age_s=ages.get("rw", 0.5), port_age_s=0.3)
        for p in r["partitions"]:
            p.update(claim_read_age_s=ages.get("claim", 0.6), lock_read_age_s=0.5, bundle_read_age_s=0.7,
                     ledger_read_age_s=1.0, stats_read_age_s=0.5)
        r["zk"]["regs_age_s"] = 0.5
        for m in r["zk"]["members"]:
            m["read_age_s"] = 0.3
        return r

    def test_compact_keeps_the_ages(self):
        lab = base.FakeLab(base.FakeClock())
        r = self.reading(lab, conn=100.0, claim=30.0)
        s = runs.compact(r, "observe")
        self.assertEqual({x[0]: (x[1], x[3]) for x in s["conn"]}, {"producer-1": (None, 100.0),
                                                                   "consumer-1": (None, 100.0)})
        self.assertEqual(s["bk"]["bookie-1"][6:], [0.5, 0.3])
        self.assertEqual(s["parts"][0][runs.P_CLAIM_AGE], 30.0)
        self.assertIn("the owner's claim read 30.0 s before the reading", runs.owner_evidence(s["parts"][0], s))
        self.assertEqual(s["zk"]["regs_age_s"], 0.5)
        self.assertEqual(s["zk"]["mem"][0][4], 0.3)
        json.dumps(s)  # a record stays JSON
        # the recovery check from the kept ages: stale by the monotonic age, whatever the wall stamps say
        since = r["t"] - 5
        self.assertIsNone(runs.clients_back(s, since)["ok"])
        lab2 = base.FakeLab(base.FakeClock())
        s2 = runs.compact(self.reading(lab2, rw=60.0), "after")
        got = runs.bookie_back(s2, {"name": "bookie-1"}, r["t"] - 5)
        self.assertIsNone(got[1]["ok"])
        self.assertIn("read 60.0 s before the reading", got[1]["observed"])

    def test_preconditions_through_the_runner(self):
        lab = base.FakeLab(base.FakeClock())
        lab.reading = lambda: self.reading(lab, conn=100.0)
        with tempfile.TemporaryDirectory() as d:
            runner = runs.Runner(lab, runs.Store(d), clock=lab.clock if hasattr(lab, "clock") else base.FakeClock())
            lab.runner = runner
            rec = runner.get(runner.start("graceful", background=False))
        failed = {c["name"] for c in rec["preconditions"] if not c["ok"]}
        self.assertIn("clients connected", failed)


# ---- #10 ------------------------------------------------------------------------------------

class ScaleIntervalTest(unittest.TestCase):
    """#10: "in between" counts only the unloads between the join and the first ownership."""

    @staticmethod
    def owning_at(t):
        """A compact reading at t: broker-3 joined, owning every partition with its lock, all fresh."""
        r = base.FakeLab(base.FakeClock()).reading()
        r["t"] = t
        r["sources"] = {k: {**v, "read_at": t} for k, v in r["sources"].items()}
        for p in r["partitions"]:
            p.update(owner="broker-3", lock_owner="broker-3", lock_read_at=t - 0.5, claim_read_at=t - 0.6,
                     bundle_read_at=t - 0.7)
        r["brokers"] = ["broker-1", "broker-2", "broker-3"]
        return runs.compact(r, "observe")

    def test_the_audit_fixture(self):
        # joins and is observed owning at 101; one unload at 139; observation ends at 140
        run = runs.Run("20260101-000000-abcd", runs.SPECS["scale"], "", {}, 0)
        run.marks.update(baseline=80.0, inject=100.0, restore=140.0, end=150.0)
        run.target = {"brokers_before": ["broker-1", "broker-2"], "count": 2}
        run.samples = [self.owning_at(101.0)]
        run.events = [{"id": 1, "t": 139.0, "kind": "action", "msg": "x",
                       "action": {"kind": "unload", "scope": "namespace", "target": "ns", "accepted": True,
                                  "status": 204}}]
        out, text, items = runs.judge_scale(runs.Measure(run))
        self.assertEqual(out, "measured")
        self.assertIn("first observed owning", text)
        self.assertIn("in between, 0 unloads were requested", text)
        row = next(i for i in items if i["name"].startswith("unloads requested"))
        self.assertEqual(row["name"], "unloads requested from the lab between its joining and its first observed "
                                      "ownership")
        self.assertEqual(row["value"], 0)
        # one before the first ownership is counted
        run.events[0]["t"] = 100.5
        run.samples = [self.owning_at(100.4), self.owning_at(101.0)]
        run.samples[0]["brokers"] = ["broker-1", "broker-2", "broker-3"]
        run.samples[0]["parts"] = []
        out, text, items = runs.judge_scale(runs.Measure(run))
        self.assertIn("in between, 1 unload was requested", text)

    def test_never_owning_names_the_whole_interval(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["scale"], "", {}, 0)
        run.marks.update(baseline=80.0, inject=100.0, restore=140.0, end=150.0)
        run.target = {"brokers_before": ["broker-1", "broker-2"], "count": 2}
        s = self.owning_at(101.0)
        s["parts"] = []
        run.samples = [s]
        run.events = [{"id": 1, "t": 139.0, "kind": "action", "msg": "x",
                       "action": {"kind": "unload", "scope": "namespace", "accepted": True, "status": 204}}]
        out, text, items = runs.judge_scale(runs.Measure(run))
        row = next(i for i in items if i["name"].startswith("unloads requested"))
        self.assertEqual((row["name"], row["value"]),
                         ("unloads requested from the lab between its joining and the end of observation", 1))


# ---- #12 ------------------------------------------------------------------------------------

class PauseWordingTest(unittest.TestCase):
    def test_no_sigstop_for_docker_pause(self):
        spec = runs.SPECS["freeze"]
        words = json.dumps(spec.public())
        self.assertNotIn("SIGSTOP", words)
        self.assertIn("cgroup freezer", words)
        self.assertIn("no signal", words)


if __name__ == "__main__":
    unittest.main()
