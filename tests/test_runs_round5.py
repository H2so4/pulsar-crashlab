"""Round 5 audit regressions for runs.py: node identity across "(last known)" labels (#1, C14),
exact counter deltas (#2, C13), edge-only and degenerate windows (#3), quorum from each member's
own evidence (#4), bookie facts from their own generation (#5, C18), registration absent is not a
session ended (#10), partition silence bounds (#12), read-backs spanning the restore (#14), fault
instance ids (#15, C15), the slow-bookie quorum bound to the target's ledger (#16) and the expected
container id sent with a fault (#13, C16)."""

import unittest

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round4 import fsample

T0 = base.T0
LK = " (last known)"


def part(n, owner, t, lock_owner=None, ens=None, claimed=None):
    """A compact partition owned by `owner`, its lock held by lock_owner (default the owner)."""
    lo = owner if lock_owner is None else lock_owner
    return [n, "owned", owner, 10, ens, 0, 0, "x", True, "OPEN" if ens else None, t - 1 if ens else None, None,
            lo, t - 0.5, claimed, t - 0.6, t - 1.5 if ens else None, None, t - 0.7, None, None]


def reading_with(lab, mutate):
    r = lab.reading()
    mutate(r)
    return r


class IdentityTest(base.Fixture):
    """#1 and C14: a label gaining or losing " (last known)" is the same node everywhere."""

    def compact_at(self, t, owner_label):
        def relabel(r):
            r["t"] = t
            r["sources"] = {k: {**v, "read_at": t} for k, v in r["sources"].items()}
            for p in r["partitions"]:
                p.update(owner=owner_label, lock_owner="broker-2", lock_read_at=t - 0.5, claim_read_at=t - 0.6)
            r["brokers"] = ["broker-1", owner_label]
        return runs.compact(reading_with(self.lab, relabel), "observe")

    def test_a_relabel_is_neither_a_handover_nor_an_owner_move(self):
        # the audit's reproduction: broker-1 becomes "broker-1 (last known)"; here broker-2, which owns all
        for p in self.lab.parts.values():
            p[1] = "broker-2"
        s = [self.compact_at(100.0 + i, "broker-2" if i % 2 == 0 else "broker-2" + LK) for i in range(6)]
        self.assertEqual({p[runs.P_OWNER] for x in s for p in x["parts"]}, {"broker-2"})
        self.assertEqual(s[1]["last_known"], ["broker-2"])
        self.assertIsNone(runs.handover(s, "broker-2", [0, 1, 2], 99.0)["at"])
        self.assertEqual(runs.owner_move_counts(s, 99.0), {"inside": 0, "straddling": 0})

    def test_a_relabel_is_not_a_joining_broker(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["scale"], "", {}, 0)
        run.marks.update(baseline=80.0, inject=100.0, restore=140.0, end=150.0)
        run.target = {"brokers_before": ["broker-1", "broker-2"], "count": 2}
        run.samples = [self.compact_at(100.0 + i, "broker-2" + LK) for i in range(1, 10)]
        m = runs.Measure(run)
        self.assertEqual(runs.judge_scale(m)[0], "inconclusive")
        self.assertIsNone(runs.done_scale(m))

    def test_an_unchanged_ensemble_with_a_relabelled_bookie_still_has_it(self):
        def relabel(r):
            for p in r["partitions"]:
                p["ensemble"] = ["bookie-1" + LK, "bookie-2"]
        s = [runs.compact(reading_with(self.lab, relabel), "observe")]
        s[0]["t"] = s[0]["parts"][0][runs.P_LREAD] + 1
        w = runs.ensemble_watch(s, "bookie-1", [0, 1, 2], s[0]["t"] - 5)
        self.assertIsNone(w["out_at"])
        self.assertEqual(w["holding"], [0, 1, 2])

    def test_registrations_recovery_and_locks_compare_names(self):
        def relabel(r):
            r["brokers"] = ["broker-1", "broker-2" + LK]
            r["zk"]["regs"] = {k + LK: v for k, v in r["zk"]["regs"].items()}
            for p in r["partitions"]:
                p["lock_owner"] = p["owner"] + LK
        r = reading_with(self.lab, relabel)
        self.assertTrue(all(runs.lock_ok(p, r) for p in r["partitions"]))
        s = runs.compact(r, "restore")
        self.assertIn("broker-2", s["zk"]["regs"])
        c = {c["name"]: c["ok"] for c in runs.broker_back(s, {"name": "broker-2"}, r["t"] - 2, zk_reg=True)}
        self.assertTrue(c["broker-2 registered"])
        self.assertTrue(c["broker-2 registered in ZooKeeper again"])
        self.assertEqual(runs.reg_gone([s], "broker-2", 0)[0], s["zk"]["regs_at"])

    def test_target_found_under_a_last_known_label(self):
        def relabel(r):
            r["broker_identity"] = {k + LK if k == "broker-2" else k: v for k, v in r["broker_identity"].items()}
            for p in r["partitions"]:
                if p["owner"] == "broker-2":
                    p["owner"] = "broker-2" + LK
        t, checks = runs.choose_broker(reading_with(self.lab, relabel), {})
        self.assertEqual((t["name"], t["partitions"], t["container_id"]), ("broker-2", [0, 1], "c0ffee2"))


class CountsTest(unittest.TestCase):
    """#2 and C13: totals from the exact integer deltas, never from rounded rates."""

    def test_counts_are_exact_where_rates_round(self):
        # the audit's reproductions: 300 acks over 300 ticks of 1.006 s; 16000 over 1.00049 s
        ser = [{"t": 100 + i * 1.006, "dt": 1.006, "acked": round(1 / 1.006, 2), "counts": {"acked": 1}}
               for i in range(300)]
        self.assertEqual(runs.total(ser, "acked"), 300)
        self.assertFalse(runs.approx(ser))
        old = [{k: v for k, v in p.items() if k != "counts"} for p in ser]
        self.assertEqual(runs.total(old, "acked"), 299)  # what the rates alone rebuild
        self.assertTrue(runs.approx(old))
        p = {"t": 1.0, "dt": 1.00049, "acked": round(16000 / 1.00049, 2), "counts": {"acked": 16000}}
        self.assertEqual(runs.total([p], "acked"), 16000)

    def test_one_error_in_a_long_tick_is_not_erased(self):
        p = {"t": 301.0, "dt": 201.0, "acked": 0.0, "errors": round(1 / 201, 2), "inflight": 0,
             "counts": {"acked": 0, "errors": 1}}
        self.assertEqual(p["errors"], 0.0)  # the rate rounded it away
        self.assertEqual(runs.total([p], "errors"), 1)
        self.assertTrue(runs.pending(p))
        self.assertEqual(runs.longest_gap([p], "acked", runs.pending), (201.0, True))

    def test_a_null_count_is_unknown_not_zero(self):
        p = {"t": 2.0, "dt": 1, "acked": 5.0, "errors": None, "counts": {"acked": 5, "errors": None}}
        self.assertIsNone(runs.total([p], "errors"))
        self.assertFalse(runs.known(p, "errors"))

    def test_rebuilt_totals_say_about(self):
        d = {"acked": 299, "approx": True}
        self.assertEqual(runs.qty(d, "acked"), "about 299")
        self.assertEqual(runs.qty({"acked": None}, "acked"), "an unknown number of")
        self.assertIn("rebuilt from per-second rates", runs.traffic_items({
            **d, "errors": 0, "recv": 0, "recv_errors": 0, "publish_stall_s": 0.0, "publish_stall_ongoing": False,
            "consume_stall_s": 0.0, "publish_ms": {"p50": None, "p99": None, "kept": 0, "n": 0}})[0]["note"])


class WindowTest(unittest.TestCase):
    """#3: a window with no counter interval wholly inside it measures nothing."""

    def measure(self, verified, series):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks.update(baseline=80.0, inject=100.0, effect=100.0, inject_done=100.2, restore=140.0, end=150.0)
        run.mono.update(run.marks)
        run.series = series
        run.rec["actions"] = [{"request": {"path": "/fault", "body": {"what": "broker", "n": 2}}}]
        m = runs.Measure(run, ["broker-2"])
        m.effect = {"covered": True, "verified_from": verified[0], "verified_to": verified[1], "labels": ["broker-2"],
                    "requested": [100.0, 140.0], "bad": None}
        return m

    def test_edge_only_coverage_is_not_a_measured_zero(self):
        # the audit's reproduction: verified window 101 to 103.1, one counter interval 100 to 104
        series = [{"t": float(t), "dt": 1.0, "acked": 50.0, "errors": 0.0, "recv": 50.0, "inflight": 3,
                   "counts": {"acked": 50, "errors": 0, "recv": 50}} for t in range(81, 100)]
        series.append({"t": 104.0, "dt": 4.0, "acked": 0.0, "errors": 0.0, "recv": 0.0, "inflight": 200,
                       "counts": {"acked": 0, "errors": 0, "recv": 0}})
        m = self.measure((101.0, 103.1), series)
        d = m.summary("during")
        self.assertEqual((d["seconds"], d["covered_s"]), (0, 0))
        self.assertEqual((d["acked"], d["errors"], d["publish_stall_s"]), (None, None, None))
        self.assertIn("no counter interval of the lab's clients lies wholly inside", runs.gaps(m))

    def test_ongoing_is_at_the_last_counted_second_not_the_window_end(self):
        series = [{"t": float(t), "dt": 1.0, "acked": 0.0 if t > 110 else 50.0, "errors": 0.0, "recv": 50.0,
                   "inflight": 200, "counts": {"acked": 0 if t > 110 else 50, "errors": 0, "recv": 50}}
                  for t in range(81, 121)]
        m = self.measure((101.0, 119.6), series)
        d = m.summary("during")
        self.assertTrue(d["publish_stall_ongoing"])
        self.assertEqual(d["counted_to"], 119.0)
        self.assertIn("still stalled at the last counted second, 0.6 s before the end of the window",
                      runs.ongoing_phrase(d))

    def test_a_degenerate_no_quorum_stretch_is_inconclusive(self):
        """A loss first seen at the verified window's last instant leaves nothing to count."""
        lab_series = [{"t": float(t), "dt": 1.0, "acked": 50.0, "errors": 0.0, "recv": 50.0, "inflight": 3,
                       "counts": {"acked": 50, "errors": 0, "recv": 50}} for t in range(81, 150)]
        run = runs.Run("20260101-000000-abcd", runs.SPECS["zk"], "", {}, 0)
        run.marks.update(baseline=80.0, inject=100.0, effect=100.0, inject_done=100.2, restore=140.0, end=150.0)
        run.mono.update(run.marks)
        run.series = lab_series

        def mem(t, down):
            return [["zk1", False if down else True, t - 0.2, None], ["zk2", False if down else True, t - 0.2, None],
                    ["zk3", True, t - 0.2, None]]
        run.samples = [{"t": float(t), "stale": [], "at": {}, "zk": {"mem": mem(float(t), t >= 120)}}
                       for t in range(81, 150)]
        m = runs.Measure(run)
        m.effect = {"covered": True, "verified_from": 101.0, "verified_to": 119.8, "labels": ["zk1", "zk2"],
                    "requested": [100.0, 140.0], "bad": None}
        self.assertEqual(runs.zk_outage(run.samples, 101.0, 119.8)[0], 119.8)
        outcome, text, _ = runs.judge_zk(m)
        self.assertEqual(outcome, "inconclusive")
        self.assertIn("no counter interval of the lab's clients lies wholly inside the 0.0 s stretch", text)


class QuorumEvidenceTest(unittest.TestCase):
    """#4: every quorum judgement from each member's own qualified evidence."""

    def test_old_member_negatives_do_not_establish_a_loss(self):
        # the audit's reproduction: member negatives read at 99, the collector completed at 110, window 100-115
        s = {"t": 110.0, "stale": [], "at": {"zookeeper": 110.0},
             "zk": {"up": False, "mem": [["zk1", False, 99.0, None], ["zk2", False, 99.0, None],
                                         ["zk3", None, None, None]]}}
        self.assertEqual(runs.zk_outage([s], 100.0, 115.0), (None, None, None))
        s["zk"]["mem"][0][2] = s["zk"]["mem"][1][2] = 109.0
        self.assertEqual(runs.zk_outage([s], 100.0, 115.0)[0], 109.0)

    def test_a_leader_answer_or_a_majority_shows_a_quorum(self):
        self.assertEqual(runs.quorum_seen([["a", True, 5.0, "leader"], ["b", None, None, None],
                                           ["c", None, None, None]]), (True, 5.0))
        self.assertEqual(runs.quorum_seen([["a", True, 5.0, "follower"], ["b", True, 6.0, None],
                                           ["c", None, None, None]]), (True, 6.0))
        self.assertEqual(runs.quorum_seen([["a", True, 5.0, "follower"], ["b", False, 6.0, None],
                                           ["c", None, None, None]]), (None, None))

    def test_stale_process_down_is_not_evidence(self):
        m = {"name": "zk2", "serving": None, "error": "refused",
             "process_down": {"read_back_at": 1.0, "max_age_s": 25.0, "read_back_mono_age_s": 999.0, "current": False}}
        self.assertIsNone(runs.member_serving(m, 1000.0, 3))
        m["process_down"].update(read_back_mono_age_s=2.0, current=True)
        self.assertEqual(runs.member_evidence(m, 1000.0, 3), (False, 1.0))  # current, dated by its read-back (D1)
        m["process_down"]["read_back_mono_age_s"] = None  # an age not known is not current
        self.assertIsNone(runs.member_serving(m, 1000.0, 3))

    def test_recovery_quorum_comes_from_members_read_after_the_restore(self):
        s = {"t": 110.0, "stale": [], "at": {"zookeeper": 109.9},
             "zk": {"up": True, "mem": [["zk1", True, 99.0, "leader"], ["zk2", True, 99.0, None],
                                        ["zk3", True, 109.5, None]]}}
        c = {c["name"]: c["ok"] for c in runs.zk_back(s, {}, 100.0)}
        self.assertIsNone(c["ZooKeeper has a quorum"])  # the composite said up; the members after it do not show it
        s["zk"]["mem"][1][2] = 109.6
        self.assertTrue({c["name"]: c["ok"] for c in runs.zk_back(s, {}, 100.0)}["ZooKeeper has a quorum"])


class BookieFactTest(base.Fixture):
    """#5 and C18: the target bookie's facts from their own generation, error-free, after the restore."""

    def sample(self, **fact):
        r = self.lab.reading()
        r["bookies"]["bookie-1"].update(fact)
        return runs.compact(r, "restore")

    def back(self, s, since):
        return {c["name"]: c for c in runs.bookie_back(s, {"name": "bookie-1"}, since)}

    def test_facts_read_before_the_restore_show_nothing(self):
        t = self.clock.t
        c = self.back(self.sample(rw_read_at=t - 5, port_read_at=t - 5), t - 2)
        self.assertIsNone(c["bookie-1 registered writable"]["ok"])
        self.assertIn("not after it", c["bookie-1 registered writable"]["observed"])
        self.assertIsNone(c["bookie-1 data port answering"]["ok"])
        c = self.back(self.sample(), t - 2)
        self.assertTrue(c["bookie-1 registered writable"]["ok"])
        self.assertTrue(c["bookie-1 data port answering"]["ok"])

    def test_a_fact_read_with_an_error_is_unknown(self):
        t = self.clock.t
        c = self.back(self.sample(rw_err="registry timeout", port_err="timed out", reachable=None), t - 2)
        self.assertIn("registry timeout", c["bookie-1 registered writable"]["observed"])
        self.assertIsNone(c["bookie-1 registered writable"]["ok"])
        self.assertIsNone(c["bookie-1 data port answering"]["ok"])
        self.assertIsNone(self.sample(rw_err="x")["rw"])

    def test_a_failing_source_is_not_fresh(self):
        r = self.lab.reading()
        r["sources"]["bookie registry"]["err"] = "HTTP 500"
        s = runs.compact(r, "restore")
        self.assertFalse(runs.fresh(s, "bookie registry"))
        c = self.back(s, self.clock.t - 2)
        self.assertIsNone(c["bookie-1 registered writable"]["ok"])

    def test_a_failing_source_blocks_the_start(self):
        real = self.lab.reading

        def failing():
            r = real()
            r["sources"]["admin"]["err"] = "HTTP 503"
            return r
        self.lab.reading = failing
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")
        got = {c["name"]: c["observed"] for c in rec["preconditions"] if not c["ok"]}
        self.assertEqual(got["readings fresh"], {"admin": "latest read failed: HTTP 503"})


class RegistrationWordingTest(base.Fixture):
    """#10: a missing registration is not a session shown to have ended."""

    def test_fencing_never_claims_the_session_ended(self):
        base.IsolationRunTest.script(self)
        text = self.run_exp("isolation")["verdict"]["text"]
        self.assertIn("Fencing evidence", text)
        self.assertIn("its ZooKeeper registration was absent (whether its original session ended is not observed",
                      text)
        self.assertNotIn("session was gone", text)
        self.assertNotIn("had ended", runs.holders_phrase(["no broker"]))


class SilenceTest(unittest.TestCase):
    """#12: the longest silence from timing that can show it, with its bounds and its rule."""

    def run_acks(self, times, part=7):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks["baseline"] = 0.0
        runner = types_runner(run)
        for t in times:
            runner.on_ack(t, part, 3, 5.0)
        return run.ack_secs

    def test_a_gap_inside_one_second_is_measured(self):
        # the audit's reproduction: acks at 100.01, 100.99, 101.01, window 100 to 101.1
        acks = self.run_acks([100.01, 100.99, 101.01])
        got = runs.partition_silence(acks, 100.0, 101.1)
        self.assertEqual((got["s"], got["exact"], got["partition"]), (1.0, True, 7))  # 0.98, rounded once
        self.assertEqual(got["lead_not_judged"], [7])
        self.assertIn("judged from t0 only for a partition acknowledged within 5 s before the window", got["rule"])

    def test_out_of_order_acks_give_a_lower_bound(self):
        acks = self.run_acks([99.5, 100.01, 100.99, 100.5, 101.01])
        got = runs.partition_silence(acks, 100.0, 101.1)
        self.assertFalse(got["exact"])
        self.assertEqual(got["s_max"], 1.0)
        self.assertIn("at least", runs.silence_s(got))

    def test_the_lead_before_a_first_ack_is_not_judged(self):
        acks = self.run_acks([119.0, 119.5])
        got = runs.partition_silence(acks, 100.0, 120.0)
        self.assertEqual((got["s"], got["lead_not_judged"]), (0.5, [7]))
        acks = self.run_acks([97.0, 119.0])  # acknowledged 3 s before the window: judged from its start
        self.assertEqual(runs.partition_silence(acks, 100.0, 120.0)["s"], 19.0)

    def test_unrounded_gaps_are_compared(self):
        acks = {1: {3: {100: [100.0, 100.0, 0.0, True], 101: [101.04, 101.04, 0.0, True]}},
                2: {3: {100: [100.0, 100.0, 0.0, True], 101: [101.06, 101.06, 0.0, True]}}}
        self.assertEqual(runs.partition_silence(acks, 99.0, 101.07)["partition"], 2)


def types_runner(run):
    """A Runner with `run` current, without a lab."""
    r = runs.Runner.__new__(runs.Runner)
    import threading
    r._lock, r.current = threading.Lock(), run
    return r


class SpanningReadBackTest(unittest.TestCase):
    """#14: a read-back must start and complete inside the window, and before its list."""

    def test_a_check_spanning_the_restore_does_not_bracket(self):
        # the audit's reproduction: checks 101-102 and 120-145, requested 100-140, listed at 150
        checks = [{"start": 101.0, "done": 102.0, "ok": True, "detail": ""},
                  {"start": 120.0, "done": 145.0, "ok": True, "detail": ""}]
        eff = runs.fault_effect([fsample(150, {"x": checks})], ["x"], 100, 140, 100.5)
        self.assertFalse(eff["covered"])
        self.assertIsNone(eff["verified_to"])

    def test_a_check_completed_after_its_list_is_rejected(self):
        checks = [{"start": 101.0, "done": 102.0, "ok": True, "detail": ""},
                  {"start": 110.0, "done": 125.0, "ok": True, "detail": ""}]
        eff = runs.fault_effect([fsample(120, {"x": checks})], ["x"], 100, 140, 100.5)
        self.assertEqual(eff["rejected_future"], 1)
        self.assertFalse(eff["covered"])


class InstanceIdTest(unittest.TestCase):
    """#15 and C15: one immutable id per fault instance; missing identity never joins."""

    def test_missing_ids_never_join(self):
        self.assertFalse(runs.same_instance({"instance": None}, {"instance": None}))
        self.assertFalse(runs.same_instance({"instance": "a:1"}, {"instance": None}))
        self.assertTrue(runs.same_instance({"instance": "a:1"}, {"instance": "a:1", "since": 2.0}))

    def test_history_is_matched_by_id(self):
        hist = {"ended": [{"label": "x", "since": 1.0, "instance": "a:1", "ended": "expired"},
                          {"label": "x", "since": 1.0, "ended": "restored"}]}
        self.assertEqual(runs.ended_record(hist, "x", "a:1")["ended"], "expired")
        self.assertIsNone(runs.ended_record(hist, "x", None))

    def test_listed_without_an_id_is_unidentified(self):
        s = [fsample(t, {"x": [11.0, 21.0]}, instance=None) for t in range(22, 30)]
        eff = runs.fault_effect(s, ["x"], 10, 30, 10.5)
        self.assertFalse(eff["covered"])
        self.assertIn("listed it without an instance id", eff["why"])

    def test_the_reply_keeps_the_id(self):
        got = runs.injected_instances({"fault": {"label": "x", "since": 3.0, "instance": "inc:4"}})
        self.assertEqual(got, {"x": {"since": 3.0, "instance": "inc:4"}})


class SlowBookieQuorumTest(base.Fixture):
    """#16: E, Qw and Qa only from an open ledger whose ensemble holds the target."""

    def test_a_quorum_of_another_ledger_blocks_the_start(self):
        self.lab.quorum = {"ledger": 99, "E": 3, "Qw": 3, "Qa": 2}
        rec = self.run_exp("slow-bookie", params={"delay_ms": 200})
        self.assertEqual(rec["state"], "aborted")
        got = {c["name"]: c["observed"] for c in rec["preconditions"] if not c["ok"]}
        self.assertIn("not the open ledger of any partition", got["write and ack quorum of the target's own open ledger read"])

    def test_the_verdict_names_the_ledger_it_describes(self):
        lab = self.lab
        lab.at(0, lambda: setattr(lab, "lat_ms", 205.0))
        lab.after_restore(0, lambda: setattr(lab, "lat_ms", 5.0))
        rec = self.run_exp("slow-bookie", params={"delay_ms": 200})
        text = rec["verdict"]["text"]
        self.assertIn("E=2, Qw=2, Qa=2 (ledger 10, the open ledger of partitions [0]; the quorums of partitions "
                      "[1, 2]'s ledgers were not read and may differ)", text)

    def test_a_target_without_a_container_id_sends_none(self):
        body = runs.fault("delay", 50)({"what": "bookie", "n": 1}, {"delay_ms": 200})["body"]
        self.assertNotIn("expect_id", body)
        body = runs.fault("kill", 50)({"what": "broker", "n": 2, "container_id": "abc"}, {})["body"]
        self.assertEqual(body["expect_id"], "abc")


if __name__ == "__main__":
    unittest.main()


class PartitionQuorumTest(unittest.TestCase):
    """The observer reads E/Qw/Qa per partition's newest ledger: bind each target partition by its
    own read, and refuse to describe one write path when they differ."""

    def reading(self, quorums):
        from pulsarlab import runs
        parts = []
        for n, (ledger, q) in quorums.items():
            p = {"n": n, "ledger": ledger, "state": runs.OWNED, "quorum": q}
            parts.append(p)
        return {"t": 100.0, "partitions": parts, "quorum": None}

    def test_each_partition_bound_by_its_own_read(self):
        from pulsarlab import runs
        def q(led, e=2):
            return {"ledger": led, "E": e, "Qw": 2, "Qa": 2, "read_at": 99.0, "error": None}
        r = self.reading({0: (10, q(10)), 1: (11, q(11)), 2: (12, None)})
        with unittest.mock.patch.object(runs, "ledger_ok", lambda p, now: True):
            got, why = runs.bound_quorum(r, [0, 1, 2])
            self.assertEqual((got["E"], got["partitions"], got["not_read"]), (2, [0, 1], [2]))
            self.assertIn("the same in each of the 2 open ledgers", runs.quorum_said(got))
            r = self.reading({0: (10, q(10)), 1: (11, q(11, e=3))})
            got, why = runs.bound_quorum(r, [0, 1])
            self.assertIsNone(got)
            self.assertIn("different quorums", why)

    def test_a_read_of_another_ledger_or_with_an_error_does_not_bind(self):
        from pulsarlab import runs
        r = self.reading({0: (10, {"ledger": 9, "E": 2, "Qw": 2, "Qa": 2, "read_at": 99.0, "error": None}),
                          1: (11, {"ledger": 11, "E": 2, "Qw": 2, "Qa": 2, "read_at": 99.0, "error": "boom"})})
        with unittest.mock.patch.object(runs, "ledger_ok", lambda p, now: True):
            got, why = runs.bound_quorum(r, [0, 1])
        self.assertIsNone(got)


class ZkLiveOutageTest(unittest.TestCase):
    """Live zk run (round 6): zk1 and zk2 stopped, and zk3 answering "not serving" itself. Process-down
    evidence keeps its read-back's own time (D1): a read-back completed before the verified window
    opens is not in it; one completed at its (closed) start is."""

    def test_bracketing_read_back_evidence_and_a_not_serving_answer_count(self):
        pd = {"fault": "zk1", "kind": "stop", "read_back_at": 100.50, "max_age_s": 25.0,
              "read_back_mono_age_s": 3.0, "current": True}
        members = [{"name": "zk1", "serving": None, "error": "refused", "process_down": pd},
                   {"name": "zk2", "serving": None, "error": "refused", "process_down": {**pd, "fault": "zk2"}},
                   {"name": "zk3", "serving": False, "error": None, "note": "mntr: not serving", "read_at": 103.4}]
        mem = [[m["name"], *runs.member_evidence(m, 103.6, 3)] for m in members]
        self.assertEqual([x[1:3] for x in mem], [[False, 100.5], [False, 100.5], [False, 103.4]])
        # the read-backs predate the window: not observations in it
        self.assertEqual(runs.quorum_seen([x + [None] for x in mem], runs.Closed(100.55), 111.2), (None, None))
        # completed exactly at the window's closed start: observations in it
        self.assertEqual(runs.quorum_seen([x + [None] for x in mem], runs.Closed(100.5), 111.2), (False, 100.5))
        # an open start (the injection) excludes what happened at its instant
        self.assertEqual(runs.quorum_seen([x + [None] for x in mem], 100.5, 111.2), (None, None))
