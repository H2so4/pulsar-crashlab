"""Round 4 audit regressions for runs.py: a fault's effect judged only between read-backs that
bracket it (#1), complete check histories and fault instances (#2, contract C10), per-member and
per-client freshness in preconditions and recovery (#4, C12), and the Docker identity of a broker
target (#11, C9)."""

import unittest

from pulsarlab import runs
from tests import test_runs as base

T0 = base.T0


def chk(at, ok=True, detail="in place"):
    return {"start": at, "done": at, "ok": ok, "detail": detail}


def fsample(t, faults, fat=None, since=1.0, inc=None, phase="active", gaps=None, stale=(), instance=""):
    """A compact reading listing `faults` ({label: [read-back times or compact checks]}), the list
    read at `fat` (default t). instance: the ops helper's instance id (C15); by default one per
    since; None: listed without one."""
    iid = f"i@{since}" if instance == "" else instance
    obs = {lb: {"since": since, "inc": inc, "instance": iid, "phase": phase,
                "checks": [c if isinstance(c, dict) else chk(c) for c in cs], "gaps": list((gaps or {}).get(lb, []))}
           for lb, cs in faults.items()}
    return {"t": t, "stale": list(stale), "at": {"faults": t if fat is None else fat}, "faults": list(faults),
            "fault_obs": obs}


def listing(times, upto, label="x", **kw):
    """One list a second from 11 to `upto`, each showing every read-back taken by then."""
    return [fsample(t, {label: [c for c in times if c <= t]}, **kw) for t in range(11, upto)]


class BracketedCoverageTest(unittest.TestCase):
    """#1: exposure needs two read-backs bracketing it; a point check never establishes it."""

    def test_a_single_check_never_establishes_exposure(self):
        eff = runs.fault_effect(listing([11.0], 60), ["x"], 10, 60, 10.5)
        self.assertFalse(eff["covered"])
        self.assertIsNone(eff["verified_from"])
        self.assertIn("only one read-back found it in place: a single check does not show it held", eff["why"])

    def test_two_read_backs_bracket_the_verified_window_and_state_the_assumption(self):
        # the audit's reproduction: checks at 101 and 120 for the requested window 100 to 140
        s = [fsample(t, {"x": [c for c in (101.0, 120.0) if c <= t]}) for t in range(101, 140)]
        eff = runs.fault_effect(s, ["x"], 100, 140, 100.5)
        self.assertTrue(eff["covered"])
        self.assertEqual((eff["verified_from"], eff["verified_to"]), (101.0, 120.0))
        self.assertEqual(eff["assumption"], "in place at read-backs at most 19.0 s apart; continuity between them assumed; "
                         + runs.VERIFIED_WINDOW)
        self.assertIsNone(eff["bad"])  # the last 20 s are within the bound: not a gap, but not verified either

    def test_read_backs_further_apart_than_the_bound_do_not_bracket(self):
        eff = runs.fault_effect(listing([11.0, 49.0], 55), ["x"], 10, 55, 10.5)
        self.assertFalse(eff["covered"])
        self.assertIn("no read-back for 38.0 s", eff["bad"]["detail"])

    def test_group_is_the_intersection_of_bracketed_coverage(self):
        s = [fsample(t, {"a": [c for c in (11.0, 21.0, 31.0) if c <= t],
                         "b": [c for c in (12.0, 22.0) if c <= t]}) for t in range(11, 40)]
        eff = runs.fault_effect(s, ["a", "b"], 10, 40, 10.5)
        self.assertEqual((eff["verified_from"], eff["verified_to"]), (12.0, 22.0))
        s = [fsample(t, {"a": [c for c in (11.0, 15.0) if c <= t], "b": [c for c in (20.0, 30.0) if c <= t]})
             for t in range(11, 35)]
        eff = runs.fault_effect(s, ["a", "b"], 10, 35, 10.5)
        self.assertFalse(eff["covered"])
        self.assertIn("never verified in place together", eff["why"])

    def test_first_bracket_too_late_after_the_injection_is_not_covered(self):
        eff = runs.fault_effect(listing([40.0, 50.0], 60), ["x"], 10, 60, 10.5)
        self.assertFalse(eff["covered"])
        self.assertIn("first verified in place together only +30.0 s", eff["why"])

    def run_with(self, checks, series, parts_at):
        """A kill run's Measure over hand-built samples: injection 100, restore 140, read-backs at
        `checks`; `parts_at(t)` -> owner of partition 0 at t; `series` -> per-second points."""
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks.update(baseline=80.0, inject=100.0, effect=100.0, inject_done=100.5, restore=140.0, end=150.0)
        run.mono.update(baseline=80.0, inject=100.0, effect=100.0, inject_done=100.5, restore=140.0, end=150.0)
        run.target = {"name": "b2", "partitions": [0], "part_bundles": ["0x0"], "ledgers": {0: 10}}
        for t in range(81, 151):
            owner = parts_at(t)
            p = [0, "owned", owner, 10, None, 0, 0, "0x0", True, None, None, None, owner, t - 0.5, None, t - 0.6, None]
            s = fsample(t, {"broker-2": [c for c in checks if c <= t]} if 100 < t <= 140 else {})
            s.update(at={"admin": t, "faults": t}, parts=[p], zk={"regs": {}, "regs_at": None, "up": True})
            run.samples.append(s)
        run.series = [series(t) for t in range(81, 151)]
        run.rec["actions"] = [{"request": {"path": "/fault", "body": {"what": "broker", "n": 2}}}]
        return runs.Measure(run, ["broker-2"])

    def test_evidence_outside_the_verified_bounds_counts_for_nothing(self):
        """The audit's consequence: a stall and a takeover after the last read-back (120) but before
        the restore (140) supported conclusions about the fault. Now neither counts."""
        def series(t):
            stalled = 121 <= t <= 135
            return {"t": t, "dt": 1, "acked": 0 if stalled else 50, "recv": 50, "errors": 0,
                    "inflight": 200 if stalled else 3, "unconsumed": 0}
        m = self.run_with([101.0, 110.0, 120.0], series, lambda t: "b1" if t >= 130 else "b2")
        self.assertEqual(m.win("during"), (101.0, 120.0))
        self.assertEqual(m.win("during", cut=False), (100.0, 140.0))
        d = m.summary("during")
        self.assertEqual((d["from"], d["to"], d["publish_stall_s"]), (101.0, 120.0, 0))
        self.assertEqual(m.summary("during", cut=False)["publish_stall_s"], 15)  # reported only as the workload's
        self.assertIsNone(runs.handover_at(m.samples, "b2", [0], *m.win("during")))
        outcome, text, items = runs.judge_broker("killing {}")(m)
        self.assertIn("not all observed owned by other brokers", text)
        self.assertIn("longest publish stall (no ack on any partition) was 0.0 s", text)
        self.assertIn("0 owner changes placed inside the window", text)

    def test_latency_is_cut_to_the_verified_bounds(self):
        m = self.run_with([101.0, 110.0, 120.0], lambda t: {"t": t, "dt": 1, "acked": 50, "recv": 50, "errors": 0,
                                                            "inflight": 3, "unconsumed": 0}, lambda t: "b2")
        for t, ms in ((100.5, 5.0), (115.0, 6.0), (130.0, 900.0)):
            m.run.lat["during"].add(ms, t)
        m = runs.Measure(m.run, ["broker-2"])
        self.assertEqual(m.lat["during"]["kept"], 1)
        self.assertEqual(m.lat["during"]["window"], [101.0, 120.0])
        self.assertEqual(m.lat_requested["during"]["max"], 900.0)



class AssumptionRunTest(base.Fixture):
    def test_the_verdict_and_record_state_the_assumption(self):
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill")
        eff = rec["fault_effect"]
        self.assertEqual(eff["assumption"], "in place at read-backs at most 10.0 s apart; continuity between them assumed; "
                         + runs.VERIFIED_WINDOW)
        self.assertIn("in place at read-backs at most 10.0 s apart; continuity between them assumed; "
                         + runs.VERIFIED_WINDOW,
                      rec["verdict"]["text"])
        got = {m["name"]: m["value"] for m in rec["verdict"]["measurements"]}
        self.assertEqual(got["assumed between read-backs"], eff["assumption"])
        self.assertIn("verified lifetime", rec["measurements"]["during"]["basis"])
        self.assertEqual(rec["measurements"]["during"]["from"], eff["verified_from"])


class CheckHistoryTest(unittest.TestCase):
    """#2 and C10: complete check histories, explicit gaps, dropped history, instances, ends."""

    def test_a_failed_check_never_sampled_as_the_latest_still_ends_coverage(self):
        # the list read at 32 is the first after 11: it holds 15 (failed) between successes
        s = [fsample(12, {"x": [11.0]}), fsample(32, {"x": [11.0, chk(15.0, None, "timeout"), 21.0, 31.0]})]
        eff = runs.fault_effect(s, ["x"], 10, 35, 10.5)
        self.assertFalse(eff["covered"])
        self.assertEqual((eff["bad"]["at"], eff["bad"]["detail"]), (15.0, "timeout"))

    def test_an_explicit_gap_is_not_bridged_by_later_successes(self):
        gap = {"from": 11.0, "to": 21.0, "why": "not timed on one clock: ops restarted between these read-backs",
               "dropped": False}
        s = [fsample(32, {"x": [1.0, 11.0, 21.0, 31.0]}, gaps={"x": [gap]})]
        eff = runs.fault_effect(s, ["x"], 0.5, 35, 0.6)
        self.assertEqual((eff["verified_from"], eff["verified_to"]), (1.0, 11.0))
        self.assertIn("ops restarted between these read-backs", eff["bad"]["detail"])

    def test_dropped_history_invalidates_coverage_before_it(self):
        gap = {"from": 1.0, "to": 21.0, "why": "3 older read-backs not kept", "dropped": True}
        s = [fsample(32, {"x": [21.0, 31.0]}, gaps={"x": [gap]})]
        eff = runs.fault_effect(s, ["x"], 10, 35, 10.5)
        self.assertEqual((eff["verified_from"], eff["per_label"]["x"]["dropped_before"]), (21.0, 21.0))
        gap["to"] = 41.0
        s = [fsample(52, {"x": [41.0, 51.0]}, gaps={"x": [gap]})]
        self.assertFalse(runs.fault_effect(s, ["x"], 10, 55, 10.5)["covered"])  # first verified only at +31
        self.assertTrue(runs.gap_dropped({"why": "3 older read-backs not kept"}))

    def test_two_instances_under_one_label_are_never_spliced(self):
        first = [fsample(t, {"x": [c for c in (11.0, 21.0) if c <= t]}, since=10.2) for t in range(11, 25)]
        second = [fsample(t, {"x": [c for c in (25.0, 35.0, 45.0) if c <= t]}, since=24.5) for t in range(25, 50)]
        eff = runs.fault_effect(first + second, ["x"], 10, 50, 10.5,
                                instances={"x": {"since": 10.2, "instance": "i@10.2"}})
        self.assertEqual((eff["verified_from"], eff["verified_to"]), (11.0, 21.0))
        self.assertIn("another instance", eff["bad"]["detail"])
        # C15: a reply naming the fault without an instance id joins nothing, not even the same since
        eff = runs.fault_effect(first + second, ["x"], 10, 50, 10.5, instances={"x": {"since": 10.2, "instance": None}})
        self.assertFalse(eff["covered"])
        self.assertIn("gave it no instance id, so no read-back can be joined to it", eff["why"])
        # without the reply's since, the first instance listed after the injection was answered is the run's
        eff = runs.fault_effect(first + second, ["x"], 10, 50, 10.5)
        self.assertEqual(eff["per_label"]["x"]["instance"]["since"], 10.2)

    def test_another_instance_id_is_another_instance_whatever_the_incarnation(self):
        # C15: the instance id survives an ops restart (a new incarnation); another id never joins
        s = [fsample(t, {"x": [c for c in (11.0, 21.0, 31.0) if c <= t]}, inc="a" if t < 25 else "b")
             for t in range(11, 40)]
        eff = runs.fault_effect(s, ["x"], 10, 40, 10.5)
        self.assertEqual((eff["per_label"]["x"]["instance"]["incarnation"], eff["verified_to"]), ("a", 31.0))
        s = [fsample(t, {"x": [c for c in (11.0, 21.0, 31.0) if c <= t]}, instance="a:1" if t < 25 else "b:1")
             for t in range(11, 40)]
        eff = runs.fault_effect(s, ["x"], 10, 40, 10.5)
        self.assertEqual((eff["verified_to"], eff["bad"]["at"]), (21.0, 25))
        self.assertIn("another instance", eff["bad"]["detail"])

    def test_a_fault_ending_itself_needs_its_history_to_say_expired(self):
        s = [fsample(t, {"zk1": [c for c in (10.1, 20.1) if c <= t]} if t < 25 else {}) for t in range(11, 50)]
        for hist, ok in ((None, False), ({"ended": [], "error": None}, False),
                         ({"ended": None, "error": "ops helper unreachable"}, False),
                         ({"ended": [{"label": "zk1", "since": 1.0, "instance": "i@1.0", "ended": "restored", "ended_at": 24.5}],
                           "error": None}, False),
                         ({"ended": [{"label": "zk1", "since": 1.0, "instance": "i@1.0", "ended": "expired", "ended_at": 24.5}],
                           "error": None}, True)):
            eff = runs.fault_effect(s, ["zk1"], 10, 50, 10.5, ends_itself=True, history=hist)
            self.assertTrue(eff["covered"], hist)  # covered 10.1 to 20.1 either way
            self.assertEqual(eff["bad"] is None, ok, hist)
            if not ok:
                self.assertIn("that it ended on its own timer is not established", eff["bad"]["detail"])
        self.assertEqual(eff["per_label"]["zk1"]["ended"], 24.5)
        self.assertEqual(eff["history"], "read")

    def test_read_backs_only_in_the_history_complete_the_instance(self):
        s = listing([11.0, 21.0], 25)
        hist = {"ended": [{"label": "x", "since": 1.0, "instance": "i@1.0", "ended": "restored", "ended_at": 45.0,
                           "checks": [{"at": 11.0, "ok": True}, {"at": 21.0, "ok": True}, {"at": 31.0, "ok": True},
                                      {"at": 41.0, "ok": False, "error": None, "detail": "container running"}],
                           "check_gaps": []}], "error": None}
        eff = runs.fault_effect(s, ["x"], 10, 50, 10.5, history=hist)
        self.assertEqual((eff["verified_to"], eff["bad"]["at"], eff["bad"]["ok"]), (31.0, 41.0, False))

    def test_a_read_back_dated_after_the_list_that_showed_it_is_rejected(self):
        s = [fsample(20, {"x": [11.0, 25.0]}), fsample(26, {"x": [11.0, 25.0]})]
        eff = runs.fault_effect(s, ["x"], 10, 30, 10.5)
        self.assertEqual(eff["rejected_future"], 1)
        self.assertFalse(eff["covered"])

    def test_compact_keeps_every_listed_read_back_and_gap(self):
        r = {"t": 50.0, "sources": {}, "faults_incarnation": "abc",
             "faults": [{"label": "x", "since": 9.0, "phase": "active",
                         "checks": [{"at": 10.0, "ok": True, "detail": "in place", "by": "injection"},
                                    {"at": 20.0, "ok": None, "error": "timeout", "detail": None},
                                    {"at": 30.0, "done_at": 31.5, "ok": False, "detail": "gone"}],
                         "check_gaps": [{"from": 9.0, "to": 10.0, "s": None, "why": "2 older read-backs not kept"}]}]}
        o = runs.compact(r, "observe")["fault_obs"]["x"]
        self.assertEqual((o["since"], o["inc"], o["phase"]), (9.0, "abc", "active"))
        self.assertEqual(o["checks"], [chk(10.0), {"start": 20.0, "done": 20.0, "ok": None, "detail": "timeout"},
                                       {"start": 30.0, "done": 31.5, "ok": False, "detail": "gone"}])
        self.assertTrue(o["gaps"][0]["dropped"])

    def test_runner_keeps_each_read_back_once(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        a = {"fault_obs": {"x": {"since": 1.0, "inc": None, "checks": [chk(1.0), chk(2.0)], "gaps": []}}}
        b = {"fault_obs": {"x": {"since": 1.0, "inc": None, "checks": [chk(1.0), chk(2.0), chk(3.0)], "gaps": []}}}
        runs.Runner._new_fault_obs(run, a)
        runs.Runner._new_fault_obs(run, b)
        self.assertEqual([c["start"] for c in b["fault_obs"]["x"]["checks"]], [3.0])


class CheckHistoryRunTest(base.Fixture):
    def test_frozen_read_backs_leave_the_run_inconclusive(self):
        lab = self.lab
        self.script_broker_loss(lab)
        frozen = {}

        def freeze():  # the helper keeps listing its injection read-back and takes no new one
            frozen.update(lab.check("broker-2"))
            lab.checks["broker-2"] = dict(frozen)
        lab.at(5, freeze)
        rec = self.run_exp("kill")
        eff = rec["fault_effect"]
        self.assertFalse(eff["covered"])
        self.assertIn("only one read-back found it in place", eff["why"])
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("publish acks (requested window, the workload's own behaviour)",
                      {m["name"] for m in rec["verdict"]["measurements"]})
        self.assertIn("the workload's own behaviour", rec["measurements"]["during"]["basis"])

    def test_zookeeper_outage_ends_on_the_timer_per_its_history(self):
        self.lab.at(1, lambda: setattr(self.lab, "zk_up", False))
        self.lab.at(15, lambda: setattr(self.lab, "zk_up", True))
        rec = self.run_exp("zk")
        eff = rec["fault_effect"]
        self.assertEqual(eff["labels"], ["zk1", "zk2"])
        self.assertTrue(eff["covered"])
        self.assertIsNone(eff["bad"])
        self.assertEqual({lb: f["ended_how"] for lb, f in eff["per_label"].items()}, {"zk1": "expired", "zk2": "expired"})
        self.assertEqual(rec["verdict"]["outcome"], "measured")

    def test_zookeeper_outage_without_a_history_record_is_not_taken_as_ended(self):
        self.lab.at(1, lambda: setattr(self.lab, "zk_up", False))
        self.lab.at(15, lambda: setattr(self.lab, "zk_up", True))
        self.lab.fault_commands = lambda labels, since: {"labels": labels, "read_at": None, "error": "timed out",
                                                         "active": None, "ended": None}
        eff = self.run_exp("zk")["fault_effect"]
        self.assertEqual(eff["history"], "not read: timed out")
        self.assertIn("that it ended on its own timer is not established: the ops helper's history was not read",
                      eff["bad"]["detail"])

    def test_injection_reply_names_the_instance(self):
        rec = self.run_exp("kill")
        eff = rec["fault_effect"]
        self.assertEqual(eff["per_label"]["broker-2"]["instance"]["since"], self.lab.fault_since["broker-2"])


class MemberAndClientFreshnessTest(base.Fixture):
    """#4 and C12: members and clients count by their own read times, not their source's."""

    def sample(self, mem_at, conn_at, t=110.0):
        r = self.lab.reading()
        r["t"] = t
        r["sources"] = {k: {**v, "read_at": t} for k, v in r["sources"].items()}
        for m in r["zk"]["members"]:
            m["read_at"] = mem_at
        for c in r["clients"]:
            c["conn_read_at"] = conn_at
        return runs.compact(r, "restore")

    def test_members_read_before_the_restore_do_not_show_recovery(self):
        # the audit's reproduction: the source completed at 110, its members last read at 1, restore at 100
        s = self.sample(1.0, 109.8)
        self.assertEqual((s["zk"]["serving"], s["zk"]["serving_unknown"]), (0, 3))
        c = {c["name"]: c for c in runs.zk_back(s, {}, 100.0)}
        self.assertIsNone(c["every ZooKeeper member serving, each read after the restore"]["ok"])
        s = self.sample(99.0, 109.8, t=101.0)  # fresh at the reading, but read before the restore
        c = {c["name"]: c for c in runs.zk_back(s, {}, 100.0)}
        self.assertIsNone(c["every ZooKeeper member serving, each read after the restore"]["ok"])
        s = self.sample(109.5, 109.8)
        c = {c["name"]: c for c in runs.zk_back(s, {}, 100.0)}
        self.assertTrue(c["every ZooKeeper member serving, each read after the restore"]["ok"])

    def test_a_member_read_error_or_process_down_is_not_serving(self):
        r = self.lab.reading()
        r["zk"]["members"][0]["error"] = "timeout"
        r["zk"]["members"][1]["process_down"] = {"fault": "zk2", "kind": "stop", "read_back_at": r["t"] - 2,
                                                 "max_age_s": 25.0, "read_back_mono_age_s": 2.0, "current": True}
        s = runs.compact(r, "observe")
        # current process-down: dated by its docker read-back, never by the reading (D1)
        self.assertEqual([x[1:3] for x in s["zk"]["mem"]], [[None, None], [False, r["t"] - 2], [True, r["t"] - 0.3]])
        self.assertIsNone(runs.member_serving({"serving": True, "read_at": 1.0}, 2.0, None))  # limit unknown

    def test_clients_observed_before_the_restore_do_not_show_recovery(self):
        s = self.sample(109.5, 99.0, t=101.0)
        self.assertIsNone(runs.clients_back(s, 100.0)["ok"])
        s = self.sample(109.5, 100.5, t=110.0)  # after the restore but 9.5 s old at the reading
        self.assertEqual(s["clients_down"], ["producer-1", "consumer-1"])
        self.assertIsNone(runs.clients_back(s, 100.0)["ok"])
        self.assertTrue(runs.clients_back(self.sample(109.5, 109.8), 100.0)["ok"])

    def test_a_connection_error_is_unknown_not_connected(self):
        self.assertIsNone(runs.client_connected({"connected": True, "conn_read_at": 9.9, "conn_err": "timeout"}, 10.0))
        self.assertIsNone(runs.client_connected({"connected": True}, 10.0))
        self.assertFalse(runs.client_connected({"connected": False, "conn_read_at": 9.9}, 10.0))

    def failed(self, exp):
        rec = self.run_exp(exp)
        self.assertEqual(rec["state"], "aborted")
        return {c["name"]: c["observed"] for c in rec["preconditions"] if not c["ok"]}

    def test_a_stale_member_read_blocks_the_start(self):
        self.lab.member_at["zk2"] = T0 - 30
        got = self.failed("kill")
        self.assertEqual(got["ZooKeeper quorum, every member serving"]["zk2"], "not read fresh, or its read failed")

    def test_a_stale_connection_observation_blocks_the_start(self):
        self.lab.conn_at["consumer-1"] = T0 - 30
        got = self.failed("kill")
        self.assertEqual(got["clients connected"]["consumer-1"],
                         "connection not observed fresh, or its observation failed")

    def test_member_reads_frozen_before_the_restore_leave_recovery_unverified(self):
        self.lab.at(1, lambda: setattr(self.lab, "zk_up", False))
        self.lab.at(15, lambda: setattr(self.lab, "zk_up", True))
        frozen = {}

        def freeze():
            frozen["t"] = self.clock.t - 0.3
            for i in (1, 2, 3):
                self.lab.member_at[f"zk{i}"] = frozen["t"]
        self.lab.at(5, freeze)
        rec = self.run_exp("zk")
        self.assertFalse(rec["recovery"]["verified"])
        self.assertIn("every ZooKeeper member serving, each read after the restore", rec["verdict"]["text"])

    def test_client_observations_frozen_before_the_restore_leave_recovery_unverified(self):
        self.script_broker_loss(self.lab)
        self.lab.after_restore(0, lambda: self.lab.conn_at.update({"producer-1": self.lab.t_restore - 0.5,
                                                                   "consumer-1": self.lab.t_restore - 0.5}))
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])
        c = next(c for c in rec["recovery"]["checks"] if c["name"] == "clients connected, observed after the restore")
        self.assertIsNone(c["ok"])
        self.assertIn("observed -0.5 s from the restore", c["observed"]["producer-1"])


class BrokerIdentityTest(base.Fixture):
    """#11 and C9: a broker is targeted only when bound to its compose container; the refusal says why."""

    def test_the_refusal_uses_the_labs_own_reason(self):
        r = self.lab.reading()
        r["broker_identity"]["broker-2"] = {"resolved": False, "container": None, "container_id": None,
                                            "why": "no /versions read in the last 30 s"}
        t, checks = runs.choose_broker(r, {})
        self.assertIsNone(t)
        self.assertIn("not bound to its compose container: no /versions read in the last 30 s", checks[0]["observed"])

    def test_a_dns_name_alone_is_not_enough(self):
        r = self.lab.reading()
        del r["broker_identity"]
        self.assertTrue(r["broker_resolved"]["broker-2"])
        t, checks = runs.choose_broker(r, {})
        self.assertIsNone(t)
        self.assertIn("is not known (the lab's reading has no Docker identity for it)", checks[0]["observed"])

    def test_a_container_for_another_number_is_refused(self):
        r = self.lab.reading()
        r["broker_identity"]["broker-2"]["container"] = "pulsar-crashlab-broker-3-1"
        self.assertIsNone(runs.choose_broker(r, {})[0])
        self.assertEqual(runs.broker_identity(r, "broker-1"), (1, ""))

    def test_the_target_keeps_its_container_and_a_replaced_container_aborts(self):
        def swap():
            real = self.lab.identity
            self.lab.identity = lambda b: {**real(b), "container_id": "deadbeef"} if b == "broker-2" else real(b)
        self.clock.hooks.insert(0, lambda t: swap() if t >= T0 + 5 and not hasattr(self, "_swapped")
                                and not setattr(self, "_swapped", True) else None)
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")
        self.assertIn("container deadbeef", rec["phases"][-2]["detail"])
        self.assertEqual([c for c in self.lab.calls if c[0] == "/fault"], [])


if __name__ == "__main__":
    unittest.main()


class PartitionSilenceTest(unittest.TestCase):
    """The live kill: acks kept arriving on the other broker's partitions every second, so no second
    had zero acks overall, while partition 23 went 30 s without one. The whole-workload stall alone
    read 0.0 s; the partition's silence must show."""

    def secs(self, times):
        return {int(t): [t, t] for t in times}

    def test_one_partition_silent_while_others_ack(self):
        from pulsarlab import runs
        acks = {23: {1241: self.secs([100.2, 101.4, 102.1]), 1265: self.secs([132.7, 133.5])},
                1: {1254: self.secs([100.5 + i for i in range(40)])}}
        got = runs.partition_silence(acks, 102.5, 135.0)
        self.assertEqual((got["partition"], got["s"], got["ongoing"]), (23, 30.2, False))
        d = {"publish_stall_s": 0.0, "partition_silence": got, "peak_inflight": 3972}
        self.assertEqual(runs.stall_phrase(d), "the longest publish stall (no ack on any partition) was 0.0 s; "
                         "partition 23 went 30.2 s without an ack, with up to 3972 sends in flight")

    def test_still_silent_at_the_end_is_ongoing(self):
        from pulsarlab import runs
        got = runs.partition_silence({4: {9: self.secs([100.0, 101.0])}}, 101.5, 120.0)
        self.assertEqual((got["s"], got["ongoing"]), (18.5, True))

    def test_a_partition_with_no_recent_ack_is_not_judged(self):
        from pulsarlab import runs
        self.assertIsNone(runs.partition_silence({4: {9: self.secs([10.0])}}, 100.0, 120.0))
        self.assertIsNone(runs.partition_silence({}, 100.0, 120.0))
        self.assertIn("no partition", runs.silence_note({"partition_silence": None, "acked": 0}))
