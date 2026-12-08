"""Round 7 audit regressions for runs.py: process-down evidence dated by its own read-back with the
verified window closed at its start (#1, D1), partition-wide silence across ledgers (#2), backlog
precision through summaries and verdicts (#3, C27), one ownership-evidence policy (#7, C26),
no-mutation refusals and restores bound to the injected instance, bookies bound to their container
(#10, C22, C23, C16), stalls and flowing that never bridge uncounted time (#11), and the
qualifications the evidence table reads (#12)."""

import unittest

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round5 import part

T0 = base.T0


# ---- #1 / D1 ------------------------------------------------------------------------------------

class ProcessDownDatingTest(base.Fixture):
    """D1: process-down evidence keeps its read-back time; the verified window is [from, to]."""

    def test_the_audit_reproduction_is_no_longer_redated(self):
        # a read-back at 80, accepted at reading 100 (age 20): observed at 80, never at 100
        pd = {"fault": "zk1", "kind": "stop", "read_back_at": 80.0, "max_age_s": 25.0,
              "read_back_mono_age_s": 20.0, "current": True}
        m = {"name": "zk1", "serving": None, "error": "refused", "process_down": pd}
        self.assertEqual(runs.member_evidence(m, 100.0, 3), (False, 80.0))
        mem = [["zk1", False, 80.0, None], ["zk2", False, 80.0, None], ["zk3", None, None, None]]
        self.assertEqual(runs.quorum_seen(mem, 95.0, 105.0), (None, None))  # nothing observed in (95, 105]

    def test_closed_start_counts_evidence_at_its_instant_only(self):
        self.assertTrue(runs.within(10.0, runs.Closed(10.0), 20.0))
        self.assertFalse(runs.within(10.0, 10.0, 20.0))
        self.assertFalse(runs.within(9.99, runs.Closed(10.0), 20.0))
        self.assertNotIsInstance(runs.Closed(10.0) - 1, runs.Closed)  # moved: an ordinary start again
        s = [{"t": 10.0, "dt": 1, "backlog": 1}, {"t": 11.0, "dt": 1, "backlog": 2}]
        self.assertEqual([p["t"] for p in runs.instants(s, runs.Closed(10.0), 11.0)], [10.0, 11.0])
        self.assertEqual([p["t"] for p in runs.instants(s, 10.0, 11.0)], [11.0])

    def zk_run(self, offset):
        """zk1 and zk2 stopped; their only process-down evidence is one read-back completed `offset`
        s after the fault's first read-back (verified_from). zk3 answers not serving itself."""
        real = self.lab.member

        def member(i, t):
            m = real(i, t)
            if m.get("process_down"):
                since = self.lab.fault_since[f"zk{i}"]
                m["process_down"] = {**m["process_down"], "read_back_at": since + 0.01 + offset}
            return m
        self.lab.member = member
        self.lab.at(0, lambda: setattr(self.lab, "zk_up", False))
        self.lab.at(15, lambda: setattr(self.lab, "zk_up", True))
        return self.run_exp("zk")

    def test_a_read_back_at_verified_from_is_judged(self):
        rec = self.zk_run(0.0)
        eff = rec["fault_effect"]
        self.assertTrue(eff["covered"])
        self.assertEqual(eff["verified_from"], self.lab.fault_since["zk1"] + 0.01)
        self.assertEqual(rec["verdict"]["outcome"], "measured", rec["verdict"]["text"])
        self.assertIn("ZooKeeper had no quorum from 0 s after the stop", rec["verdict"]["text"])
        self.assertIn("closed at its start", rec["verdict"]["text"])

    def test_a_read_back_before_verified_from_is_not(self):
        rec = self.zk_run(-0.05)
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("not observed without a quorum", rec["verdict"]["text"])


# ---- #2 ---------------------------------------------------------------------------------------

class PartitionSilenceAcrossLedgersTest(unittest.TestCase):
    """#2: silence is the partition's, across every ledger."""

    def test_the_audit_reproduction_per_ledger_is_never_exact(self):
        # ledger 1 acked at 100.01 and 100.99, ledger 2 at 100.50: the real longest silence is 0.49 s
        per = {0: {1: {100: [100.01, 100.99, 0.98, True]}, 2: {100: [100.50, 100.50, 0.0, True]}}}
        got = runs.partition_silence(per, 99.0, 100.99)
        self.assertFalse(got["exact"])
        self.assertEqual(got["s_max"], 1.0)  # at most the ledger's own gap
        self.assertLess(got["s"], 1.0)

    def test_the_run_measures_it_partition_wide(self):
        lab = base.FakeLab(base.FakeClock())
        runner = runs.Runner(lab, runs.Store("/nonexistent/x"), clock=lab.clock)
        run = runs.Run("r", runs.SPECS["kill"], "", {}, T0)
        run.marks["baseline"] = 0.0
        runner.current = run
        for t, ledger in ((100.01, 1), (100.50, 2), (100.99, 1)):
            runner.on_ack(t, 0, ledger, 1.0)
        self.assertEqual(run.part_secs[0][100][:2], [100.01, 100.99])
        self.assertAlmostEqual(run.part_secs[0][100][2], 0.49)
        m = runs.Measure.__new__(runs.Measure)
        m.part_secs, m.dropped, m.ack_secs = run.part_secs, {}, run.ack_secs
        got = m.silence(100.0, 101.0)
        self.assertTrue(got["exact"])
        self.assertEqual((got["s"], got["s_max"]), (0.5, 0.5))  # 0.49 rounded, exact
        # an ack with no ledger is still an ack on the partition
        runner.on_ack(101.5, 0, None, 1.0)
        self.assertIn(101, run.part_secs[0])

    def test_dropped_partition_seconds_are_unknown(self):
        m = runs.Measure.__new__(runs.Measure)
        m.part_secs, m.ack_secs, m.dropped = {0: {}}, {}, {"partition ack seconds": 1}
        self.assertIsNone(m.silence(0.0, 10.0))


# ---- #3 / C27 ---------------------------------------------------------------------------------

class BacklogPrecisionTest(base.Fixture):
    """#3, C27: an estimated backlog never decides a verdict and is worded as an estimate."""

    def backlog_run(self, precise):
        self.lab.traffic["backlog_precise"] = precise
        for k in range(0, 60):
            self.lab.at(k, lambda k=k: self.lab.traffic.update(backlog=10 * k))
        return self.run_exp("backlog")

    def test_every_point_estimated_is_inconclusive_and_said_about(self):
        rec = self.backlog_run(False)
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("estimated by the broker", rec["verdict"]["text"])
        self.assertNotIn("Measured:", rec["verdict"]["text"])
        self.assertIs(rec["measurements"]["during"]["backlog_precise"], False)

    def test_unknown_precision_is_inconclusive(self):
        rec = self.backlog_run(None)
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("precise is not known", rec["verdict"]["text"])
        self.assertIsNone(rec["measurements"]["during"]["backlog_precise"])

    def test_precise_points_are_measured(self):
        rec = self.backlog_run(True)
        self.assertEqual(rec["verdict"]["outcome"], "measured", rec["verdict"]["text"])
        self.assertIs(rec["measurements"]["during"]["backlog_precise"], True)

    def test_precision_of_points(self):
        p = runs.precision_of
        self.assertIsNone(p([]))
        self.assertTrue(p([{"backlog_precise": True}] * 2))
        self.assertFalse(p([{"backlog_precise": True}, {"backlog_precise": False}, {}]))
        self.assertIsNone(p([{"backlog_precise": True}, {}]))
        self.assertEqual(runs.backlog_qty(190, False), "about 190, estimated by the broker")

    def test_compact_partitions_keep_their_precision(self):
        r = self.lab.reading()
        r["partitions"][0]["backlog_precise"] = False
        self.assertIs(runs.compact(r, "observe")["parts"][0][runs.P_BACKLOG_PRECISE], False)


# ---- #7 / C26 ---------------------------------------------------------------------------------

def sample(t, parts, admin_limit=10.0):
    return {"t": t, "stale": [], "parts": parts, "at": {"admin": t}, "max_age": {"admin": admin_limit},
            "zk": {"regs": {}, "regs_at": None}}


class OwnershipEvidenceTest(base.Fixture):
    """#7, C26: an owner is known at t only from a fresh, error-free claim, lock and mapping."""

    def test_the_audit_reproduction_stale_claim_is_no_takeover(self):
        # reading 110, claim 101, lock 109, window (100, 115]
        p = part(0, "b1", 110)
        p[runs.P_CLAIM_AT], p[runs.P_LOCK_AT] = 101.0, 109.0
        self.assertIn("claim read 9.0 s before", runs.owner_evidence(p, sample(110.0, [p])))
        self.assertEqual(runs.handover([sample(110.0, [p])], "b2", [0], 100, 115), {"at": None, "unresolved": None})
        p[runs.P_CLAIM_AT] = 108.0
        self.assertEqual(runs.handover_at([sample(110.0, [p])], "b2", [0], 100, 115), 110.0)

    def test_mapping_provenance_decides(self):
        for i, v, why in ((runs.P_BUNDLE_ERR, "lookup failed", "bundle mapping's latest read failed"),
                          (runs.P_BUNDLE_AT, 95.0, "bundle mapping read 15.0 s before"),
                          (runs.P_BUNDLE_AT, None, "read time not known"),
                          (runs.P_BUNDLE_AT, 111.0, "bundle mapping read dated 1.0 s after the reading (the clocks disagree)"),
                          (runs.P_CLAIM_ERR, "timeout", "claim read failed")):
            p = part(0, "b1", 110)
            p[i] = v
            s = sample(110.0, [p])
            self.assertIn(why, runs.owner_evidence(p, s), (i, v))
            self.assertFalse(runs.locked(p, s), (i, v))
            self.assertIsNone(runs.handover_at([s], "b2", [0], 100, 115), (i, v))
        p = part(0, "b1", 110)
        self.assertFalse(runs.locked(p, sample(110.0, [p], admin_limit=None)))  # the limit unknown

    def test_owner_times_include_the_mapping_read(self):
        p = part(0, "b1", 110)
        p[runs.P_BUNDLE_AT] = 99.0  # fresh at 110 (limit 10 s... 11 s old is not): make it 100.5
        p[runs.P_BUNDLE_AT] = 100.5
        self.assertIn(100.5, runs.owner_times(p, sample(110.0, [p])))
        self.assertIsNone(runs.handover_at([sample(110.0, [p])], "b2", [0], 101, 115))  # read before t0

    def test_claimed_without_lock_needs_the_same_evidence(self):
        p = part(0, None, 110, lock_owner="b1", claimed="b2")
        p[runs.P_STATE] = "unlocked"
        self.assertEqual(runs.claimed_unlocked([sample(110.0, [p])], "b2", 100, 115), ([0], []))
        p[runs.P_BUNDLE_ERR] = "boom"
        self.assertEqual(runs.claimed_unlocked([sample(110.0, [p])], "b2", 100, 115), ([], [0]))
        self.assertEqual(runs.unlocked_holders([sample(110.0, [p])], "b2", [0], 100, 115), [])

    def test_compact_keeps_the_provenance(self):
        r = self.lab.reading()
        r["partitions"][0].update(bundle_read_at=r["t"] - 2, bundle_err="x", claim_err="y")
        p = runs.compact(r, "observe")["parts"][0]
        self.assertEqual((p[runs.P_BUNDLE_AT], p[runs.P_BUNDLE_ERR], p[runs.P_CLAIM_ERR]), (r["t"] - 2, "x", "y"))

    def test_a_failed_mapping_blocks_the_start(self):
        self.lab.bundle_err[0] = "lookup failed"
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")
        got = {c["name"]: c["observed"] for c in rec["preconditions"]}
        self.assertIn("bundle mapping's latest read failed (lookup failed)",
                      got["every partition owned, its lock held by the owner (fresh ZooKeeper dump)"]["0"])

    def test_recovery_needs_a_fresh_mapping(self):
        self.lab.times["bundle"] = T0 - 100  # never read again: older than the admin limit everywhere
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")


# ---- #10 / C22, C23, C16 ----------------------------------------------------------------------

class RefusalAndRestoreBindingTest(base.Fixture):
    """#10: refused only on mutated false; restores bound to the injected instance; bookies bound."""

    def refuse_with(self, reply):
        real = self.lab.ops_call

        def call(body, path, origin=None):
            if path == "/fault":
                self.lab.calls.append((path, body))
                e = runs.Busy("container changed: expected c0ffee2, found deadbee")
                e.reply = reply
                raise e
            return real(body, path, origin)
        self.lab.ops_call = call

    def test_an_inspect_bearing_409_with_mutated_false_restores_nothing(self):
        # the audit's reproduction: a 409 carrying only the read-only inspect it ran
        self.refuse_with({"commands": [{"argv": ["docker", "inspect", "x"], "rc": 0}], "mutated": False})
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "failed")
        self.assertTrue(rec["actions"][0]["refused"])
        self.assertIs(rec["actions"][0]["mutated"], False)
        self.assertEqual([p for p, _ in self.lab.calls], ["/fault"])  # no restore

    def test_mutated_missing_or_null_restores_and_says_so(self):
        # an instance named by the failed injection: the restore is sent, bound to it
        self.refuse_with({"mutated": True, "instance": "inc1:7"})
        rec = self.run_exp("kill")
        self.assertFalse(rec["actions"][0]["refused"])
        self.assertIn("the run restores the instance it named and verifies the target", rec["actions"][0]["error"]
                      + " ".join(p.get("detail", "") for p in rec["phases"]))
        restore = [b for p, b in self.lab.calls if p == "/restore"]
        self.assertEqual([b.get("instance") for b in restore], ["inc1:7"])

    def test_mutated_missing_or_null_without_an_instance_sends_no_restore(self):
        # round 8 #10: no instance named, so a restore would go by label alone and could revert a
        # fault placed after this one: none is sent, and the watchdog's obligation is said
        for reply in ({"commands": []}, {"mutated": None}, {"mutated": True}):
            self.setUp()
            self.refuse_with(reply)
            rec = self.run_exp("kill")
            self.assertFalse(rec["actions"][0]["refused"], reply)
            self.assertNotIn("/restore", [p for p, _ in self.lab.calls], reply)
            self.assertIn("sends no restore", rec["actions"][0]["error"]
                          + " ".join(p.get("detail", "") for p in rec["phases"]), reply)
            self.assertIn(runs.UNBOUND_CLEANUP, rec["recovery"]["note"], reply)
            self.assertIs(rec["recovery"]["restore"]["sent"], False)
            self.tearDown()

    def test_the_audit_sequence_never_restores_another_instance(self):
        # injection A succeeds but its reply is lost (no instance); A expires; B is placed on the
        # same label by someone else; the run's cleanup must leave B alone and say what it saw
        real = self.lab.ops_call

        def call(body, path, origin=None):
            if path == "/fault":
                real(body, path, origin)
                self.lab.calls.pop()
                self.lab.calls.append((path, body))
                raise OSError("connection reset: the reply was lost")
            return real(body, path, origin)
        self.lab.ops_call = call
        self.lab.at(5, lambda: self.lab.fault_since.update({"broker-2": self.lab.clock.t}))  # B replaces A
        rec = self.run_exp("kill")
        self.assertNotIn("/restore", [p for p, _ in self.lab.calls])
        note = rec["recovery"]["note"]
        self.assertIn(runs.UNBOUND_CLEANUP, note)
        self.assertIn("showed an active fault on broker-2 (instance inc1:broker-2@", note)
        self.assertIn("was left alone", note)

    def test_restore_names_the_injected_instance(self):
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill")
        restore = [b for p, b in self.lab.calls if p == "/restore"][0]
        self.assertEqual(restore["instance"], self.lab.instance_of("broker-2"))
        self.assertEqual(rec["actions"][-1]["request"]["body"]["instance"], restore["instance"])
        self.assertEqual(rec["recovery"]["restore"]["instance"], restore["instance"])

    def test_a_restore_refused_for_another_instance_is_said(self):
        real = self.lab.ops_call

        def call(body, path, origin=None):
            if path == "/restore":
                self.lab.calls.append((path, body))
                e = runs.Busy(f"fault instance changed: expected {body.get('instance')}, found inc1:99")
                e.reply = {"mutated": False}
                raise e
            return real(body, path, origin)
        self.lab.ops_call = call
        rec = self.run_exp("kill")
        self.assertIn("no longer the instance this run injected", rec["recovery"]["note"])
        self.assertIs(rec["recovery"]["restore"]["restored"], False)
        self.assertEqual([p for p, _ in self.lab.calls].count("/restore"), 1)  # never retried

    def test_a_restore_of_an_already_ended_instance_is_said(self):
        real = self.lab.ops_call

        def call(body, path, origin=None):
            got = real(body, path, origin)
            return {**got, "restored": False, "ended_how": "expired"} if path == "/restore" else got
        self.lab.ops_call = call
        rec = self.run_exp("kill")
        self.assertIn("had already ended this fault instance before the restore (expired)", rec["recovery"]["note"])
        self.assertEqual((rec["recovery"]["restore"]["restored"], rec["recovery"]["restore"]["ended_how"]),
                         (False, "expired"))

    def test_restore_without_a_known_instance_is_not_sent(self):
        action, note = runs.bind_restore(runs.undo_fault({"what": "broker", "n": 2}),
                                         runs.Run("r", runs.SPECS["kill"], "", {}, T0))
        self.assertIsNone(action)
        self.assertIn("no restore of broker-2 was sent", note)
        self.assertIn(runs.UNBOUND_CLEANUP, note)

    def test_label_fault_seen_only_reports(self):
        self.assertIn("not known", runs.label_fault_seen(None, "broker-2"))
        s = {"faults": [], "stale": [], "failing": []}
        self.assertIn("showed no active fault on broker-2", runs.label_fault_seen(s, "broker-2"))
        s = {"faults": ["broker-2"], "stale": ["faults"], "failing": [],
             "fault_obs": {"broker-2": {"instance": "inc1:9"}}}
        got = runs.label_fault_seen(s, "broker-2")
        self.assertIn("instance inc1:9", got)
        self.assertIn("not fresh", got)

    def test_bookie_target_is_bound_to_its_container(self):
        rec = self.run_exp("bookie")
        self.assertEqual(rec["target"]["container_id"], "c0ffee1")
        fault = [b for p, b in self.lab.calls if p == "/fault"][0]
        self.assertEqual(fault["expect_id"], "c0ffee1")

    def test_bookie_without_a_docker_identity_is_not_targeted(self):
        real = self.lab.reading

        def reading():
            r = real()
            r.pop("bookie_identity")
            return r
        self.lab.reading = reading
        rec = self.run_exp("bookie")
        self.assertEqual(rec["state"], "aborted")
        got = {c["name"]: c for c in rec["preconditions"]}
        self.assertIn("no Docker identity", got["target: the bookie in the most open ensembles"]["observed"])
        self.assertFalse([p for p, _ in self.lab.calls if p == "/fault"])


# ---- #11 --------------------------------------------------------------------------------------

def pt(t, acked, inflight=5, dt=1):
    return {"t": t, "dt": dt, "acked": acked, "inflight": inflight, "counts": {"acked": acked}}


class UncountedTimeTest(unittest.TestCase):
    """#11: a stall or a flowing stretch never bridges time nobody counted."""

    def test_the_audit_reproduction(self):
        # two one-second zero-ack intervals ending at 101 and 110: two 1 s stalls, not a 2 s one
        ser = [pt(101.0, 0), pt(110.0, 0)]
        self.assertEqual(runs.longest_gap(ser, "acked", runs.pending), (1.0, True))
        self.assertEqual(runs.counter_gaps(ser), [[101.0, 109.0]])
        touching = [pt(101.0, 0), pt(102.02, 0)]  # the lab's scheduling jitter is not a gap
        self.assertEqual(runs.longest_gap(touching, "acked", runs.pending), (2.0, True))

    def test_flowing_needs_touching_intervals(self):
        self.assertTrue(runs.flowing([pt(t, 5) for t in range(101, 106)], 100))
        scattered = [pt(t, 5) for t in (101, 102, 103, 104, 120)]
        self.assertFalse(runs.flowing(scattered, 100))


# ---- #12 --------------------------------------------------------------------------------------

class MeasurementQualificationsTest(base.Fixture):
    """#12: the record's measurements carry what the evidence table needs to qualify them."""

    def test_counted_to_approx_and_gaps_are_in_every_window(self):
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill")
        for k in ("baseline", "during", "after"):
            d = rec["measurements"][k]
            for key in ("to", "counted_to", "approx", "publish_stall_ongoing", "counter_gaps", "counter_gap_s",
                        "backlog_precise"):
                self.assertIn(key, d, (k, key))
            self.assertIs(d["approx"], False)


if __name__ == "__main__":
    unittest.main()
