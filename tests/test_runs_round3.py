"""Round 3 audit regressions for runs.py: evidence dated by every constituent read, exact read
times, fault read-back coverage per fault and jointly, verified fault targets, monotonic timing,
and preconditions that read every per-partition reading the run needs."""

import unittest

from pulsarlab import runs
from tests import test_runs as base

T0 = base.T0


def part(n, owner, t, admin=None, claim=None, lock=None, state="owned"):
    """A compact partition owned by `owner`, its lock read at `lock` and its claim at `claim`."""
    return [n, state, owner, None, None, 0, 0, "x", True, None, None, None, owner,
            t - 0.5 if lock is None else lock, None, t - 0.6 if claim is None else claim, None,
            None, t - 0.7, None, None]


def sample(t, parts, admin=None, stale=()):
    return {"t": t, "stale": list(stale), "parts": parts, "at": {"admin": t if admin is None else admin},
            "max_age": {"admin": 10},
            "zk": {"regs": {}, "regs_at": None}}


class HandoverConstituentsTest(base.Fixture):
    """#5: a handover is placed in a window only by reads all inside it."""

    def test_lock_read_before_the_injection_does_not_date_a_handover(self):
        # the audit's reproduction: dump read at 99, admin completed at 101, injection at 100
        s = [sample(101.2, [part(0, "b1", 101.2, admin=101, lock=99, claim=100.9)], admin=101)]
        got = runs.handover(s, "b2", [0], 100)
        self.assertEqual(got, {"at": None, "unresolved": 101})
        self.assertIsNone(runs.handover_at(s, "b2", [0], 100))
        ok = [sample(102, [part(0, "b1", 102, lock=101.5, claim=101.4)])]
        self.assertEqual(runs.handover_at(ok, "b2", [0], 100), 102)

    def test_claim_read_before_the_injection_or_unknown_decides_nothing(self):
        for claim in (99.0, None):
            p = part(0, "b1", 102, lock=101.5)
            p[runs.P_CLAIM_AT] = claim
            self.assertIsNone(runs.handover_at([sample(102, [p])], "b2", [0], 100), claim)
        old = part(0, "b1", 102, lock=101.5)[:15]  # an older record: no claim time at all
        self.assertIsNone(runs.handover_at([sample(102, [old])], "b2", [0], 100))

    def test_a_read_past_the_window_end_decides_nothing(self):
        s = [sample(110, [part(0, "b1", 110, lock=109.5)], admin=104)]
        self.assertIsNone(runs.handover_at(s, "b2", [0], 100, 105))

    def test_owner_move_dated_only_after_both_owners_were_read_in_window(self):
        s = [sample(99, [part(0, "b2", 99)]), sample(103, [part(0, "b1", 103)])]
        self.assertEqual(runs.owner_moves(s, 100), 0)  # b2 last read at 99: the move may predate 100
        s = [sample(101, [part(0, "b2", 101)]), sample(103, [part(0, "b1", 103)])]
        self.assertEqual(runs.owner_moves(s, 100), 1)
        s = [sample(101, [part(0, "b2", 101)]), sample(103, [part(0, "b1", 103, lock=99.5)])]
        self.assertEqual(runs.owner_moves(s, 100), 0)  # lock stale at 103: not a locked owner

    def test_a_move_straddling_the_injection_is_reported_not_dropped(self):
        """Live graceful runs showed every partition moved while "0 observed owner changes" was
        reported: the old owner's last read was before the injection. Such moves are counted apart."""
        s = [sample(99, [part(0, "b2", 99)]), sample(103, [part(0, "b1", 103)])]
        self.assertEqual(runs.owner_move_counts(s, 100), {"inside": 0, "straddling": 1})
        text = runs.moves_phrase(runs.owner_move_counts(s, 100))
        self.assertIn("0 owner changes placed inside the window and 1 between a reading before it", text)
        s = [sample(98, [part(0, "b2", 98)]), sample(99, [part(0, "b1", 99)])]  # both reads before: neither
        self.assertEqual(runs.owner_move_counts(s, 100), {"inside": 0, "straddling": 0})

    def test_claims_without_the_lock_are_split_by_their_read_times(self):
        p_in = part(0, "b1", 103)
        p_in[runs.P_CLAIMED] = "b2"
        p_out = part(1, "b1", 103, claim=99)
        p_out[runs.P_CLAIMED] = "b2"
        self.assertEqual(runs.claimed_unlocked([sample(103, [p_in, p_out])], "b2", 100), ([0], [1]))
        self.assertEqual(runs.unlocked_holders([sample(103, [p_in, p_out])], "b2", [0], 100), ["b1"])
        p_in[runs.P_LOCK_OWNER] = None
        self.assertEqual(runs.unlocked_holders([sample(103, [p_in])], "b2", [0], 100), ["no broker"])
        self.assertIn("no broker's session held", runs.holders_phrase(["no broker"]))
        self.assertIn("held by b1", runs.holders_phrase(["b1"]))

    def test_run_with_a_claim_read_before_the_injection_shows_no_owner(self):
        # a claim read before the injection and never again is older than the claim limit at the
        # readings that would show the new owners: no owner is known from it (C26), so no handover
        base.Fixture.script_broker_loss(self, self.lab)
        self.lab.at(1, lambda: self.lab.times.__setitem__("claim", self.lab.t_inject - 1))
        self.lab.after_restore(0, lambda: self.lab.times.pop("claim", None))
        v = self.run_exp("kill")["verdict"]
        self.assertIn("were not all observed owned by other brokers", v["text"])
        got = {m["name"]: m["value"] for m in v["measurements"]}
        self.assertIsNone(got["all its partitions observed owned elsewhere after"])



class ExactReadTimesTest(unittest.TestCase):
    """#6: exact completion times; a ledger read spanning a window edge is evidence for neither side."""

    def test_compact_takes_the_exact_read_time_not_the_rounded_age(self):
        # the audit's reproduction: completed 99.98, sampled 100.02 (age rounded to 0), injection 100
        r = {"t": 100.02, "sources": {"admin": {"age": 0.0, "read_at": 99.98, "stale": False},
                                      "zookeeper": {"age": 0.0, "stale": False}}}
        c = runs.compact(r, "observe")
        self.assertEqual(c["at"]["admin"], 99.98)
        self.assertFalse(runs.within(c["at"]["admin"], 100))
        self.assertIsNone(c["at"]["zookeeper"])  # no read_at: unknown, never t less an age

    def test_compact_keeps_claim_and_ledger_start_as_trailing_fields(self):
        r = {"t": 5.0, "sources": {}, "partitions": [{"n": 0, "claim_read_at": 4.2, "ledger_read_started": 3.1,
                                                     "ledger_read_at": 3.9}]}
        p = runs.compact(r, "observe")["parts"][0]
        self.assertEqual((p[runs.P_CLAIM_AT], p[runs.P_LSTART], p[runs.P_LREAD]), (4.2, 3.1, 3.9))
        self.assertEqual(runs.PART_FIELDS[15:17], ("claim_read_at", "ledger_read_started"))
        # fields are only ever appended (C26 provenance, C27 precision)
        self.assertEqual(runs.PART_FIELDS[17:22], ("claim_err", "bundle_read_at", "bundle_err", "backlog_precise",
                                                   "lock_err"))
        # C51 (round 15): the reads' ages at the reading, appended after them
        self.assertEqual(runs.PART_FIELDS[22:26], ("claim_read_at:age", "lock_read_at:age", "bundle_read_at:age",
                                                   "ledger_read_at:age"))
        # round 18 (audit r17 4): the catalog listing behind the ledger fields
        self.assertEqual(runs.PART_FIELDS[26:], ("ledger_listed_at", "ledger_listing_error", "ledger_unresolved",
                                                 "ledger_listed_at:age"))

    def test_ledger_read_spanning_an_edge_decides_nothing(self):
        def ens(started, done, t0=100, t1=None):
            p = base.cpart(0, ens=["k2"], t=110, read_at=done)
            p[runs.P_LSTART] = started
            return runs.ensemble_watch([base.csample(110, [p])], "k1", [0], t0, t1)["reads"]
        self.assertEqual(ens(101, 102), 1)
        self.assertEqual(ens(99.5, 100.5), 0)  # started before the injection, completed after it
        self.assertEqual(ens(104, 106, t1=105), 0)  # started before the window's end, completed after it
        self.assertEqual(ens(None, 102), 0)  # start unknown
        self.assertEqual(ens(103, 102), 0)  # start after completion: not a read

    def test_a_full_reading_needs_both_ledger_times(self):
        p = {"ledger": 1, "ensemble": ["k1"], "ledger_state": "OPEN", "ledger_error": None,
             "ledger_read_at": 99.0, "ledger_read_started": 98.5,
             "ledger_listed_at": 98.0, "ledger_listing_error": None, "ledger_unresolved": 0}
        self.assertTrue(runs.ledger_ok(p, 100))
        self.assertFalse(runs.ledger_ok({**p, "ledger_read_started": None}, 100))
        self.assertFalse(runs.ledger_ok({**p, "ledger_read_at": 101}, 100))  # in the future


# Fault read-back coverage (#7, #8) moved to tests/test_runs_round4.py with the round 4 rules: complete
# check histories, fault instances, and judging only between two bracketing read-backs.


class TargetIdentityTest(base.Fixture):
    """#10: a node number only from an exact compose name, a broker's only when resolved."""

    def test_node_numbers_only_from_exact_names(self):
        self.assertEqual(runs.node_number("broker", "broker-3"), 3)
        self.assertEqual(runs.node_number("bookie", "bookie-1"), 1)
        self.assertEqual(runs.node_number("zookeeper", "zk2"), 2)
        for name in ("192.0.2.3:8080", "192.0.2.3", "broker-3x", "my-broker-3", "broker-3\n", "broker-", "broker-٣",
                     None, 3):
            self.assertIsNone(runs.node_number("broker", name), name)
        self.assertIsNone(runs.node_number("bookie", "broker-1"))

    def test_unresolved_broker_address_is_never_a_target(self):
        # the audit's reproduction: an unresolved broker shown by its address became target number 3
        r = self.lab.reading()
        for p in r["partitions"]:
            if p["owner"] == "broker-2":
                p["owner"] = p["lock_owner"] = "192.0.2.3:8080"
        r["broker_resolved"]["192.0.2.3:8080"] = False
        t, checks = runs.choose_broker(r, {})
        self.assertIsNone(t)
        self.assertIn("not a compose broker name", checks[0]["observed"])

    def test_resolution_failed_or_unknown_refuses_auto_targeting(self):
        self.lab.resolved["broker-2"] = False
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")
        failed = {c["name"]: c["observed"] for c in rec["preconditions"] if not c["ok"]}
        self.assertIn("is not bound to its compose container: 192.0.2.2 is not among the inspected addresses",
                      failed["target: the busiest broker owns partitions"])
        self.assertEqual([c for c in self.lab.calls if c[0] == "/fault"], [])
        r = self.lab.reading()
        del r["broker_identity"]
        t, checks = runs.choose_broker(r, {})
        self.assertIsNone(t)
        self.assertIn("is not known", checks[0]["observed"])

    def test_bookie_number_only_from_its_compose_name(self):
        r = self.lab.reading()
        for p in r["partitions"]:
            p["ensemble"] = ["192.0.2.7:3181"]
        t, checks = runs.choose_bookie(r, {})
        self.assertIsNone(t)
        self.assertIn("not a compose bookie name", checks[0]["observed"])


class MonotonicTimingTest(base.Fixture):
    """#24: deadlines and durations on the monotonic clock; a wall clock step is detected."""

    def test_wall_clock_step_does_not_end_observation_and_makes_the_run_inconclusive(self):
        self.lab.at(5, lambda: setattr(self.clock, "t", self.clock.t + 3600))
        rec = self.run_exp("kill")
        observe = next(p for p in rec["phases"] if p["name"] == "observe")
        self.assertEqual(observe["took_s"], 90.0)  # the 90 s bound, not cut short by an hour's step
        self.assertIn("observation bound reached (90 s)", rec["observe_end"])
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("wall clock moved +3600.0 s against the monotonic clock", rec["verdict"]["text"])

    def test_window_lengths_come_from_the_monotonic_marks(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks.update(baseline=0.0, inject=10.0, effect=10.0, restore=50.0, end=60.0)
        run.mono.update(baseline=0.0, inject=10.0, effect=10.0, restore=40.0, end=50.0)
        m = runs.Measure(run)
        self.assertEqual(m.win("during", cut=False), (10.0, 50.0))  # wall bounds place wall-timed evidence
        self.assertEqual(m.span("during", cut=False), 30.0)
        self.assertIn("+10.0 s", runs.clock_step(run.marks, run.mono))
        self.assertEqual(runs.clock_step({"a": 1.0, "b": 2.5}, {"a": 5.0, "b": 6.0}), "")


class RecoveryAfterRestoreTest(base.Fixture):
    """#5 sweep: recovery is shown only by readings taken after the restore."""

    def test_readings_from_before_the_restore_do_not_verify_recovery(self):
        base.Fixture.script_broker_loss(self, self.lab)
        self.lab.after_restore(0, lambda: self.lab.times.__setitem__("admin", self.lab.t_restore - 0.5))
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])
        c = next(c for c in rec["recovery"]["checks"] if c["name"] == "readings taken after the restore")
        self.assertEqual(c["observed"], {"admin": "-0.5 s"})

    def test_lock_read_before_the_restore_does_not_verify_recovery(self):
        base.Fixture.script_broker_loss(self, self.lab)
        self.lab.after_restore(0, lambda: self.lab.times.__setitem__("lock", self.lab.t_restore - 0.1))
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])


class PerPartitionPreconditionTest(base.Fixture):
    """docs/reference.md: every per-partition reading the experiment needs was read before it starts."""

    def failed(self, exp, **kw):
        rec = self.run_exp(exp, **kw)
        self.assertEqual(rec["state"], "aborted")
        return {c["name"]: c["observed"] for c in rec["preconditions"] if not c["ok"]}

    def test_unknown_partition_inventory_blocks_the_start(self):
        real = self.lab.reading
        self.lab.reading = lambda: {**real(), "inventory": {"partitions_known": False, "count": None,
                                                            "error": "timeout", "read_at": None}}
        self.assertIn("partition inventory read", self.failed("kill"))
        self.lab.reading = lambda: {k: v for k, v in real().items() if k != "inventory"}
        self.assertEqual(self.failed("kill")["partition inventory read"], "not read")

    def test_an_owner_claim_not_read_fresh_blocks_the_start(self):
        self.lab.times["claim"] = T0 - 30
        got = self.failed("kill")
        self.assertIn("the owner's claim read 40.0 s before the reading (limit 6 s)",
                      got["every partition owned, its lock held by the owner (fresh ZooKeeper dump)"]["0"])

    def test_isolation_needs_the_open_ledger_of_every_target_partition(self):
        self.lab.ledger_state = "CLOSED"
        self.assertIn("the open ledger of every partition it owns read", self.failed("isolation"))

    def test_isolation_needs_its_znodes_from_a_fresh_dump(self):
        real = self.lab.reading

        def old_dump():
            r = real()
            r["zk"]["regs_at"] = r["t"] - 30
            return r
        self.lab.reading = old_dump
        self.assertEqual(self.failed("isolation")["its ownership znodes are readable in ZooKeeper"],
                         "no fresh ZooKeeper dump")

    def test_backlog_experiment_needs_every_partition_backlog(self):
        real = self.lab.reading

        def unread():
            r = real()
            r["partitions"][1]["stats_error"] = "timeout"
            return r
        self.lab.reading = unread
        self.assertIn("for partitions [1]", self.failed("backlog")["every partition's backlog read"])


if __name__ == "__main__":
    unittest.main()
