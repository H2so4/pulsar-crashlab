"""Round 13, obs side (audit round 12): action messages state only what the admin API answered
(#9), the reports carry C41's inputs and the lab's loss predicate follows C41, and every
monotonic age the page needs is in the frame as a *_age_s field measured at the frame's capture
on the lab's monotonic clock, so a wall-clock step never changes it (#6, producer side)."""

import unittest
from types import SimpleNamespace
from unittest import mock

from pulsarlab import logic
from pulsarlab.convo import Ledger
from tests.test_obs4 import LabCase
from tests.test_obs5 import MNTR, SRVR
from tests.test_obs8 import NO_BOOKIES, ChangeOutcomeTest

W = 1_700_000_000.0


class StepClock:
    """Stands in for lab.py's time module: monotonic moves by hand; the wall clock follows it plus
    an offset that a test can step (a wall-clock step that the monotonic clock does not see)."""

    def __init__(self, mono=100.0):
        self.mono, self.step = mono, 0.0

    def monotonic(self):
        return self.mono

    def time(self):
        return W + self.mono + self.step

    def sleep(self, s):
        self.mono += s


# ---- #9: the unload and partition messages say what the admin API answered ---------------------


class ActionMessageTest(ChangeOutcomeTest):
    def test_unloads_say_accepted_with_the_status_never_the_outcome(self):  # the audit's lab.py:1050
        for body, what in (({"action": "unload_namespace"}, "unload of namespace lab/demo"),
                           ({"action": "unload_partition", "partition": 1}, "unload of partition 1")):
            with self.admin_reply(204, b""):
                code, got = self.post("/api/action", body)
            self.assertEqual(code, 200, got)
            msg = got["message"]
            self.assertIn(f"{what} accepted by the admin API (HTTP 204)", msg)
            for claim in ("every bundle is released", "is closed and reloaded;", "ownership is resolved again",
                          "owned again on its next lookup"):
                self.assertNotIn(claim, msg)
            self.assertIn("later ownership readings", msg)
            self.assertEqual(self.lab.events[-1]["msg"], msg)  # the event says the same

    def test_add_partition_says_accepted_and_does_not_promise_pick_up(self):
        def call(method, path, body=None, ok=(200, 204), accepted=None, reply=None):
            if reply is not None:
                reply["status"] = 204
            return {"partitions": 2} if method == "GET" else None
        self.lab.admin.call = call
        msg = self.lab.action({"action": "add_partition"})
        self.assertIn("partition count change 2 -> 3 accepted by the admin API (HTTP 204", msg)
        self.assertNotIn("clients pick it up", msg)
        self.assertIn("later partition and client readings", msg)

    def test_reconcile_start_does_not_say_the_producers_hold(self):
        with mock.patch.object(self.lab, "_drain"):
            msg = self.lab.action({"action": "reconcile"})
        self.lab.lifecycle.release()
        for text in (msg, self.lab.events[-1]["msg"]):
            self.assertNotIn("producers hold their sends", text)
            self.assertIn("asked to pause", text)


# ---- C41: the producer's inputs and the lab's loss predicate ----------------------------------------


class C41InputsTest(LabCase):
    def report(self, unreadable: bool) -> dict:
        led = Ledger("e1")
        mark = led.mark()
        for _ in range(3):
            led.acked("c", led.attempt("c"))
        led.received("e1", "c", 1)
        led.processed("e1", "c", 1)
        if unreadable:
            led.unchecked()
        return led.reconcile(drained=True, since=mark)

    def test_an_unreadable_delivery_is_never_identity_complete_anywhere(self):
        rep = self.report(True)
        self.assertEqual((rep["totals"]["unreadable"], rep["window"]["unreadable"]), (1, 1))
        self.assertEqual({rep["identity_complete"], rep["totals"]["identity_complete"],
                          rep["window"]["identity_complete"]}, {False})
        self.assertIsNot(rep["processing"]["complete"], True)
        self.assertIs(self.mod.report_identity(rep), False)
        self.assertFalse(self.mod.loss_established(rep))
        self.assertEqual(rep["window"]["acked_not_received"], 2)

    def test_identified_report_carries_every_c41_input(self):
        rep = self.report(False)
        self.assertIs(rep["drained"], True)
        self.assertIs(rep["coverage"]["complete"], True)
        self.assertEqual((rep["totals"]["unreadable"], rep["window"]["unreadable"]), (0, 0))
        self.assertIs(self.mod.report_identity(rep), True)
        self.assertTrue(self.mod.loss_established(rep))

    def test_c41_identity_rule(self):
        ok = {"drained": True, "coverage": {"complete": True}}
        ident, loss = self.mod.report_identity, self.mod.loss_established
        # the audit's contradiction: an explicit flag never outweighs a positive unreadable count
        rep = {**ok, "identity_complete": True, "totals": {"unreadable": 1, "identity_complete": True}}
        self.assertIs(ident(rep), False)
        self.assertFalse(loss(rep))
        self.assertIs(ident({**ok, "identity_complete": True, "window": {"unreadable": 2}}), False)
        # zero unreadable without a flag is not identity
        rep = {**ok, "totals": {"unreadable": 0}}
        self.assertIsNone(ident(rep))
        self.assertFalse(loss(rep))
        # flags that disagree: the false one wins (contradiction establishes nothing; runs.delivery_evidence)
        self.assertIs(ident({"totals": {"identity_complete": True}, "window": {"identity_complete": False}}), False)
        self.assertIs(ident({"window": {"identity_complete": True}}), True)
        self.assertTrue(loss({**ok, "window": {"identity_complete": True, "unreadable": 0}}))
        for bad in ({"drained": "true"}, {"coverage": {"complete": 1}}, {"coverage": None}):
            self.assertFalse(loss({**ok, "identity_complete": True, **bad}))
        self.assertIsNone(ident({"identity_complete": "yes", "totals": {"unreadable": None}}))


# ---- #6, producer side: *_age_s on the lab's monotonic clock, unmoved by a wall step ---------------


class FrameAgesTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = StepClock()
        p = mock.patch.object(self.mod, "time", self.clock)
        p.start()
        self.addCleanup(p.stop)
        if "faults" not in self.lab.sources:
            self.lab.sources["faults"] = self.mod.Source("faults", 1, 4, lambda prev: prev, "faults", self.lab.lock)

    def frame(self) -> dict:
        st = {"last": dict(self.lab.life), "last_parts": {}, "last_mono": self.clock.mono - 1,
              "last_wall": self.clock.time() - 1, "last_epoch": None}
        with mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            self.lab.tick_once(st)  # the real path: the frame is built at the tick's capture
        return self.lab.frames[-1]

    def test_every_listed_age_comes_from_the_monotonic_clock(self):
        c = self.clock  # mono 100
        self.lab.sub_reading("bundle_ranges", None)  # good read at 100
        self.lab.sub_reading("partition_count", None)
        snap = logic.snapshot_seen(None, "a", c.time(), c.mono)
        c.mono += 1  # 101: the snapshot's content changes: rebuilt after the read at 100
        snap = logic.snapshot_seen(snap, "b", c.time(), c.mono)
        self.assertEqual(snap["generated_after_mono"], 100.0)
        c.mono += 1  # 102: the ranges read fails; the reading kept keeps its own read time
        self.lab.sub_reading("bundle_ranges", "HTTP 500")
        part = {"n": 0, "subs": [{"name": "consumer-1"}], "subs_read_at": c.time() + 3, "subs_read_mono": c.mono + 3,
                "subs_error": None, "subs_generated_after": snap["generated_after"],
                "subs_generated_after_mono": snap["generated_after_mono"]}
        inv = self.mod.inventory_view(self.lab.readings["partition_count"], 1)
        self.lab.sources["admin"].publish({"partitions": [part], "inventory": inv,
                                           "readings": {k: dict(v) for k, v in self.lab.readings.items()}}, ok=True)
        self.lab.quorum = {"ledger": 7, "E": 2, "Qw": 2, "Qa": 2, "read_at": c.time(), "read_mono": c.mono}
        self.lab.sources["faults"].publish({"faults": [{"label": "broker-1", "left": 30,
                                                        "check": {"at": c.time() - 4, "age_s": 4.0}}],
                                            "history": [], "at": c.time(), "mono": c.mono, "options": {}}, ok=True)
        self.lab.sources["bookie nodes"].publish(
            [{"id": "b1", "state": {"mode": "rw", "read_at": c.time(), "read_mono": c.mono, "error": None},
              "adds": {"total": None, "read_at": None, "read_mono": None, "error": "boom"}}], ok=True)
        self.lab.sources["zookeeper"].publish(
            {"members": [], "quorum": False, "down_since": c.time(), "down_since_mono": c.mono,
             "unknown_since": None, "unknown_since_mono": None, "regs": {}, "regs_at": c.time(), "regs_mono": c.mono,
             "registry": {"read_at": c.time(), "read_mono": c.mono}}, ok=True)
        self.lab.apps.append(SimpleNamespace(name="consumer-1", role="consumer", connected=True, status="running",
                                             conn_at=c.time(), conn_mono=c.mono, conn_err="", reconnects=0,
                                             inflight=0, unclosed=[], close_mono=0.0, check_connection=lambda: None,
                                             down_secs=lambda: 0, lifecycle_view=lambda: {}))
        self.lab.c["consumer-1"] = {"by_part": {}}
        c.mono += 5   # 107: the frame's capture
        c.step = -50  # and the wall clock stepped back 50 s: every wall difference is now negative
        f = self.frame()
        cl = f["cluster"]
        self.assertEqual(cl["readings"]["bundle_ranges"]["read_age_s"], 7.0)  # failed at 102, last good at 100
        self.assertEqual(cl["readings"]["bundle_ranges"]["error"], "HTTP 500")
        self.assertEqual(cl["readings"]["partition_count"]["read_age_s"], 7.0)
        self.assertEqual(cl["inventory"]["read_age_s"], 7.0)
        self.assertEqual(cl["partitions"][0]["subs_generated_after_age_s"], 7.0)
        self.assertEqual(f["quorum"]["read_age_s"], 5.0)
        self.assertEqual(cl["faults_age_s"], 5.0)
        self.assertEqual(cl["sources"]["faults"]["age"], 5.0)  # aged at the frame's capture
        self.assertEqual((cl["zk"]["down_since_age_s"], cl["zk"]["regs_age_s"]), (5.0, 5.0))
        self.assertIsNone(cl["zk"]["unknown_since_age_s"])
        self.assertEqual(cl["internals"]["zk_registry"]["read_age_s"], 5.0)
        node = cl["internals"]["bookies"][0]
        self.assertEqual((node["state"]["read_age_s"], node["adds"]["read_age_s"]), (5.0, None))
        cli = f["clients"][0]
        self.assertEqual(cli["assigned_error"], "")
        self.assertEqual((cli["conn_read_age_s"], cli["assigned_generated_after_age_s"]), (5.0, 7.0))
        self.assertLess(f["t"] - cli["conn_read_at"], 0)  # what a wall subtraction would have said
        # the published values keep no ages of their own: a later frame ages them again
        self.assertNotIn("read_age_s", self.lab.sources["admin"].value["readings"]["bundle_ranges"])
        c.mono += 2
        self.assertEqual(self.frame()["cluster"]["readings"]["bundle_ranges"]["read_age_s"], 9.0)

    def test_quorum_loss_keeps_its_monotonic_start_across_reads(self):
        c = self.clock
        with mock.patch.object(self.mod, "zk_word", lambda cmd, hp, timeout=1.0: (
                MNTR.format("standalone") if cmd == "mntr" else logic.ZK_NOT_SERVING)), \
                mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181"]):
            zk = self.lab.read_zk(None)
            self.assertIs(zk["quorum"], False)
            self.assertEqual(zk["down_since_mono"], 100.0)
            c.mono += 10
            c.step = -30
            zk = self.lab.read_zk(zk)
        self.assertEqual(zk["down_since_mono"], 100.0)
        self.assertEqual(self.lab.zk_view(zk, c.mono)["down_since_age_s"], 10.0)
        self.assertIsNone(zk["unknown_since_mono"])

    def test_a_failed_dump_keeps_the_registrations_monotonic_time(self):
        c = self.clock
        prev = {"regs": {"broker-1": {"id": "x"}}, "regs_at": c.time(), "regs_mono": c.mono, "members": []}
        c.mono += 4

        def word(cmd, hp, timeout=1.0):
            if cmd == "dump":
                raise OSError("refused")
            return MNTR.format("leader") if cmd == "mntr" else SRVR.format("leader")
        with mock.patch.object(self.mod, "zk_word", word), mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181"]):
            zk = self.lab.read_zk(prev)
        self.assertIn("dump", zk["registry"]["error"])
        self.assertEqual((zk["regs_mono"], self.lab.zk_view(zk, c.mono)["regs_age_s"]), (100.0, 4.0))

    def test_mono_age_is_none_without_both_times(self):
        self.assertIsNone(self.mod.mono_age(None, 5.0))
        self.assertIsNone(self.mod.mono_age(5.0, None))
        self.assertIsNone(self.mod.mono_age(float("nan"), 5.0))
        self.assertEqual(self.mod.mono_age(5.0, 5.002), 0.002)


if __name__ == "__main__":
    unittest.main()
