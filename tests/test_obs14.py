"""Round 14, obs side (audit round 13): process-down evidence is admitted by the ops helper's
monotonic read-back age (#2, backend); every admin/ops action event carries its structured action
(C46, #5 producer); a quorum condition first seen is dated from the completed reads that established
it (#7); the client library log reader's health is published (C48, #8)."""

import errno
import json
import logging
import os
import tempfile
import threading
import time
import unittest
import urllib.error
from io import BytesIO
from unittest import mock

from pulsarlab import logic
from tests.test_obs4 import LabCase
from tests.test_obs5 import MNTR
from tests.test_obs7 import Resp
from tests import test_obs8
from tests.test_obs13 import StepClock

# ---- #2 (backend): process_down admits by the helper's monotonic age -------------------------------


def stop_fault(**kw):
    return {"label": "zk2", "kind": "stop", "phase": "active", "instance": "i:1", "verified_at": 900.0,
            "check": None, "checks": [], **kw}


class ProcessDownMonotonicTest(unittest.TestCase):
    def test_old_check_with_a_young_wall_stamp_is_not_evidence(self):  # the audit's fixture
        f = stop_fault(check={"ok": True, "at": 999.0, "age_s": 100.0})
        self.assertEqual(logic.process_down([f], 1000.0, 0.0), {})  # wall lag 1 s; monotonic 100 s

    def test_young_check_after_a_helper_wall_step_is_evidence(self):
        f = stop_fault(check={"ok": True, "at": 700.0, "age_s": 2.0})  # helper wall stepped forward 298 s
        got = logic.process_down([f], 1000.0, 1.5, now_mono=50.0)["zk2"]
        self.assertEqual((got["age_s"], got["age_from"], got["read_back_mono"]), (3.5, "monotonic", 46.5))
        self.assertEqual(got["read_back_at"], 700.0)  # the wall time stays, for display

    def test_a_check_from_the_wall_future_with_a_monotonic_age_is_evidence(self):
        f = stop_fault(check={"ok": True, "at": 1005.0, "age_s": 1.0})  # helper wall stepped back
        self.assertEqual(logic.process_down([f], 1000.0, 0.0)["zk2"]["age_s"], 1.0)

    def test_injection_read_back_is_aged_by_its_checks_entry(self):
        f = stop_fault(checks=[{"by": "injection", "at": 900.0, "age_s": 40.0, "ok": True}])
        self.assertEqual(logic.process_down([f], 1000.0, 0.0), {})  # wall says 100 s; monotonic 40 s
        f = stop_fault(checks=[{"by": "injection", "at": 900.0, "age_s": 4.0, "ok": True}])
        self.assertEqual(logic.process_down([f], 1000.0, 0.0)["zk2"]["age_s"], 4.0)
        other = stop_fault(checks=[{"by": "injection", "at": 899.0, "age_s": 4.0, "ok": True}])
        self.assertEqual(logic.process_down([other], 1000.0, 0.0), {})  # not the same read-back: wall, 100 s

    def test_without_a_monotonic_age_field_the_wall_rule_stays(self):
        # round 15 (audit 14 #3): only a helper that predates the field (no "age_s" key) gets the
        # wall rule; an explicit null or negative age is unknown and never rebuilt from wall stamps
        f = stop_fault(check={"ok": True, "at": 990.0})
        got = logic.process_down([f], 1000.0, 0.0)["zk2"]
        self.assertEqual((got["age_s"], got["age_from"]), (10.0, "wall"))
        self.assertEqual(logic.process_down([stop_fault(check={"ok": True, "at": 1001.0})], 1000.0, 0.0), {})
        for unknown in (None, -1, float("nan"), "1"):
            self.assertEqual(logic.process_down([stop_fault(check={"ok": True, "at": 990.0, "age_s": unknown})],
                                                1000.0, 0.0), {}, unknown)

    def test_a_failed_check_is_still_unknown(self):
        f = stop_fault(check={"ok": None, "at": 999.0, "age_s": 1.0})
        self.assertEqual(logic.process_down([f], 1000.0, 0.0), {})


class ProcessDownThroughReadZkTest(LabCase):
    """The real entry: read_zk with an unreachable member and a current faults list."""

    def setUp(self):
        super().setUp()
        self.clock = StepClock()
        p = mock.patch.object(self.mod, "time", self.clock)
        p.start()
        self.addCleanup(p.stop)
        if "faults" not in self.lab.sources:
            self.lab.sources["faults"] = self.mod.Source("faults", 1, 4, lambda prev: prev, "faults", self.lab.lock)

    def read(self, check):
        c = self.clock
        self.lab.sources["faults"].publish({"faults": [stop_fault(check=check)], "history": [], "at": c.time(),
                                            "mono": c.mono, "options": {}}, ok=True)

        def word(cmd, hp, timeout=1.0):
            if hp.startswith("zk2"):
                raise OSError("unreachable")
            return MNTR.format("follower") if cmd == "mntr" else logic.ZK_NOT_SERVING
        with mock.patch.object(self.mod, "zk_word", word), \
                mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181", "zk2:2181", "zk3:2181"]):
            zk = self.lab.read_zk(None)
        return next(m for m in zk["members"] if m["name"] == "zk2")["process_down"]

    def test_stale_by_monotonic_age_is_not_process_down_evidence(self):
        self.assertIsNone(self.read({"ok": True, "at": self.clock.time() - 1, "age_s": 100.0}))

    def test_current_by_monotonic_age_is(self):
        got = self.read({"ok": True, "at": self.clock.time() - 300, "age_s": 1.0})
        self.assertEqual((got["age_from"], got["age_s"]), ("monotonic", 1.0))


# ---- #7: a quorum condition is dated from the reads that established it -----------------------------


class QuorumFirstObservationTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = StepClock()
        p = mock.patch.object(self.mod, "time", self.clock)
        p.start()
        self.addCleanup(p.stop)

    def read(self, reply, prev=None):
        def word(cmd, hp, timeout=1.0):
            self.clock.mono += 1.0  # each member's mntr and srvr take a second: 2 s per member
            return reply(cmd)
        with mock.patch.object(self.mod, "zk_word", word), \
                mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181", "zk2:2181", "zk3:2181"]):
            return self.lab.read_zk(prev)

    def test_quorum_loss_is_dated_from_the_last_member_reply(self):  # the audit's reproduction
        zk = self.read(lambda cmd: MNTR.format("follower") if cmd == "mntr" else logic.ZK_NOT_SERVING)
        self.assertIs(zk["quorum"], False)
        self.assertEqual(zk["down_since_mono"], 106.0)  # not 100, before any reply
        self.assertEqual(zk["down_since"], self.clock.time())
        self.assertEqual((zk["members_read_from_mono"], zk["members_read_to_mono"]), (100.0, 106.0))
        self.assertEqual(self.lab.zk_view(zk, 106.0)["down_since_age_s"], 0.0)
        self.assertEqual(self.lab.zk_view(zk, 108.0)["members_read_age_s"], 2.0)
        # kept on the next read: the condition still dates from its first establishing read
        again = self.read(lambda cmd: MNTR.format("follower") if cmd == "mntr" else logic.ZK_NOT_SERVING, zk)
        self.assertEqual(again["down_since_mono"], 106.0)
        self.assertEqual(again["members_read_to_mono"], 112.0)

    def test_unknown_quorum_is_dated_the_same_way(self):
        def reply(cmd):
            raise OSError("unreachable")
        zk = self.read(reply)
        self.assertIsNone(zk["quorum"])
        # mntr fails on each member: one second each
        self.assertEqual((zk["unknown_since_mono"], zk["members_read_from_mono"]), (103.0, 100.0))


# ---- C46 / #5 (producer): structured action events -----------------------------------------------------


class AdminActionEventTest(test_obs8.ChangeOutcomeTest):
    def test_accepted_unloads_carry_their_action(self):
        for body, scope, target in (({"action": "unload_namespace"}, "namespace", "lab/demo"),
                                    ({"action": "unload_partition", "partition": 2}, "partition", 2)):
            with self.admin_reply(204, b""):
                code, got = self.post("/api/action", body)
            self.assertEqual(code, 200, got)
            ev = self.lab.events[-1]
            self.assertIn("accepted by the admin API (HTTP 204)", ev["msg"])  # the text stays
            act = ev["action"]
            self.assertEqual((act["kind"], act["scope"], act["target"], act["accepted"], act["status"]),
                             ("unload", scope, target, True, 204))

    def test_a_refused_unload_is_an_event_with_accepted_false(self):
        err = urllib.error.HTTPError("http://a", 500, "err", {}, BytesIO(b"boom"))
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", side_effect=err):
            code, _ = self.post("/api/action", {"action": "unload_partition", "partition": 1})
        self.assertEqual(code, 502)
        ev = self.lab.events[-1]
        self.assertEqual((ev["action"]["accepted"], ev["action"]["status"], ev["action"]["kind"]), (False, 500, "unload"))
        self.assertIn("refused by the admin API (HTTP 500)", ev["msg"])
        self.assertNotIn("accepted", ev["msg"])

    def test_no_answer_is_accepted_null(self):
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", side_effect=OSError("connection reset")):
            self.post("/api/action", {"action": "unload_namespace"})
        ev = self.lab.events[-1]
        self.assertEqual((ev["action"]["accepted"], ev["action"]["status"]), (None, None))
        self.assertIn("whether the request arrived", ev["msg"])

    def test_accepted_with_an_unreadable_reply_is_accepted(self):
        with self.admin_reply(204, b"{not json"):
            self.post("/api/action", {"action": "unload_namespace"})
        ev = self.lab.events[-1]
        self.assertEqual((ev["action"]["accepted"], ev["action"]["status"]), (True, 204))
        self.assertIn("could not be read", ev["msg"])

    def test_add_partition_and_reconcile(self):
        def call(method, path, body=None, ok=(200, 204), accepted=None, reply=None):
            if reply is not None:
                reply["status"] = 204
            return {"partitions": 2} if method == "GET" else None
        self.lab.admin.call = call
        self.lab.action({"action": "add_partition"})
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["kind"], act["scope"], act["count_from"], act["count_to"], act["accepted"]),
                         ("add_partition", "topic", 2, 3, True))
        with mock.patch.object(self.lab, "_drain"):
            self.lab.action({"action": "reconcile"})
        self.lab.lifecycle.release()
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["kind"], act["phase"]), ("reconcile", "requested"))

    def test_events_without_an_action_have_no_key(self):
        self.lab.event("cluster", "something observed")
        self.assertNotIn("action", self.lab.events[-1])


class OpsActionEventTest(LabCase):
    def send(self, outcome, body, path):
        def opener(req, timeout=None):
            if isinstance(outcome, BaseException):
                raise outcome
            r = Resp(json.dumps(outcome).encode())
            r.status = 200
            return r
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=opener):
            return self.lab.ops_call(body, path, origin="run r1 (x)")

    def test_fault_success(self):
        self.send({"message": "broker-1: stop, for 30s", "fault": {"instance": "inc:4"}},
                  {"what": "broker", "n": 1, "kind": "stop", "seconds": 30}, "/fault")
        ev = self.lab.events[-1]
        self.assertEqual(ev["msg"], "broker-1: stop, for 30s")
        self.assertEqual(ev["action"], {"kind": "fault", "scope": "broker", "target": "broker-1", "accepted": True,
                                        "status": 200, "path": "/fault", "fault_kind": "stop", "seconds": 30,
                                        "instance": "inc:4"})
        self.assertEqual(ev["origin"], "run r1 (x)")

    def test_restore_reset_ack_and_zookeeper_targets(self):
        self.send({"message": "ok"}, {"what": "zookeeper", "n": 2}, "/restore")
        self.assertEqual(self.lab.events[-1]["action"]["target"], "zk2")
        self.send({"message": "ok"}, {"all": True}, "/restore")
        self.assertEqual(self.lab.events[-1]["action"]["scope"], "all")
        self.send({"message": "ok"}, {}, "/reset")
        self.assertEqual(self.lab.events[-1]["action"]["scope"], "cluster")
        self.send({"message": "ok"}, {"id": "u7"}, "/unresolved/ack")
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["kind"], act["target"]), ("ack", "u7"))

    def test_refusal_and_no_answer_are_events(self):
        err = urllib.error.HTTPError("http://ops/x", 409, "err", {},
                                     BytesIO(json.dumps({"error": "busy", "mutated": False}).encode()))
        with self.assertRaises(self.mod.Busy):
            self.send(err, {"op": "stop", "what": "broker", "n": 1}, "/op")
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["kind"], act["op"], act["accepted"], act["status"], act["mutated"]),
                         ("op", "stop", False, 409, False))
        with self.assertRaises(RuntimeError):
            self.send(OSError("refused"), {"op": "stop", "what": "broker", "n": 1}, "/op")
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["accepted"], act["status"], act["mutated"]), (None, None, None))

    def test_fault_ending_event_is_structured(self):
        W = 1_700_000_000.0
        f = {"label": "broker-1", "kind": "stop", "instance": "i:1", "seconds": 30}
        h = {**f, "ended": "expired", "since": W, "ended_at": W + 31}
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod, "http_json", return_value={"faults": [], "history": [h], "read_at": W + 40}):
            self.lab.read_faults({"faults": [f], "at": W + 10})
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["kind"], act["target"], act["instance"], act["ended"], act["accepted"]),
                         ("fault_ended", "broker-1", "i:1", "expired", None))


# ---- C48 / #8: client-log health -------------------------------------------------------------------------


class Records(logging.Handler):
    def __init__(self):
        super().__init__()
        self.got, self.seen = [], threading.Event()

    def emit(self, record):
        self.got.append((record.getMessage(), getattr(record, "partial", None)))
        self.seen.set()


def wait(cond, s=5.0):
    end = time.monotonic() + s
    while not cond() and time.monotonic() < end:
        time.sleep(0.02)
    return cond()


class ClientLogHealthTest(LabCase):
    def setUp(self):
        super().setUp()
        self.saved = self.mod._client_log_path
        self.addCleanup(setattr, self.mod, "_client_log_path", self.saved)
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.dir = d.name

    def test_blank_lines_are_counted_so_the_totals_add_up(self):
        r = self.mod.ClientLogReader(os.path.join(self.dir, "b.fifo"), self.mod.ClientLog(self.lab))
        r.start()
        with open(r.path, "w") as w:
            w.write("\n   \nx | some text\n")
        deadline = time.monotonic() + 5
        while r.blank + r.handler.counts()["filtered"] + r.handler.counts()["shown"] < 3 and time.monotonic() < deadline:
            time.sleep(0.05)
        v = r.view()
        self.assertEqual(v["blank"], 2)
        self.assertEqual(v["lines"] - v["dropped"], v["shown"] + v["suppressed"] + v["filtered"] + v["handler_errors"]
                         + v["queued"] + v["blank"])

    def test_unstarted_reader_counts_nothing(self):
        cl = self.lab.state(0)["client_log"]
        self.assertEqual((cl["path"], cl["reader_alive"], cl["dropped"], cl["error"]), (None, False, None, "not started"))

    def test_an_unmakeable_fifo_is_in_state(self):
        with mock.patch.object(self.mod, "CLIENT_LOG_FIFO", "/nonexistent-dir/c.fifo"):
            self.mod.start_client_log(self.lab)
        cl = self.lab.state(0)["client_log"]
        self.assertIsNone(cl["lines"])
        self.assertIn("could not be made", cl["error"])

    def test_state_publishes_drops_suppression_and_lines(self):  # extends the overflow test to the API
        block = threading.Event()
        self.addCleanup(block.set)
        hint = self.mod.LOG_HINTS[0]
        orig = self.mod.ClientLog.emit

        def slow(h, record):
            block.wait()
            return orig(h, record)
        init = self.mod.ClientLogReader.__init__

        def small(reader, path, handler, depth=1000):
            init(reader, path, handler, depth=2)
        with mock.patch.object(self.mod, "CLIENT_LOG_FIFO", os.path.join(self.dir, "c.fifo")), \
                mock.patch.object(self.mod.ClientLog, "emit", slow), \
                mock.patch.object(self.mod.ClientLogReader, "__init__", small):
            self.mod.start_client_log(self.lab)
            r = self.lab.client_log
            with open(r.path, "w") as w:
                for i in range(50):
                    w.write(f"x | {hint} {i}\n")
                    w.flush()
            self.assertTrue(wait(lambda: r.lines == 50))
            block.set()
            h = r.handler
            self.assertTrue(wait(lambda: r.lines - r.dropped == h.shown + h.suppressed + h.filtered))
        cl = self.lab.state(0)["client_log"]
        self.assertEqual(cl["path"], os.path.join(self.dir, "c.fifo"))
        self.assertTrue(cl["reader_alive"])
        self.assertEqual(cl["lines"], 50)
        self.assertGreater(cl["dropped"], 0)
        self.assertEqual(cl["lines"] - cl["dropped"], cl["shown"] + cl["suppressed"] + cl["filtered"]
                         + cl["handler_errors"] + cl["queued"] + cl["blank"])
        self.assertGreaterEqual(cl["suppressed"], 1)  # the same shape within 10 s
        self.assertIsNone(cl["error"])

    def test_handler_errors_are_counted(self):
        class Bad(logging.Handler):
            def emit(self, record):
                raise ValueError("bad line")

        r = self.mod.ClientLogReader(os.path.join(self.dir, "c.fifo"), Bad())
        r.start()
        with open(r.path, "w") as w:
            w.write("one\ntwo\n")
        self.assertTrue(wait(lambda: r.handler_errors == 2))
        v = r.view()
        self.assertEqual((v["handler_errors"], v["lines"]), (2, 2))
        self.assertIn("bad line", v["last_handler_error"])

    def test_an_over_long_fragment_is_marked_partial(self):
        h = Records()
        r = self.mod.ClientLogReader(os.path.join(self.dir, "c.fifo"), h)
        r.start()
        with open(r.path, "w") as w:
            w.write("a" * 70000)
            w.flush()
            self.assertTrue(wait(lambda: len(h.got) >= 1))
            w.write("tail\nwhole\n")
        self.assertTrue(wait(lambda: len(h.got) >= 3))
        (first, p1), (second, p2), (third, p3) = h.got
        # round 15: pieces at fixed offsets (the first MAX_LINE bytes cut, the rest continuation)
        self.assertEqual((first, p1), ("a" * 65536, "partial line, cut"))
        self.assertEqual((second, p2), ("a" * (70000 - 65536) + "tail", "partial line, continuation"))
        self.assertEqual((third, p3), ("whole", None))
        self.assertEqual(r.view()["partial_lines"], 2)

    def test_client_log_shows_a_partial_line_as_such(self):
        lab = mock.MagicMock()
        cl = self.mod.ClientLog(lab)
        hint = self.mod.LOG_HINTS[0]
        cl.handle(logging.makeLogRecord({"msg": f"{hint} xyz", "levelno": logging.INFO, "partial": "partial line, cut"}))
        lab.event.assert_called_once()
        self.assertTrue(lab.event.call_args[0][1].startswith("client lib (partial line, cut): "))
        cl.handle(logging.makeLogRecord({"msg": "uninteresting", "levelno": logging.INFO}))
        self.assertEqual(cl.counts(), {"filtered": 1, "suppressed": 0, "shown": 1})

    def test_a_failed_read_ends_visibly_and_writers_get_epipe(self):
        go = threading.Event()
        real_read = os.read

        def failing(fd, n):
            if threading.current_thread().name == "client-log-read":
                go.wait(5)
                raise OSError(errno.EIO, "input/output error")
            return real_read(fd, n)
        with mock.patch.object(self.mod.os, "read", failing):
            r = self.mod.ClientLogReader(os.path.join(self.dir, "c.fifo"), Records())
            r.start()
            wfd = os.open(r.path, os.O_WRONLY | os.O_NONBLOCK)  # the library's writer, open before the failure
            self.addCleanup(os.close, wfd)
            go.set()
            self.assertTrue(wait(lambda: not r.reader_alive))
        v = r.view()
        self.assertIn("input/output error", v["error"])
        self.assertFalse(v["reader_alive"])
        with self.assertRaises(BrokenPipeError):  # no reader left: never a write blocked forever
            os.write(wfd, b"line\n")


if __name__ == "__main__":
    unittest.main()
