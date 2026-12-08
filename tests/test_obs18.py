"""Round 18, obs side (audit round 17): a sample or trace is never finished, swept or published as
sent before its message was sent, and never keeps a provisional send time (#5); Lab.reading()
returns capture_mono, its capture's lab-monotonic time taken after the lock (#8 producer, C59)."""

import copy
import json
import unittest
from types import SimpleNamespace
from unittest import mock

from pulsarlab.samples import Sampler

from tests.test_obs4 import LabCase
from tests.test_obs13 import StepClock
from tests.test_obs16 import SlowLock


class PendingSendTest(LabCase):
    """ProducerApp.send through the real lab, its sampler (30 s timeout) and the resolver's sweep."""

    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        self.lab.sampler = Sampler(1000.0, clock=c.monotonic, prefix="t")
        p = mock.patch.object(self.mod, "time", c)
        p.start()
        self.addCleanup(p.stop)
        self.lock = SlowLock(self.lab.lock, c)
        self.lab.lock = self.lock
        self.addCleanup(setattr, self.lab, "lock", self.lock.inner)
        self.lab.trace, self.lab.trace_armed = {"id": "tr1", "armed": c.time()}, "tr1"
        self.seen = {}

    def app(self, send_async):
        class Producer:
            pass
        p = self.mod.ProducerApp(self.lab, 1)
        p.producer = Producer()
        p.producer.send_async = send_async
        return p

    def frame_trace(self):
        """What a frame publishes of the trace (frame_view: dict(self.trace))."""
        return dict(self.lab.trace) if self.lab.trace else None

    def stall_serialization(self, secs=31.0):
        """json.dumps of the payload body takes `secs`; meanwhile the resolver sweeps and a frame
        is taken (the audit's 31 fake seconds)."""
        real, lab, c, seen = json.dumps, self.lab, self.clock, self.seen

        def dumps(obj, *a, **k):
            if isinstance(obj, dict) and "x" in obj and "before" not in seen:
                c.mono += secs
                with lab.lock:
                    lab.sampler.sweep()
                seen["before"] = {"finished": lab.sampler.take(), "live": dict(lab.sampler.live),
                                  "pending": copy.deepcopy(lab.sampler.pending), "trace": self.frame_trace()}
            return real(obj, *a, **k)
        return mock.patch.object(self.mod, "json", SimpleNamespace(dumps=dumps, loads=json.loads))

    def test_a_stalled_send_is_not_finished_before_it_is_sent(self):  # the audit's fixture
        sent = {}

        def send_async(data, cb, partition_key=None):
            sent["call_mono"], sent["call_wall"], sent["data"] = self.clock.mono, self.clock.time(), json.loads(data)
        with self.stall_serialization():
            self.app(send_async).send()
        before = self.seen["before"]
        self.assertEqual(before["finished"], [])  # not swept as an incomplete sent message
        self.assertEqual(before["live"], {})
        self.assertEqual(len(before["pending"]), 1)
        self.assertNotIn("t_send", next(iter(before["pending"].values())))
        self.assertIsNone(before["trace"].get("t_send"))  # the page says "armed", never "called send"
        data = sent["data"]
        s = self.lab.sampler.live[data["sm"]]
        self.assertEqual(s["t_send"], data["t"])
        self.assertEqual(self.lab.sampler.mono[data["sm"]]["send"], data["m"])
        self.assertEqual(data["m"], sent["call_mono"])
        self.assertGreaterEqual(data["m"], 131.0)
        self.assertEqual(self.lab.trace["t_send"], data["t"])
        self.assertEqual(self.lab.sampler.pending, {})
        self.lab.sampler.sweep()  # the timeout runs from the real send, not from the pick
        self.assertIn(data["sm"], self.lab.sampler.live)

    def test_contention_after_the_call_delays_only_the_commit(self):
        sent = {}

        def send_async(data, cb, partition_key=None):
            sent["data"], sent["cb"] = json.loads(data), cb
            self.lock.slow = True  # the commit's lock acquisition waits 10 s
        self.app(send_async).send()
        self.lock.slow = False
        data = sent["data"]
        self.assertEqual(self.lab.sampler.mono[data["sm"]]["send"], data["m"])
        self.assertEqual(self.lab.sampler.live[data["sm"]]["t_send"], data["t"])
        self.assertEqual(self.lab.trace["t_send"], data["t"])
        self.clock.mono += 1.0
        msg_id = SimpleNamespace(partition=lambda: 0, ledger_id=lambda: 7, entry_id=lambda: 1)
        with mock.patch.object(self.mod.threading, "Thread"):
            sent["cb"](self.mod.pulsar.Result.Ok, msg_id)
        self.assertGreater(self.lab.sampler.live[data["sm"]]["ack_ms"], 10000.0)  # 10 s lock + 1 s, from the stamp
        self.assertEqual(self.lab.pub_lat[-1], self.lab.sampler.live[data["sm"]]["ack_ms"])

    def test_an_answer_before_the_commit_commits_with_the_real_stamp(self):
        sent = {}
        msg_id = SimpleNamespace(partition=lambda: 0, ledger_id=lambda: 7, entry_id=lambda: 1)

        def send_async(data, cb, partition_key=None):
            sent["data"] = json.loads(data)
            self.clock.mono += 0.25
            with mock.patch.object(self.mod.threading, "Thread"):
                cb(self.mod.pulsar.Result.Ok, msg_id)  # the answer, on its thread, before send_async returns
            sent["after_cb"] = dict(self.lab.sampler.live.get(sent["data"]["sm"]) or {})
        self.app(send_async).send()
        data = sent["data"]
        self.assertEqual(sent["after_cb"]["t_send"], data["t"])
        self.assertEqual(sent["after_cb"]["ack_ms"], 250.0)
        s = self.lab.sampler.live[data["sm"]]
        self.assertEqual((s["t_send"], s["ack_ms"]), (data["t"], 250.0))  # the producer's commit changed nothing
        self.assertEqual((self.lab.trace["t_send"], self.lab.trace["ack_ms"]), (data["t"], 250.0))
        self.assertEqual(self.lab.sampler.unsent, 0)

    def test_a_failed_answer_before_the_commit_is_finished_once(self):
        sent = {}

        def send_async(data, cb, partition_key=None):
            sent["data"] = json.loads(data)
            cb("Result.Timeout", SimpleNamespace(partition=lambda: 0, ledger_id=lambda: -1,
                                                               entry_id=lambda: -1))
        self.app(send_async).send()
        fin = self.lab.sampler.take()
        self.assertEqual([(f["id"], f["status"], f["t_send"]) for f in fin],
                         [(sent["data"]["sm"], "failed", sent["data"]["t"])])
        self.assertEqual((self.lab.sampler.live, self.lab.sampler.pending), ({}, {}))

    def test_a_delivery_before_the_commit_commits_from_the_payload(self):
        sent = {}
        cons = self.mod.ConsumerApp(self.lab, 1)
        cons.consumer = SimpleNamespace(acknowledge=lambda m: None)

        def send_async(data, cb, partition_key=None):
            sent["data"] = d = json.loads(data)
            self.clock.mono += 0.5  # delivered before the producer's answer and before the call returns
            msg = SimpleNamespace(data=lambda: data, redelivery_count=lambda: 0,
                                  topic_name=lambda: "persistent://lab/demo/orders-partition-0")
            cons._handle(msg, self.clock.time(), self.clock.mono)
            sent["live"] = dict(self.lab.sampler.live.get(d["sm"]) or {})
            sent["trace"] = self.frame_trace()
        self.app(send_async).send()
        data = sent["data"]
        self.assertEqual(sent["live"]["t_send"], data["t"])
        self.assertAlmostEqual(sent["live"]["recv_ms"], 500.0)
        self.assertEqual(sent["trace"]["t_send"], data["t"])
        self.assertAlmostEqual(sent["trace"]["recv_ms"], 500.0)
        self.assertEqual(self.lab.sampler.mono[data["sm"]]["send"], data["m"])

    def test_a_refused_send_is_dropped_not_finished(self):
        sent = {}

        def send_async(data, cb, partition_key=None):
            sent["data"], sent["call_wall"] = json.loads(data), self.clock.time()
            raise RuntimeError("closed")
        self.app(send_async).send()
        sm = self.lab.sampler
        self.assertEqual((sm.live, sm.pending, sm.take()), ({}, {}, []))
        self.assertEqual(sm.unsent, 1)
        self.assertEqual(self.lab.meta()["samples_unsent"], 1)
        tr = self.lab.trace
        self.assertEqual((tr["status"], tr["result"]), ("failed", "rejected: RuntimeError"))
        self.assertEqual(tr["t_send"], sent["data"]["t"])  # the refused call's own stamp

    def test_a_failure_before_the_call_sends_nothing(self):
        def boom(obj, *a, **k):
            raise ValueError("cannot serialize")
        calls = []
        with mock.patch.object(self.mod, "json", SimpleNamespace(dumps=boom, loads=json.loads)):
            with self.assertRaises(ValueError):
                self.app(lambda *a, **k: calls.append(a)).send()
        self.assertEqual(calls, [])
        self.assertEqual((self.lab.sampler.live, self.lab.sampler.pending, self.lab.sampler.take()), ({}, {}, []))
        self.assertEqual(self.lab.sampler.unsent, 1)
        self.assertIsNone(self.lab.trace.get("t_send"))


class SamplerPendingTest(unittest.TestCase):
    def setUp(self):
        self.mono = [10.0]
        self.s = Sampler(1000.0, timeout=30.0, clock=lambda: self.mono[0], prefix="p")

    def test_a_pending_sample_is_in_no_view(self):
        sid = self.s.reserve("e", "k", 1, mono=10.0)
        self.s.sent(sid, producer="producer-1", ledger=3, entry=1)
        self.mono[0] = 1000.0
        self.s.sweep()
        self.assertEqual(self.s.take(), [])
        self.assertEqual(self.s.need_ensemble(), {})
        self.assertIsNone(self.s.received(sid, 1.0, "consumer-1", "e", "k", 1, mono=1000.0))  # no stamps: untimed
        self.s.acked(sid, 1.0, False, "Timeout", mono=1000.0)  # an answer is only recorded once committed
        self.assertEqual(self.s.take(), [])
        self.assertIn(sid, self.s.pending)

    def test_a_delivery_needs_finite_payload_stamps(self):
        for bad in [None, (None, 1.0), ("1", 2.0), (1.0, float("nan")), (True, 1.0), (1.0,)]:
            sid = self.s.reserve("e", "k", 1, mono=self.mono[0])
            self.assertIsNone(self.s.received(sid, 1.0, "c", "e", "k", 1, mono=self.mono[0], sent=bad), bad)
            self.s.drop(sid)
            self.mono[0] += 1
        sid = self.s.reserve("e", "k", 1, mono=self.mono[0])
        self.assertEqual(self.s.received(sid, 5.0, "c", "e", "k", 1, mono=self.mono[0] + 0.2,
                                         sent=(4.0, self.mono[0])), 0)
        self.assertAlmostEqual(self.s.live[sid]["recv_ms"], 200.0)

    def test_a_foreign_identity_never_commits(self):
        sid = self.s.reserve("e", "k", 1, mono=10.0)
        self.assertIsNone(self.s.received(sid, 1.0, "c", "e", "k", 2, mono=10.0, sent=(1.0, 10.0)))
        self.assertEqual(self.s.mismatched_fields["seq"], 1)
        self.assertIn(sid, self.s.pending)

    def test_pending_samples_count_toward_the_cap(self):
        for i in range(200):
            self.assertIsNotNone(self.s.reserve("e", "k", i, mono=self.mono[0]))
            self.mono[0] += 1
        self.assertIsNone(self.s.reserve("e", "k", 999, mono=self.mono[0]))

    def test_drop_only_forgets_pending(self):
        sid = self.s.pick(1.0, "e", "k", 1, mono=10.0)
        self.assertFalse(self.s.drop(sid))
        self.assertIn(sid, self.s.live)
        self.assertEqual(self.s.unsent, 0)


class ReadingCaptureTest(LabCase):
    def test_capture_mono_is_taken_after_the_lock(self):  # the audit's 7 s wait before the capture
        c = StepClock()
        lock = SlowLock(self.lab.lock, c, wait=7.0)
        lock.slow = True
        self.lab.lock = lock
        self.addCleanup(setattr, self.lab, "lock", lock.inner)
        with mock.patch.object(self.mod, "time", c):
            asked = c.mono
            r = self.lab.reading()
        self.assertEqual(r["capture_mono"], asked + 7.0)
        lock.slow = False


if __name__ == "__main__":
    unittest.main()
