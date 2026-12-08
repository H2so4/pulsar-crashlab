"""Pure tests for the sampled real messages:  python3 -m unittest discover"""

import unittest

from pulsarlab.samples import Sampler

ID = ("e1", "conv-000001", 1)  # epoch, conversation, sequence number


class Clock:
    """A monotonic clock the test moves."""

    def __init__(self, t=0.0):
        self.t = t

    def __call__(self):
        return self.t


class SamplerTest(unittest.TestCase):
    def test_rate_capped(self):
        clock = Clock()
        s = Sampler(per_sec=4, clock=clock)
        picked = []
        for t in range(100):  # 100 sends over one second of the monotonic clock
            clock.t = t / 100
            picked.append(s.pick(1e9))
        self.assertEqual(sum(1 for x in picked if x), 4)

    def test_wall_clock_steps_neither_pace_nor_expire(self):  # audit 3 #24
        clock = Clock(100.0)
        s = Sampler(per_sec=1, timeout=5, clock=clock)
        sid = s.pick(5000.0, *ID)
        self.assertIsNone(s.pick(10.0, *ID))  # the wall clock stepped back: pacing is monotonic
        s.sweep()
        self.assertIn(sid, s.live)  # a wall step forward would have expired it; monotonic says 0 s
        clock.t = 106.0
        s.sweep()
        (done,) = s.take()
        self.assertEqual((done["status"], done["t_send"]), ("incomplete", 5000.0))
        self.assertTrue(all(not k.endswith("mono") for k in done))  # monotonic times stay inside

    def test_full_life(self):
        clock = Clock(50.0)
        s = Sampler(per_sec=10, clock=clock)
        sid = s.pick(1.0, "e1", "conv-000001", 1)
        s.sent(sid, producer="producer-1", key="conv-000001")
        clock.t = 50.004
        s.acked(sid, 1.004, True, "Ok", partition=2, ledger=7, entry=41)
        self.assertEqual(s.received(sid, 1.006, "consumer-1", *ID), 0)
        s.consumer_acked(sid, 0, 1.007)
        self.assertEqual(s.take(), [])  # the ensemble is not known yet
        self.assertEqual(s.need_ensemble(), {7: (50.004, [(sid, 41)])})  # the receipt, monotonic
        s.set_ensemble(sid, ["bookie-3", "bookie-1"], ["bookie-3", "bookie-1"], "ledger metadata", 1.2)
        (done,) = s.take()
        self.assertEqual(done["status"], "complete")
        # ensemble order is kept: it is what places entries
        self.assertEqual((done["t_recv"], done["consumer"], done["ensemble"]), (1.006, "consumer-1", ["bookie-3", "bookie-1"]))
        self.assertEqual((done["write_set"], done["ensemble_read_at"]), (["bookie-3", "bookie-1"], 1.2))
        self.assertEqual(s.take(), [])

    def test_metadata_failure_is_not_an_empty_ensemble(self):
        # finding 29: a failed metadata read used to complete the sample with ensemble [].
        clock = Clock(1.0)
        s = Sampler(per_sec=10, timeout=30, clock=clock)
        sid = s.pick(1.0, *ID)
        clock.t = 1.01
        s.acked(sid, 1.01, True, "Ok", partition=0, ledger=7, entry=3)
        s.consumer_acked(sid, 0, 1.02)
        clock.t = 1.5
        s.ensemble_failed(sid, "no bookie answered", retry_in=2.0)
        s.set_ensemble(sid, [], None, "ledger metadata", 1.6)  # an empty ensemble is not an answer
        self.assertEqual(s.take(), [])
        clock.t = 2.0
        self.assertEqual(s.need_ensemble(), {})  # waiting for the retry
        clock.t = 3.6
        self.assertEqual(s.need_ensemble(), {7: (1.01, [(sid, 3)])})  # retried within the window
        clock.t = 40.0
        s.sweep()
        (done,) = s.take()
        self.assertEqual(done["status"], "incomplete")
        self.assertNotIn("ensemble", done)
        self.assertEqual((done["ensemble_error"], done["ensemble_tries"]), ("no bookie answered", 1))
        self.assertNotIn("ensemble_retry_at", done)

    def test_failed_finishes_at_once(self):
        s = Sampler(per_sec=10)
        sid = s.pick(1.0)
        s.acked(sid, 1.5, False, "Timeout")
        (done,) = s.take()
        self.assertEqual((done["status"], done["result"]), ("failed", "Timeout"))

    def test_redelivery_keeps_first_receipt(self):
        s = Sampler(per_sec=10)
        sid = s.pick(1.0, *ID)
        s.received(sid, 1.1, "consumer-1", *ID)
        s.received(sid, 2.1, "consumer-2", *ID)
        self.assertEqual(s.live[sid]["consumer"], "consumer-1")
        self.assertEqual(s.live[sid]["redelivered"], 1)

    def test_each_delivery_keeps_its_own_ack(self):  # audit 2 #25
        clock = Clock(10.0)
        s = Sampler(per_sec=10, clock=clock)
        sid = s.pick(1.0, *ID)
        clock.t = 10.5
        s.acked(sid, 1.01, True, "Ok", partition=0, ledger=7, entry=3)
        first = s.received(sid, 1.1, "consumer-1", *ID)  # its acknowledgement fails: never recorded
        clock.t = 11.0
        later = s.received(sid, 2.1, "consumer-2", *ID)
        clock.t = 11.25
        s.consumer_acked(sid, later, 2.2)
        live = s.live[sid]
        self.assertEqual((first, later), (0, 1))
        self.assertNotIn("t_cack", live)  # a later delivery's ack never fills the first delivery's
        # durations are monotonic (audit 3 #24): the wall times say 1.1 s, the clock 0.5 s
        self.assertEqual((live["ack_ms"], live["recv_ms"]), (500.0, 500.0))
        self.assertEqual(live["redeliveries"], [{"n": 1, "consumer": "consumer-2", "t_recv": 2.1, "recv_ms": 1000.0,
                                                 "t_cack": 2.2, "cack_ms": 1250.0}])
        self.assertEqual(live["acked_delivery"], 1)
        s.set_ensemble(sid, ["bookie-1"], ["bookie-1"], "ledger metadata", 2.3)
        (done,) = s.take()
        self.assertEqual(done["status"], "complete")

    def test_identity_must_match(self):  # audit 2 #10
        s = Sampler(per_sec=10, prefix="p")
        sid = s.pick(1.0, *ID)
        self.assertEqual(sid, "sp-1")
        self.assertIsNone(s.received(sid, 1.1, "consumer-9", "old-epoch", "conv-000001", 1))
        self.assertIsNone(s.received(sid, 1.1, "consumer-9", "e1", "conv-000001", 2))
        self.assertNotIn("t_recv", s.live[sid])
        self.assertEqual(s.mismatched, 2)
        self.assertEqual(s.mismatched_fields, {"epoch": 1, "key": 0, "seq": 1})  # audit 3 #13: which field
        s.received(sid, 1.2, "consumer-9", "old-epoch", "conv-000002", 9)  # one delivery, three fields
        self.assertEqual((s.mismatched, s.mismatched_fields), (3, {"epoch": 2, "key": 1, "seq": 2}))
        self.assertNotEqual(Sampler(per_sec=1).pick(1.0, *ID), Sampler(per_sec=1).pick(1.0, *ID))

    def test_timeout_marks_incomplete(self):
        clock = Clock(1.0)
        s = Sampler(per_sec=10, timeout=5, clock=clock)
        sid = s.pick(1.0)
        s.acked(sid, 1.01, True, "Ok", partition=0, ledger=1, entry=0)
        clock.t = 7.0
        s.sweep()
        (done,) = s.take()
        self.assertEqual(done["status"], "incomplete")
        self.assertNotIn("t_recv", done)

    def test_off(self):
        self.assertIsNone(Sampler(per_sec=0).pick(1.0))


if __name__ == "__main__":
    unittest.main()
