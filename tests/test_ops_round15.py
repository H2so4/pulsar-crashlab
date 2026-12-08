"""The ops helper, audit round 14, ops finding:

11. (producer, C50) every listed fault carries deadline_in_s, the monotonic seconds to its
   timer's end, unrounded (> 0 while time is left, <= 0 once due, negative past it), and
   next_try_in_s, the monotonic seconds to the next revert try this process scheduled (null
   when it scheduled none: no failed revert, or ops restarted since). left (rounded up) and
   overdue_s stay as they were. The sweep adds until_in_s to each held barrier.
   Audit fixture: 0.1 s actually left when listed, left 1, list age 0.5 s: left less the age
   still says time is left; deadline_in_s less the age says the timer is due.
   crashlab status prints deadline_in_s, and left only as "at most N s left"."""

import os
import subprocess
import sys
import tempfile
import time

from tests.test_ops import Server, ops, wrapper_script
from tests.test_ops_round10 import StateLab

TMP = tempfile.TemporaryDirectory()
B3 = "pulsar-crashlab-bookie-3"


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class Lab15(StateLab):
    def tearDown(self):  # this module's own state directory (StateLab's is round 10's)
        super(StateLab, self).tearDown()

    def view(self):
        [v] = ops.faults_view()["faults"]
        return v

    def fail_revert(self):
        """A revert that fails every try: ops schedules a retry with backoff (next_try_m)."""
        real = ops.undo

        def undo(fault, log):
            raise RuntimeError("nope")
        ops.undo = undo
        try:
            with self.assertRaises(RuntimeError):
                ops.revert(B3, "expired")
        finally:
            ops.undo = real
        return ops.FAULTS[B3]


class DeadlineInTest(Lab15):
    def test_audit_fixture_0_1_s_left_list_age_0_5(self):
        self.inject(kind="pause", seconds=30)
        ops.FAULTS[B3]["deadline_m"] = ops.mono() + 0.1
        v, age = self.view(), 0.5
        self.assertEqual(v["left"], 1)  # unchanged: a rounded-up bound
        self.assertIsNone(v["overdue_s"])
        self.assertGreater(v["deadline_in_s"], 0)
        self.assertLessEqual(v["deadline_in_s"], 0.1)
        self.assertGreater(v["left"] - age, 0)  # what the page read: "1s left"
        self.assertLess(v["deadline_in_s"] - age, 0)  # what C50 lets it read: due ~0.4 s ago

    def test_sign_agrees_with_overdue_and_is_negative_past_it(self):
        self.inject(kind="pause", seconds=30)
        for ahead in (29.6, 1.2, 0.01, -0.01, -120):
            ops.FAULTS[B3]["deadline_m"] = ops.mono() + ahead
            v = self.view()
            self.assertIsInstance(v["deadline_in_s"], float)
            self.assertEqual(v["deadline_in_s"] > 0, v["overdue_s"] is None, ahead)
            self.assertEqual(v["deadline_in_s"] > 0, v["left"] > 0, ahead)
            self.assertAlmostEqual(v["deadline_in_s"], ahead, delta=0.5)
        self.assertEqual(ops.deadline_in({"deadline_m": 100.0}, 100.25), -0.25)
        self.assertEqual(ops.deadline_in({"deadline_m": 100.0}, 99.9996), 100.0 - 99.9996)  # never rounded to 0

    def test_a_wall_step_does_not_move_it(self):
        self.inject(kind="pause", seconds=30)
        before = self.view()["deadline_in_s"]
        real = ops.time.time
        ops.time.time = lambda: real() + 3600  # the wall clock jumps an hour
        try:
            after = self.view()["deadline_in_s"]
        finally:
            ops.time.time = real
        self.assertAlmostEqual(after, before, delta=0.5)


class NextTryInTest(Lab15):
    def test_null_when_no_retry_is_scheduled(self):
        self.inject(kind="pause", seconds=30)
        v = self.view()
        self.assertIn("next_try_in_s", v)
        self.assertIsNone(v["next_try_in_s"])

    def test_failed_revert_backoff_and_due(self):
        self.inject(kind="pause", seconds=30)
        f = self.fail_revert()
        v = self.view()
        wait = ops.retry_wait(1)
        self.assertEqual(v["restore"]["state"], "not_due")  # its own timer has time left
        self.assertAlmostEqual(v["next_try_in_s"], wait, delta=1)
        f["deadline_m"] = ops.mono() - 1  # timer due: the backoff is what holds the revert
        self.assertEqual(self.view()["restore"]["state"], "retry_wait")
        self.assertGreater(self.view()["next_try_in_s"], 0)
        f["next_try_m"] = ops.mono() - 2  # the backoff is over
        v = self.view()
        self.assertEqual(v["restore"]["state"], "overdue")
        self.assertLess(v["next_try_in_s"], 0)

    def test_audit_wall_step_cannot_make_a_waiting_retry_look_due(self):
        self.inject(kind="pause", seconds=30)
        f = self.fail_revert()
        f["deadline_m"] = ops.mono() - 1
        real = ops.time.time
        ops.time.time = lambda: real() + 3600  # wall clock steps past next_try
        try:
            v = self.view()
            self.assertLess(v["next_try"], ops.time.time())  # the wall time says "due now"
        finally:
            ops.time.time = real
        self.assertEqual(v["restore"]["state"], "retry_wait")  # ops still waits, on the monotonic clock
        self.assertGreater(v["next_try_in_s"], 0)
        self.assertAlmostEqual(v["next_try_in_s"], ops.retry_wait(1), delta=1)

    def test_after_restart_the_saved_wall_next_try_has_no_distance(self):
        self.inject(kind="pause", seconds=30)
        f = self.fail_revert()
        saved_next = f["next_try"]
        self.restart(finish=False)
        v = self.view()
        self.assertEqual(v["next_try"], saved_next)  # what the earlier process planned, kept
        self.assertIsNone(v["next_try_in_s"])  # this process scheduled no retry
        self.assertLessEqual(v["deadline_in_s"], 0)  # caught failed: reverted at once
        self.assertEqual(v["restore"]["state"], "overdue")


class BarrierUntilInTest(Lab15):
    def test_held_barrier_has_monotonic_seconds_left(self):
        h = ops.barrier({"hold": 60, "reason": "x"})
        with ops.STATE:
            [b] = [b for b in ops.holds_view(ops.mono()) if b["id"] == h["id"]]
        self.assertGreater(b["until_in_s"], 55)
        self.assertLessEqual(b["until_in_s"], 60)
        real = ops.time.time
        ops.time.time = lambda: real() - 3600
        try:
            [b2] = [b for b in ops.faults_view()["barrier"] if b["id"] == h["id"]]
        finally:
            ops.time.time = real
        self.assertAlmostEqual(b2["until_in_s"], b["until_in_s"], delta=1)
        ops.seal(h["token"])
        [b3] = [b for b in ops.faults_view()["barrier"] if b["id"] == h["id"]]
        self.assertIsNone(b3["until_in_s"])  # held with no end
        ops.barrier({"release": h["token"]})
        self.assertEqual([b for b in ops.faults_view()["barrier"] if b["id"] == h["id"]], [])

    def test_startup_hold_has_no_end(self):
        with ops.STATE:
            ops.HOLDS[ops.STARTUP_HOLD] = {"id": ops.STARTUP_HOLD, "reason": "starting", "since": time.time(),
                                           "until": None, "until_m": None, "renewed": 0}
            try:
                [b] = [b for b in ops.holds_view(ops.mono()) if b["id"] == ops.STARTUP_HOLD]
            finally:
                ops.HOLDS.pop(ops.STARTUP_HOLD, None)
        self.assertIsNone(b["until_in_s"])


class CrashlabStatusTest(Lab15):
    def status(self):
        with Server() as srv:
            p = subprocess.Popen([sys.executable, "-I", "-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True,
                                 env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
            out, _ = p.communicate(wrapper_script(), timeout=30)
        return out

    def test_prints_the_exact_distance_not_the_rounded_bound(self):
        self.inject(kind="pause", seconds=30)
        ops.FAULTS[B3]["deadline_m"] = ops.mono() + 5.25
        out = self.status()
        self.assertRegex(out, r"bookie-3: pause \(active\), at most 5\.[23] s left\.")  # was "6s left"; C52 bound since round 16
        self.assertNotIn("6s left", out)
