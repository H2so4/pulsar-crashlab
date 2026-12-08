"""Round 10, obs side (audit round 9): the sent frame's own age (#3), duplicate BookKeeper counter
series (#9), delivery cursors (#10, contract C35, producer side), fault-ended events joined by
instance with the requested duration reported as requested (#14), and the delivery card's
classification coverage (contract C31b)."""

import json
import unittest
from io import BytesIO
from unittest import mock

from pulsarlab import logic
from pulsarlab.convo import Ledger
from tests.test_obs8 import NO_BOOKIES, W
from tests.test_obs9 import PREFIX, TickCase


class Out(BytesIO):
    """A stream's wfile: keeps what was written; the n-th data message closes the tab."""

    def __init__(self, stop_after=1):
        super().__init__()
        self.out, self.stop_after = [], stop_after

    def write(self, b):
        self.out.append(bytes(b))
        if b.startswith(b"data: "):
            self.stop_after -= 1
            if not self.stop_after:
                raise OSError("tab closed")
        return len(b)

    def data(self):
        return [json.loads(b[len(b"data: "):]) for b in self.out if b.startswith(b"data: ")]


# ---- #3: the age sent is the age of the frame that was serialized ---------------------------------------


class SentFrameAgeTest(TickCase):
    def test_a_tick_during_serialization_does_not_lend_its_age(self):  # the audit's reproduction
        self.clock.mono += 1
        self.tick()  # frame t = W + 101, measured at mono 101
        self.clock.mono += 6  # the frame is 6 s old when the stream builds its message
        self.mod.LAB = self.lab
        real, ticked = self.mod.to_json, []

        def json_with_a_tick(obj):  # another tick publishes while the message is serialized
            if not ticked and isinstance(obj, dict) and "frames" in obj:
                ticked.append(1)
                self.tick()
            return real(obj)
        h = mock.Mock(wfile=Out())
        with mock.patch.object(self.mod, "to_json", side_effect=json_with_a_tick):
            self.mod.Handler.stream(h)
        body = h.wfile.data()[-1]
        self.assertEqual(body["frames"][-1]["t"], W + 101)
        self.assertEqual(self.lab.frames[-1]["t"], W + 107)  # the newer frame exists
        self.assertEqual(body["age_s"], 6.0)  # the sent frame's age, never the newer frame's 0
        self.assertEqual(body["age_seq"], body["frames"][-1]["seq"])

    def test_state_reply_is_aged_after_serializing(self):
        self.mod.LAB = self.lab
        real = self.mod.to_json

        def slow_json(obj):
            self.clock.mono += 3
            return real(obj)
        sent = []
        h = mock.Mock(path="/api/state")
        h._raw_json = lambda code, body: sent.append((code, body))
        with mock.patch.object(self.mod, "to_json", side_effect=slow_json), \
                mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            self.mod.Handler.do_GET(h)
        code, body = sent[-1]
        self.assertEqual((code, json.loads(body)["age_s"]), (200, 3.0))  # serialization included
        with mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            self.assertEqual(self.lab.state(0)["age_s"], 0.0)

    def test_stream_follows_seq_so_no_frame_is_skipped(self):
        self.clock.mono += 1
        self.tick()
        first, _ = self.lab.stream_msg(True, 0)
        self.clock.mono += 1
        self.tick()
        self.clock.mono += 1
        self.tick()  # two ticks before the next send
        msg, mono = self.lab.stream_msg(False, 0, first["seq"])
        self.assertEqual([f["seq"] for f in msg["frames"]], [first["seq"] + 1, first["seq"] + 2])
        self.assertEqual([p["seq"] for p in msg["series"]], [first["seq"] + 1, first["seq"] + 2])
        self.assertTrue(msg["frames"][0].get("ranges_dropped"))  # earlier frames lite, the newest whole
        self.assertNotIn("ranges_dropped", msg["frames"][-1])
        self.assertEqual(mono, self.clock.mono)
        again, mono2 = self.lab.stream_msg(False, 0, msg["seq"])  # a stalled tick: the newest again
        self.assertEqual([f["seq"] for f in again["frames"]], [msg["seq"]])
        self.assertEqual(mono2, mono)


# ---- #10 (C35): delivery cursors ------------------------------------------------------------------------


class DeliveryCursorTest(TickCase):
    def test_points_and_frames_share_inc_and_seq(self):
        for _ in range(3):
            self.clock.mono += 1
            self.tick()
        pts, frs = list(self.lab.series), list(self.lab.frames)
        self.assertEqual([p["seq"] for p in pts], [1, 2, 3])
        self.assertEqual([(f["inc"], f["seq"]) for f in frs], [(p["inc"], p["seq"]) for p in pts])
        self.assertEqual({p["inc"] for p in pts}, {self.lab.inc})
        self.assertIsInstance(self.lab.inc, str)

    def test_a_backward_wall_step_loses_no_point(self):  # the audit's frame 1000 then 901
        self.clock.mono += 1
        a = self.tick()
        self.clock.step = -99  # the wall clock steps back
        self.clock.mono += 1
        b = self.tick()
        self.assertLess(b["t"], a["t"])
        self.assertEqual(self.lab.series_since(a["t"]), [])  # a wall cursor would lose it
        self.assertEqual(self.lab.series_since((self.lab.inc, a["seq"])), [b])
        self.assertEqual(self.lab.series_since([self.lab.inc, a["seq"]]), [b])
        msg, _ = self.lab.stream_msg(False, 0, a["seq"])
        self.assertEqual(msg["frames"][-1]["t"], b["t"])
        self.assertIsNotNone(b["clock_step_s"])  # C33 evidence reaches the consumer

    def test_another_incarnation_resets_the_cursor(self):
        for _ in range(2):
            self.clock.mono += 1
            self.tick()
        got = self.lab.series_after(("an-earlier-lab", 99))
        self.assertEqual((len(got["points"]), got["cursor_reset"], got["inc"], got["seq"]), (2, True, self.lab.inc, 2))
        got = self.lab.series_after((self.lab.inc, 1))
        self.assertEqual(([p["seq"] for p in got["points"]], got["cursor_reset"]), ([2], False))
        self.assertTrue(self.lab.series_after(None)["cursor_reset"])
        self.assertEqual(self.lab.series_since((self.lab.inc, 2)), [])

    def test_state_reply_carries_the_cursor(self):
        self.clock.mono += 1
        self.tick()
        with mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            got = self.lab.state(0)
        self.assertEqual((got["inc"], got["seq"], got["series"][-1]["seq"]), (self.lab.inc, 1, 1))


# ---- #9: duplicate BookKeeper counter series --------------------------------------------------------------


ADD = 'bookkeeper_server_ADD_ENTRY_count{{success="true",thread="{}"}} {}'


class BookieAddsTest(unittest.TestCase):
    def test_identical_duplicates_count_once(self):  # the audit's 3 then identical 3 -> 6
        self.assertEqual(logic.bookie_adds("\n".join([ADD.format(0, "3"), ADD.format(0, "3")])), 3)

    def test_conflicting_duplicates_invalidate(self):  # the audit's 3 then 7 -> 10
        total, why = logic.bookie_adds_checked("\n".join([ADD.format(0, "3"), ADD.format(0, "7")]))
        self.assertIsNone(total)
        self.assertIn("conflicting duplicates", why)

    def test_distinct_threads_are_summed(self):
        self.assertEqual(logic.bookie_adds("\n".join([ADD.format(0, "3"), ADD.format(1, "4"), ADD.format(0, "3")])), 7)

    def test_labels_are_normalized(self):
        text = "\n".join(['bookkeeper_server_ADD_ENTRY_count{success="true",thread="0"} 3',
                          'bookkeeper_server_ADD_ENTRY_count{ thread="0", success="true" } 3'])
        self.assertEqual(logic.bookie_adds(text), 3)
        text = text.replace("} 3", "} 5", 1)
        self.assertIsNone(logic.bookie_adds(text))

    def test_failures_and_bad_values(self):
        fail = 'bookkeeper_server_ADD_ENTRY_count{success="false",thread="0"} 9'
        self.assertEqual(logic.bookie_adds("\n".join([fail, ADD.format(0, "2")])), 2)
        self.assertIsNone(logic.bookie_adds(fail))
        self.assertIsNone(logic.bookie_adds(ADD.format(0, "0.4")))
        self.assertIsNone(logic.bookie_adds('bookkeeper_server_ADD_ENTRY_count{success="true",thread="0",thread="1"} 2'))

    def test_process_start_conflict_is_unknown(self):  # the same class: which process is not known
        a, b = "process_start_time_seconds 100", "process_start_time_seconds 200"
        self.assertEqual(logic.process_start("\n".join([a, a])), 100.0)
        self.assertIsNone(logic.process_start("\n".join([a, b])))

    def test_the_lab_reports_why(self):
        from tests.test_obs4 import load_lab
        mod = load_lab()
        lab = mod.Lab()
        text = "\n".join([ADD.format(0, "3"), ADD.format(0, "7"), "process_start_time_seconds 1"])
        with mock.patch.object(mod, "http_text", return_value=text), \
                mock.patch.object(mod, "http_json", side_effect=OSError("no")):
            got = lab.bookie_node("10.0.0.1:3181", {})
        self.assertIsNone(got["adds"]["total"])
        self.assertIn("conflicting duplicates", got["adds"]["error"])


# ---- #14: fault-ended events -------------------------------------------------------------------------


def fault(label="broker-1", instance="i:1", seconds=30, kind="stop"):
    return {"label": label, "instance": instance, "seconds": seconds, "kind": kind}


class FaultEndingTest(unittest.TestCase):
    def setUp(self):
        from tests.test_obs4 import load_lab
        self.mod = load_lab()

    def ends(self, prev, cur, hist):
        return self.mod.fault_endings({"faults": prev, "at": W}, {"faults": cur, "history": hist, "at": W + 90})

    def test_overdue_revert_reports_requested_and_measured_separately(self):  # the audit's reproduction
        h = {**fault(), "ended": "expired", "since": W, "ended_at": W + 75, "overdue_s": 45.0}
        (got,) = self.ends([fault()], [], [h])
        self.assertIn("requested for 30s", got["msg"])
        self.assertIn("by the ops helper's wall clock; how long it ran is not measured", got["msg"])
        self.assertNotIn("75s", got["msg"])  # C57: no elapsed time from two wall stamps
        self.assertIn("45s past its timer's deadline", got["msg"])
        self.assertIn("reverted by the watchdog", got["msg"])
        self.assertNotIn("ended after 30s", got["msg"])

    def test_history_is_joined_by_instance_not_label(self):
        other = {**fault(instance="i:2"), "ended": "restored", "since": W + 1, "ended_at": W + 2}
        (got,) = self.ends([fault()], [], [other])
        self.assertNotIn("restored", got["msg"])
        self.assertIn("no entry for its instance i:1", got["msg"])
        self.assertIn("how long it ran, are not known", got["msg"])
        self.assertIn("no longer listed by the read completed at", got["msg"])

    def test_a_replacement_on_the_same_label_still_ends_the_first(self):
        h = {**fault(), "ended": "replaced", "since": W, "ended_at": W + 5}
        (got,) = self.ends([fault()], [fault(instance="i:2")], [h])
        self.assertEqual(got["instance"], "i:1")
        self.assertIn("ended: replaced", got["msg"])

    def test_no_instance_never_joins(self):
        f = fault(instance=None)
        h = {**f, "ended": "expired", "since": W, "ended_at": W + 30}
        (got,) = self.ends([f], [], [h])
        self.assertIn("its instance is not recorded", got["msg"])
        self.assertEqual(self.ends([f], [fault(instance=None)], []), [])  # the label is still listed

    def test_no_wall_span_says_unknown(self):
        h = {**fault(), "ended": "expired", "since": None, "ended_at": W + 30}
        (got,) = self.ends([fault()], [], [h])
        self.assertIn("how long it ran is not known", got["msg"])
        self.assertIn("requested for 30s", got["msg"])

    def test_read_faults_emits_it(self):
        lab = self.mod.Lab()
        h = {**fault(), "ended": "expired", "since": W, "ended_at": W + 31, "overdue_s": 1.0}
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod, "http_json", return_value={"faults": [], "history": [h], "read_at": W + 40}):
            lab.read_faults({"faults": [fault()], "at": W + 10})
        msg = lab.events[-1]["msg"]
        self.assertIn("requested for 30s", msg)
        self.assertIn("how long it ran is not measured", msg)
        self.assertNotIn("31s", msg)


# ---- C31b: the delivery card's classification coverage ---------------------------------------------------


class DeliveryCoverageTest(TickCase):
    def deliver(self, s, epoch=None, key="k1"):
        self.lab.on_message("consumer-1", self.lab.ledger.epoch,
                            {"e": epoch or self.lab.ledger.epoch, "k": key, "s": s, "t": 0.0}, f"{PREFIX}0", 0)

    def test_untracked_deliveries_make_the_tiles_lower_bounds(self):  # the audit's DOM fixture, obs side
        self.lab.ledger = Ledger(self.lab.ledger.epoch, max_runs=0)
        for _ in range(3):
            self.lab.ledger.attempt("k1")
        for s in (1, 2, 3):
            self.deliver(s)
        d = self.lab.meta()["delivery"]
        self.assertEqual((d["dup_deliveries"], d["reordered"], d["dup_reordered"]), (0, 0, 0))
        self.assertEqual((d["unclassified"], d["classification_complete"]), (2, False))

    def test_complete_classification(self):
        self.lab.ledger.attempt("k1")
        self.deliver(1)
        self.deliver(1)
        d = self.lab.meta()["delivery"]
        self.assertEqual((d["dup_deliveries"], d["unclassified"], d["classification_complete"]), (1, 0, True))

    def test_foreign_and_unreadable_are_unclassified(self):
        self.lab.ledger.attempt("k1")
        self.deliver(1, epoch="an-earlier-epoch")
        self.lab.on_unreadable("consumer-1", self.lab.ledger.epoch, f"{PREFIX}0")
        d = self.lab.meta()["delivery"]
        self.assertEqual((d["unclassified"], d["foreign"], d["unreadable"], d["classification_complete"]),
                         (2, 1, 1, False))
        self.clock.mono += 1
        p = self.tick()  # the same deliveries in the interval's C31 coverage
        self.assertEqual((p["counts"]["recv"], p["counts"]["unclassified"]), (2, 2))

    def test_reconciliation_findings_are_qualified(self):
        led = Ledger("e1")
        for _ in range(2):
            led.attempt("k")
        led.acked("k", 1), led.acked("k", 2)
        for s in (2, 1, 1):
            led.received("e1", "k", s)
        led.received("e0", "k", 1)  # an earlier epoch's message
        rep = led.reconcile(True)
        text = {f["kind"]: f["text"] for f in rep["findings"]}
        self.assertTrue(text["duplicates"].startswith("at least 1 deliveries"))
        self.assertIn("1 deliveries not checked", text["order"])
        self.assertIn("the duplicate and order counts are lower bounds", text["classification"])
        self.assertFalse(rep["totals"]["classification_complete"])
        led.unchecked()
        rep = led.reconcile(True)
        self.assertEqual(rep["verdict"], "inconclusive")
        self.assertIn("unreadable payload", rep["why_not"])


if __name__ == "__main__":
    unittest.main()
