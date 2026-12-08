"""Pure tests for the conversation workload and delivery ledger:  python3 -m unittest discover"""

import os
import sys
import tempfile
import threading
import time
import types
import unittest
from collections import Counter
from unittest import mock

from pulsarlab.convo import Intervals, Ledger, Picker, classify_failure, conv_id, merged, minus


class IntervalsTest(unittest.TestCase):
    def test_in_order_is_one_range(self):
        s = Intervals()
        for i in range(1, 1001):
            self.assertIsNotNone(s.add(i))
        self.assertEqual((s.runs(), len(s)), ([(1, 1000)], 1000))
        self.assertIsNone(s.add(500))

    def test_gap_then_fill_merges(self):
        s = Intervals()
        self.assertEqual((s.add(1), s.add(3)), (1, 1))
        self.assertNotIn(2, s)
        self.assertEqual(s.add(2), -1)
        self.assertEqual(s.runs(), [(1, 3)])

    def test_range_arithmetic(self):
        self.assertEqual(merged([(1, 2)], [(3, 5)], [(9, 9)]), [(1, 5), (9, 9)])
        self.assertEqual(minus([(1, 10)], [(2, 3), (5, 5), (10, 12)]), [(1, 1), (4, 4), (6, 9)])


class PickerTest(unittest.TestCase):
    def test_seeded_and_disjoint_slices(self):
        p0, p0b, p1 = Picker(7, 0), Picker(7, 0), Picker(7, 1)
        xs = [p0.pick(1000, 2) for _ in range(500)]
        self.assertEqual(xs, [p0b.pick(1000, 2) for _ in range(500)])
        self.assertTrue(all(x % 2 == 0 for x in xs))
        self.assertTrue(all(p1.pick(1000, 2) % 2 == 1 for _ in range(500)))

    def test_skewed(self):
        p = Picker(1, 0)
        c = Counter(p.pick(5000, 1) for _ in range(20000))
        top = sum(n for _, n in c.most_common(50))
        self.assertGreater(top / 20000, 0.4)  # 1% of conversations carry a large share
        self.assertGreater(len(c), 1000)  # and the tail is still written

    def test_no_slice(self):
        self.assertIsNone(Picker(1, 3).pick(100, 2))
        self.assertIsNone(Picker(1, 2).pick(2, 3))

    def test_size_bounds(self):
        p = Picker(1, 0)
        sizes = [p.size() for _ in range(2000)]
        self.assertTrue(all(32 <= s <= 16384 for s in sizes))
        self.assertTrue(200 < sorted(sizes)[1000] < 800)


class LedgerTest(unittest.TestCase):
    def send(self, led, cid, result="ok"):
        s = led.attempt(cid)
        if result == "ok":
            led.acked(cid, s)
        elif result is not None:
            led.failed(cid, s, classify_failure(result))
        return s

    def test_clean_run_holds(self):
        led = Ledger("e1")
        for i in range(3):
            for _ in range(5):
                s = self.send(led, conv_id(i))
                self.assertEqual(led.received("e1", conv_id(i), s), frozenset())
                led.processed("e1", conv_id(i), s)
        r = led.reconcile(drained=True)
        self.assertEqual(r["verdict"], "held")
        self.assertEqual(r["findings"], [])
        self.assertEqual(r["totals"]["unreceived"], 0)

    def test_loss_only_after_draining(self):
        led = Ledger("e1")
        self.send(led, "c")
        s2 = self.send(led, "c")
        led.received("e1", "c", s2)
        self.assertEqual(led.reconcile(drained=False)["verdict"], "inconclusive")
        self.assertEqual(led.reconcile(drained=False)["findings"][0]["kind"], "missing")
        r = led.reconcile(drained=True)
        self.assertEqual(r["verdict"], "violated")
        self.assertEqual(r["findings"][0]["kind"], "loss")
        self.assertEqual(r["findings"][0]["examples"], ["c#1"])

    def test_reorder_and_duplicate(self):
        led = Ledger("e1")
        a, b = self.send(led, "c"), self.send(led, "c")
        self.assertEqual(led.received("e1", "c", b), frozenset())
        self.assertEqual(led.received("e1", "c", a), {"reorder"})
        self.assertEqual(led.received("e1", "c", a), {"dup", "dup_reorder"})  # finding 51: both, independently
        r = led.reconcile(drained=True)
        kinds = [f["kind"] for f in r["findings"]]
        self.assertEqual(r["verdict"], "violated")
        self.assertIn("order", kinds)
        self.assertIn("duplicates", kinds)

    def test_rejected_and_ambiguous(self):
        led = Ledger("e1")
        self.send(led, "c", "ProducerQueueIsFull")  # 1: rejected, never stored
        amb = self.send(led, "c", "Timeout")  # 2: ambiguous
        s3 = self.send(led, "c")
        led.received("e1", "c", s3)
        t = led.totals()
        self.assertEqual((t["rejected"], t["ambiguous"], t["unreceived"]), (1, 1, 0))
        self.assertEqual(led.received("e1", "c", amb), {"reorder"})  # delivered after all, late
        r = led.reconcile(drained=True)
        amb_f = next(f for f in r["findings"] if f["kind"] == "ambiguous")
        self.assertIn("1 were delivered, 0 were not observed delivered", amb_f["text"])
        self.assertEqual(led.totals()["unreceived"], 0)

    def test_rejected_but_delivered_is_an_anomaly(self):
        led = Ledger("e1")
        s = self.send(led, "c", "rejected")
        led.received("e1", "c", s)
        self.assertEqual(led.reconcile(drained=True)["findings"][0]["kind"], "anomaly")

    def test_earlier_epoch_is_not_scored(self):
        led = Ledger("e2")
        self.assertEqual(led.received("e1", "c", 1), {"foreign"})
        self.assertEqual(led.totals()["received"], 0)

    def test_pending_is_not_lost(self):
        led = Ledger("e1")
        self.send(led, "c", None)
        self.assertEqual(led.pending(), 1)
        self.assertEqual(led.reconcile(drained=True)["verdict"], "held")


class WindowTest(unittest.TestCase):
    def test_window_counts_only_messages_after_the_mark(self):
        led = Ledger("e1")
        for _ in range(3):
            led.acked("conv-000001", led.attempt("conv-000001"))
        led.received("e1", "conv-000001", 1)  # 2 and 3 were acked before the mark and never arrive
        mark = led.mark()
        s4 = led.attempt("conv-000001")
        led.acked("conv-000001", s4)
        led.failed("conv-000002", led.attempt("conv-000002"), "ambiguous")
        led.attempt("conv-000003")  # never answered
        led.received("e1", "conv-000001", 4)
        led.received("e1", "conv-000001", 4)
        rep = led.reconcile(drained=True, since=mark, keep=1)
        w = rep["window"]
        self.assertEqual((w["from"], w["attempted"], w["acked_not_received"], w["ambiguous_not_delivered"],
                          w["unanswered"], w["dup_messages"]), ("mark", 3, 0, 1, 1, 1))
        self.assertEqual(w["keys"], {"not_received": [], "unanswered": ["conv-000003#1"]})
        self.assertEqual(rep["verdict"], "violated")  # the whole epoch still counts the earlier loss

    def test_mark_of_another_epoch_means_the_whole_epoch(self):
        led = Ledger("e2")
        led.acked("conv-000001", led.attempt("conv-000001"))
        w = led.reconcile(drained=True, since={"epoch": "e1", "next": {"conv-000001": 9}, "n": {}}, keep=5)["window"]
        self.assertEqual((w["from"], w["attempted"], w["keys"]["not_received"]), ("epoch start", 1, ["conv-000001#1"]))
        self.assertNotIn("window", led.reconcile(drained=True))


class FindingsTest(unittest.TestCase):
    """Regression tests for the audit's delivery-accounting findings."""

    def test_receive_before_callback_is_not_negative(self):  # 19
        led = Ledger("e1")
        s = led.attempt("c")
        led.received("e1", "c", s)
        self.assertEqual(led.unreceived(), 0)
        led.acked("c", s)
        self.assertEqual(led.unreceived(), 0)
        s2 = led.attempt("c")
        led.acked("c", s2)
        self.assertEqual(led.unreceived(), 1)
        led.failed("c", amb := led.attempt("c"), "ambiguous")
        led.received("e1", "c", amb)  # a failed send that was delivered is not an acked one
        self.assertEqual(led.unreceived(), 1)

    def test_no_storage_claims(self):  # 2
        led = Ledger("e1")
        led.failed("c", led.attempt("c"), "ambiguous")
        r = led.reconcile(drained=False, since=led.mark() | {"next": {}}, keep=5)
        text = " ".join(f["text"] for f in r["findings"])
        self.assertNotIn("stored and", text)
        self.assertNotIn("were not stored", text)
        self.assertIn("not observed delivered yet", text)
        self.assertEqual((r["window"]["ambiguous_delivered"], r["window"]["ambiguous_not_delivered"]), (0, 1))
        self.assertNotIn("ambiguous_stored", r["window"])

    def test_late_duplicate_is_also_out_of_order(self):  # 51
        led = Ledger("e1")
        a, b = led.attempt("c"), led.attempt("c")
        led.acked("c", a), led.acked("c", b)
        self.assertEqual(led.received("e1", "c", a), frozenset())
        self.assertEqual(led.received("e1", "c", b), frozenset())
        self.assertEqual(led.received("e1", "c", a), {"dup", "dup_reorder"})
        r = led.reconcile(drained=True)
        self.assertEqual((led.n["reordered"], led.n["dup_reordered"]), (0, 1))
        self.assertEqual(r["verdict"], "held")  # first deliveries were in order
        self.assertIn("1 repeated deliveries also arrived after a later message",
                      next(f["text"] for f in r["findings"] if f["kind"] == "order"))

    def test_memory_after_a_loss_stays_bounded(self):  # 52
        led = Ledger("e1")
        for _ in range(5000):
            s = led.attempt("c")
            led.acked("c", s)
            if s != 1:  # 1 is lost: everything after it used to pile up one by one
                led.received("e1", "c", s)
                led.processed("e1", "c", s)
        c = led.convs["c"]
        self.assertEqual((c.received.runs(), c.processed.runs()), ([(2, 5000)], [(2, 5000)]))
        self.assertEqual(led.runs, 2)
        for _ in range(3000):  # an outage: every send fails, coalesced into one range
            led.failed("c", led.attempt("c"), "ambiguous")
        self.assertEqual(c.ambiguous.runs(), [(5001, 8000)])
        r = led.reconcile(drained=True, since={"epoch": None, "next": {}, "n": {}}, keep=3)
        self.assertEqual(r["findings"][0]["examples"], ["c#1"])
        self.assertEqual((r["window"]["acked_not_received"], r["window"]["ambiguous_not_delivered"]), (1, 3000))

    def test_accounting_limit_is_explicit(self):  # 52
        led = Ledger("e1", max_runs=3)
        for _ in range(10):
            led.acked("c", led.attempt("c"))
        for s in (1, 3, 5, 7, 9):  # every other one: a range each
            led.received("e1", "c", s)
        self.assertFalse(led.complete)
        self.assertEqual(led.coverage()["untracked_from_attempt"], 10)
        self.assertEqual(led.received("e1", "c", 2), {"untracked"})
        self.assertIsNone(led.unreceived())
        r = led.reconcile(drained=True, since=led.mark(), keep=3)
        self.assertEqual(r["verdict"], "inconclusive")
        self.assertEqual(r["findings"][0]["kind"], "coverage")
        self.assertNotIn("loss", [f["kind"] for f in r["findings"]])
        self.assertIsNone(r["processing"]["complete"])
        self.assertIsNone(r["window"]["acked_not_received"])

    def test_reconcile_releases_the_lock_between_steps(self):  # 52
        import threading
        from pulsarlab import convo

        class Counting:
            def __init__(self):
                self.lock, self.holds = threading.Lock(), 0

            def __enter__(self):
                self.lock.acquire()
                self.holds += 1

            def __exit__(self, *_):
                self.lock.release()

        led, lk = Ledger("e1"), Counting()
        for i in range(50):
            led.acked(conv_id(i), led.attempt(conv_id(i)))
        step, convo.RECONCILE_STEP = convo.RECONCILE_STEP, 10
        try:
            r = led.reconcile(drained=True, lock=lk)
        finally:
            convo.RECONCILE_STEP = step
        self.assertGreaterEqual(lk.holds, 5 + 2)
        self.assertEqual(r["findings"][0]["text"], "50 acked messages were never delivered")

    def test_window_duplicates_and_order_are_of_window_messages(self):  # audit 2 #15
        led = Ledger("e1")
        a, b = led.attempt("c"), led.attempt("c")
        led.acked("c", a), led.acked("c", b)
        led.received("e1", "c", b)
        led.received("e1", "c", a)  # first delivered late: reordered, before the mark
        mark = led.mark()
        led.received("e1", "c", a)  # deliveries after the mark, of messages attempted before it
        led.received("e1", "c", b)
        led.processed("e1", "c", a), led.processed("e1", "c", a)
        w = led.reconcile(drained=True, since=mark)["window"]
        self.assertEqual(w["attempted"], 0)
        self.assertEqual({k: w[k] for k in ("reordered", "dup_messages", "dup_reordered_messages",
                                            "dup_processed_messages")}, dict.fromkeys(
            ("reordered", "dup_messages", "dup_reordered_messages", "dup_processed_messages"), 0))
        self.assertNotIn("dup_deliveries", w)  # a delivery count is not a count of window messages
        c = led.attempt("c")
        led.acked("c", c)
        for s_ in (c, c, b):
            led.received("e1", "c", s_)
        w = led.reconcile(drained=True, since=mark)["window"]
        self.assertEqual((w["attempted"], w["dup_messages"], w["reordered"]), (1, 1, 0))

    def test_one_huge_conversation_is_classified_in_bounded_chunks(self):  # audit 2 #26
        from pulsarlab import convo

        class Counting:
            def __init__(self):
                self.lock, self.holds = threading.Lock(), 0

            def __enter__(self):
                self.lock.acquire()
                self.holds += 1

            def __exit__(self, *_):
                self.lock.release()

        led, lk = Ledger("e1"), Counting()
        for _ in range(4000):
            led.acked("c", led.attempt("c"))
        for s_ in range(1, 4001, 2):  # every other one: 2000 ranges in one conversation
            led.received("e1", "c", s_)
            led.processed("e1", "c", s_)
        whole = led.reconcile(drained=True, since={"epoch": None, "next": {}, "n": {}}, keep=5)
        step, convo.RECONCILE_STEP = convo.RECONCILE_STEP, 80
        try:
            chunked = led.reconcile(drained=True, lock=lk, since={"epoch": None, "next": {}, "n": {}}, keep=5)
        finally:
            convo.RECONCILE_STEP = step
        self.assertGreater(lk.holds, 20)  # one conversation, many short holds
        self.assertEqual(chunked["findings"], whole["findings"])
        self.assertEqual(chunked["window"], whole["window"])
        self.assertEqual(chunked["window"]["acked_not_received"], 2000)

    def test_chunks_give_the_same_answer_at_every_step(self):  # audit 2 #26
        from pulsarlab import convo
        led = Ledger("e1")
        for i in range(3):
            for _ in range(60):
                s_ = led.attempt(conv_id(i))
                if s_ % 7 == 0:
                    led.failed(conv_id(i), s_, "ambiguous")
                elif s_ % 11:
                    led.acked(conv_id(i), s_)
        for i in range(3):
            for s_ in list(range(1, 61, 3)) + [5, 2, 5]:
                led.received("e1", conv_id(i), s_)
                if s_ % 2:
                    led.processed("e1", conv_id(i), s_)
        mark = {"epoch": "e1", "next": {conv_id(0): 20, conv_id(2): 45}, "n": {}}
        want = led.reconcile(drained=True, since=mark, keep=50)
        for n in (8, 9, 17, 40):
            step, convo.RECONCILE_STEP = convo.RECONCILE_STEP, n
            try:
                got = led.reconcile(drained=True, since=mark, keep=50, lock=threading.Lock())
            finally:
                convo.RECONCILE_STEP = step
            self.assertEqual((got["findings"], got["window"]), (want["findings"], want["window"]), n)

    def test_caveats_are_capped_when_recorded(self):  # audit 2 #26
        from pulsarlab import convo
        led = Ledger("e1")
        for i in range(convo.MAX_CAVEATS + 5):
            led.caveat(f"note {i}")
        self.assertEqual(len(led.caveats), convo.MAX_CAVEATS)
        self.assertEqual(led.caveats_dropped, 5)
        r = led.reconcile(drained=True)
        self.assertEqual((r["caveats"][-1], r["caveats_dropped"]), (f"note {convo.MAX_CAVEATS + 4}", 5))

    def test_nothing_sent_is_not_held(self):
        r = Ledger("e1").reconcile(drained=True)
        self.assertEqual((r["verdict"], r["why_not"]), ("inconclusive", "no message was sent in this epoch"))

    def test_unprocessed_is_reported_even_when_not_drained(self):  # 22
        led = Ledger("e1")
        s = led.attempt("c")
        led.acked("c", s)
        led.received("e1", "c", s)
        r = led.reconcile(drained=False)
        self.assertEqual(r["processing"], {"complete": False, "unprocessed": 1})
        self.assertIn("unprocessed", [f["kind"] for f in r["findings"]])


# ---- the lab's client apps, workload lifecycle and drain, with a fake Pulsar client ------------

class FakeMsgId:
    def __init__(self, n):
        self.n = n

    def partition(self):
        return 0

    def ledger_id(self):
        return 1

    def entry_id(self):
        return self.n


class FakeProducer:
    """Answers each send after `delay` seconds, Ok, from its own thread like the client library."""
    delay = 0.05

    def __init__(self):
        self.sent, self.lock, self.pending = 0, threading.Lock(), []

    def send_async(self, data, cb, partition_key=None):
        with self.lock:
            self.sent += 1
            n = self.sent
        tm = threading.Timer(self.delay, cb, args=(FAKE.Result.Ok, FakeMsgId(n)))
        self.pending.append(tm)
        tm.start()

    def is_connected(self):
        return True

    def flush(self):
        for tm in list(self.pending):
            tm.join()


class FakeConsumer:
    def __init__(self):
        self.inbox, self.acked, self.nacked = [], [], []
        self.fail_ack = False
        self.ack_hook = None  # called inside acknowledge(), before it records

    def negative_acknowledge(self, msg):
        self.nacked.append(msg)

    def receive(self, timeout_millis=0):
        if self.inbox:
            return self.inbox.pop(0)
        time.sleep(timeout_millis / 1000)
        raise FAKE.Timeout()

    def acknowledge(self, msg):
        if self.ack_hook:
            self.ack_hook()
        if self.fail_ack:
            raise RuntimeError("ack refused")
        self.acked.append(msg)

    def is_connected(self):
        return True


class FakeClient:
    closed = []
    fail_close = None  # an exception close() raises

    def __init__(self, *a, **kw):
        pass

    def create_producer(self, *a, **kw):
        return FakeProducer()

    def subscribe(self, *a, **kw):
        return FakeConsumer()

    def close(self):
        if FakeClient.fail_close:
            raise FakeClient.fail_close
        FakeClient.closed.append(time.monotonic())


class FakeMsg:
    def __init__(self, data: bytes, topic="persistent://lab/demo/orders-partition-0", redelivery=0):
        self._d, self._t, self._r = data, topic, redelivery

    def data(self):
        return self._d

    def topic_name(self):
        return self._t

    def redelivery_count(self):
        return self._r


FAKE = types.ModuleType("pulsar")
FAKE.Result = types.SimpleNamespace(Ok="Ok")
FAKE.Timeout = type("Timeout", (Exception,), {})
FAKE.ConsumerType = types.SimpleNamespace(Shared=1, KeyShared=2, Failover=3, Exclusive=4)
FAKE.InitialPosition = types.SimpleNamespace(Earliest=0)
FAKE.Client = FakeClient
FAKE.LoggerLevel = types.SimpleNamespace(Info="Info")
FAKE.FileLogger = lambda level, path: ("FileLogger", level, path)
FAKE.ConsoleLogger = lambda level: ("ConsoleLogger", level)


def load_lab():
    sys.modules.setdefault("pulsar", FAKE)
    os.environ.setdefault("LAB_DATA_DIR", tempfile.mkdtemp(prefix="lab-test-"))
    with mock.patch("importlib.metadata.version", return_value="0"):
        from pulsarlab import lab
    return lab


class FakeSource:
    """The admin source's settings; passes are published by Publisher."""
    stale_after, err = 0.3, ""


class Publisher(threading.Thread):
    """Stands in for the admin source: publishes a new cluster reading every 50 ms, each a new
    object, as observe_once does."""

    def __init__(self, lab, parts, count_error=None, error=""):
        super().__init__(daemon=True)
        self.lab, self.parts, self.count_error, self.error = lab, parts, count_error, error
        self.stop = threading.Event()

    def run(self):
        while not self.stop.wait(0.05):
            pc = {"read_at": None if self.count_error else time.time(), "error": self.count_error}
            with self.lab.lock:
                self.lab.cluster = {"partitions": [dict(p) for p in self.parts], "broker_ids": [BROKER],
                                    "readings": {"partition_count": pc}, "error": self.error}


BROKER = "192.0.2.1:8080"


def part(n, backlog=0, **kw):
    return {"n": n, "fresh": True, "backlog": backlog, "stats_read_at": time.time(), "stats_error": None,
            "stats_from": "broker-1", **kw}


def msg(epoch, cid, s, **extra):
    import json
    return json.dumps({"e": epoch, "k": cid, "s": s, "t": time.time(), **extra}).encode()


@unittest.skipIf("pulsar" in sys.modules and sys.modules["pulsar"] is not FAKE, "a real pulsar client is loaded")
class LabTest(unittest.TestCase):
    def setUp(self):
        self.mod = load_lab()
        self.lab = self.mod.Lab()
        self.lab.sources["admin"] = self.mod.Source("admin", 1, FakeSource.stale_after, None, "admin",
                                                    lock=self.lab.lock, value=self.lab.cluster)
        self.patches = [mock.patch.object(self.mod, k, v) for k, v in
                        (("STILL_S", 0.2), ("JOIN_S", 5), ("HANDOVER_S", 5), ("BARRIER_S", 1),
                         ("name_of", lambda b: "broker-1"))]
        for x in self.patches:
            x.start()
        self.precise = "true"  # what the broker's runtime configuration says
        self.config_reads = []

        def broker_get(broker_id, path, text=False, timeout=2.0):
            self.config_reads.append((broker_id, path))
            if isinstance(self.precise, Exception):
                raise self.precise
            return {"exposePreciseBacklogInPrometheus": self.precise}
        self.lab.broker_get = broker_get
        self.pub = None

    def publish(self, parts, **kw):
        self.pub = Publisher(self.lab, parts, **kw)
        self.pub.start()
        self.addCleanup(self.pub.stop.set)

    def tearDown(self):
        self.lab.apps = [a for a in self.lab.apps if a.ident]  # the stand-ins were never started
        self.lab.stop_all()
        for x in self.patches:
            x.stop()

    def acked_not_received(self, partition=0):
        led = self.lab.ledger
        self.lab.on_ack("producer-1", time.time(), "Ok", led, "conv-000001", led.attempt("conv-000001"), partition, 1)

    def consumer(self, connected=True):
        class Observed(self.mod.ConsumerApp):  # the tick observes its connection every second:
            conn_mono = property(lambda s: time.monotonic(), lambda s, v: None)  # always just now (#4)
            conn_obs = property(lambda s: (s.connected, s.conn_at, time.monotonic(), s.conn_err))
        c = Observed(self.lab, 1)
        c.is_alive = lambda: True
        c.connected = connected
        self.lab.apps.append(c)
        return c

    def inconclusive(self, *why):
        r = self.lab.drain_and_reconcile()
        self.assertEqual((r["drained"], r["verdict"]), (False, "inconclusive"))
        self.assertNotIn("loss", [f["kind"] for f in r["findings"]])
        for w in why:
            self.assertIn(w, r["why_not"])
        return r

    def test_unread_backlog_never_proves_loss(self):  # 1
        self.acked_not_received()
        self.consumer()
        self.publish([part(0, backlog=99, fresh=False)])
        self.inconclusive("backlog of partitions [0] was not read")

    def test_no_new_admin_pass_never_proves_loss(self):  # 1
        self.acked_not_received()
        self.consumer()
        self.lab.cluster = {"partitions": [part(0)], "readings": {"partition_count": {"read_at": time.time(),
                                                                                        "error": None}}}
        self.inconclusive("no admin pass that began after the drain")

    def test_an_empty_precise_backlog_read_after_the_pause_establishes_loss(self):  # 1, 2
        self.acked_not_received()
        self.consumer()
        self.publish([part(0), part(1)])
        r = self.lab.drain_and_reconcile()
        self.assertEqual((r["drained"], r["verdict"]), (True, "violated"))
        self.assertEqual(r["findings"][0]["kind"], "loss")
        self.assertEqual(self.config_reads, [(BROKER, "admin/v2/brokers/configuration/runtime")])

    def test_failed_partition_count_never_proves_loss(self):  # audit 2 #1: the reproduction
        self.acked_not_received()
        self.consumer()
        self.publish([part(0)], count_error="URLError: timed out")  # retained list, zero backlog
        self.inconclusive("partition count was not read in that pass", "timed out")

    def test_acked_partition_outside_the_inventory_never_proves_loss(self):  # audit 2 #1
        self.acked_not_received(partition=4)  # a newly added partition the pass did not list
        self.consumer()
        self.publish([part(n) for n in range(4)])
        self.inconclusive("partitions [4] acknowledged sends but are not in the 4 partitions read")

    def test_estimated_backlog_never_proves_loss(self):  # audit 2 #2
        self.acked_not_received()
        self.consumer()
        self.precise = "false"
        self.publish([part(0)])
        self.inconclusive("exposePreciseBacklogInPrometheus=false", "estimate")

    def test_unreadable_backlog_precision_never_proves_loss(self):  # audit 2 #2
        self.acked_not_received()
        self.consumer()
        self.precise = RuntimeError("connection refused")
        self.publish([part(0)])
        self.inconclusive("backlog setting could not be read", "connection refused")

    def test_unknown_consumer_connection_is_not_a_drain(self):  # 1, 18
        self.acked_not_received()
        self.consumer(connected=None)
        self.publish([part(0)])
        self.inconclusive("is connected is unknown")

    def test_connection_read_failure_is_unknown_not_disconnected(self):  # 18
        p = self.mod.ProducerApp(self.lab, 1)
        self.assertIsNone(p.connected)
        p.check_connection()
        self.assertEqual((p.connected, p.conn_at), (None, None))
        self.assertIn("no producer yet", p.conn_err)
        p.producer = FakeProducer()
        p.check_connection()
        self.assertIs(p.connected, True)
        read_at = p.conn_at

        def broken():
            raise RuntimeError("handle gone")
        p.producer.is_connected = broken
        p.check_connection()
        self.assertEqual((p.connected, p.conn_at, p.reconnects), (None, read_at, 0))
        self.assertIn("handle gone", p.conn_err)
        self.assertFalse(any("lost its connection" in e["msg"] for e in self.lab.events))

    def test_producers_acknowledge_the_pause(self):  # 22
        real = self.mod.ProducerApp.send

        def slow(app):  # sends take time, so a burst would still be under way at the pause
            time.sleep(0.005)
            real(app)
        self.addCleanup(setattr, self.mod.ProducerApp, "send", real)
        self.mod.ProducerApp.send = slow
        self.lab.apply({"producers": 2, "consumers": 0, "rate": 2000})
        deadline = time.monotonic() + 5
        while self.lab.ledger.n["attempted"] < 50 and time.monotonic() < deadline:
            time.sleep(0.02)
        b = self.lab.hold_producers("test")
        self.assertEqual((sorted(b["acknowledged"]), b["unacknowledged"]), (["producer-1", "producer-2"], []))
        n = self.lab.ledger.n["attempted"]
        time.sleep(0.3)
        self.assertEqual(self.lab.ledger.n["attempted"], n)  # nothing sent after the acknowledgement
        self.lab.release_producers("test")
        time.sleep(0.3)
        self.assertGreater(self.lab.ledger.n["attempted"], n)

    def test_restart_joins_the_old_generation_first(self):  # 20
        self.lab.apply({"producers": 1, "consumers": 1, "rate": 500})
        time.sleep(0.2)
        old_apps, old_epoch = list(self.lab.apps), self.lab.ledger.epoch
        self.lab.apply({"seed": 2})
        self.assertTrue(all(not a.is_alive() for a in old_apps))
        self.assertNotEqual(self.lab.ledger.epoch, old_epoch)
        self.assertTrue(all(a.epoch == self.lab.ledger.epoch for a in self.lab.apps))
        before = dict(self.lab.life)
        fenced = self.lab.fenced
        old_c = old_apps[1] if isinstance(old_apps[1], self.mod.ConsumerApp) else old_apps[0]
        payload = self.mod.payload(msg(old_epoch, "conv-000001", 1))
        self.lab.on_message(old_c.name, old_epoch, payload, "persistent://lab/demo/orders-partition-0", 0)
        self.lab.on_receive_error(old_c.name, old_epoch, "late")
        self.assertEqual(self.lab.fenced, fenced + 2)
        self.assertEqual(self.lab.life["recv"], before["recv"])
        self.assertNotIn(old_c.name, {k: v for k, v in self.lab.c.items() if v["recv"] or v["errors"]})

    def test_producer_count_change_waits_for_in_flight_sends(self):  # 20
        FakeProducer.delay = 0.3
        try:
            self.lab.apply({"producers": 1, "consumers": 0, "rate": 1000})
            time.sleep(0.2)
            seen = []
            real = self.lab.resize

            def resize(cls, n, origin=None):
                if cls is self.mod.ProducerApp:
                    seen.append((self.lab.workload["producers"], self.lab.ledger.pending(),
                                 sum(a.inflight for a in self.lab.apps if isinstance(a, self.mod.ProducerApp))))
                return real(cls, n, origin)
            self.lab.resize = resize
            self.lab.apply({"producers": 2})
        finally:
            FakeProducer.delay = 0.05
        self.assertEqual(seen, [(2, 0, 0)])  # the slicing changed only with nothing in flight
        self.assertEqual(self.lab.holds, set())

    def test_a_new_epoch_clears_the_report(self):  # 23
        self.lab.recon = {"state": "done", "epoch": self.lab.ledger.epoch, "report": {"epoch": self.lab.ledger.epoch}}
        old = self.lab.ledger.epoch
        self.lab.reset_stats()
        self.assertEqual(self.lab.recon["state"], "idle")
        self.assertIsNone(self.lab.recon["report"])
        self.assertEqual((self.lab.recon["epoch"], self.lab.recon["previous"]["epoch"]), (self.lab.ledger.epoch, old))

    def test_counters_survive_a_new_epoch_and_a_reset_is_a_gap(self):  # 21
        led = self.lab.ledger
        self.lab.on_ack("producer-1", time.time(), "Ok", led, "c", led.attempt("c"), 0, 1)
        base = dict(self.lab.life)
        self.lab.reset_stats()
        led = self.lab.ledger
        for _ in range(3):
            self.lab.on_ack("producer-1", time.time(), "Ok", led, "c", led.attempt("c"), 0, 1)
        rates, base = self.lab.rates(base, 1.0)
        self.assertEqual(rates["acked"], 3)  # real acks in the second the epoch restarted, not 0
        self.lab.life["acked"] -= 2
        rates, _ = self.lab.rates(base, 1.0)
        self.assertIsNone(rates["acked"])
        self.assertIn("backwards", rates["gap"])

    def test_late_duplicate_gets_both_flags(self):  # 51
        led = self.lab.ledger
        for _ in range(2):
            led.acked("c", led.attempt("c"))
        for s in (1, 2, 1):
            self.lab.on_message("consumer-1", led.epoch, self.mod.payload(msg(led.epoch, "c", s)), "t-partition-0", 0)
        rec = self.lab.records.query(key="c#1")["records"][0]
        self.assertTrue(rec["flags"]["duplicate"] and rec["flags"]["out_of_order"])

    def test_consumer_error_is_visible_and_closes(self):  # 53
        c = self.mod.ConsumerApp(self.lab, 1)
        self.lab.apps.append(c)
        c.start()
        deadline = time.monotonic() + 3
        while c.consumer is None and time.monotonic() < deadline:
            time.sleep(0.01)
        c.consumer.fail_ack = True
        led = self.lab.ledger
        led.acked("c", led.attempt("c"))
        c.consumer.inbox.append(FakeMsg(msg(led.epoch, "c", 1)))
        time.sleep(0.4)
        self.assertTrue(c.is_alive())  # a refused acknowledge is an error, not the end of the app
        self.assertEqual((led.n["received"], led.n["processed"]), (1, 0))
        self.assertIn("acknowledge failed", self.lab.c["consumer-1"]["last_error"])
        closed = len(FakeClient.closed)
        c.consumer.inbox.append(FakeMsg(b"{}"))
        with mock.patch.object(c, "handle", side_effect=RuntimeError("boom")):
            c.join(2)
        self.assertFalse(c.is_alive())
        self.assertEqual(len(FakeClient.closed), closed + 1)
        c.check_connection()
        self.assertIs(c.connected, False)
        view = next(v for v in self.lab.clients_view() if v["name"] == "consumer-1")
        self.assertEqual((view["alive"], view["crashed"]), (False, "RuntimeError: boom"))

    def start_consumer(self, idx=1):
        c = self.mod.ConsumerApp(self.lab, idx)
        self.lab.apps.append(c)
        c.start()
        deadline = time.monotonic() + 3
        while c.consumer is None and time.monotonic() < deadline:
            time.sleep(0.01)
        return c

    def wait(self, cond, timeout=3.0):
        deadline = time.monotonic() + timeout
        while not cond() and time.monotonic() < deadline:
            time.sleep(0.01)
        return cond()

    def test_a_consumer_left_behind_never_acknowledges_a_new_epoch(self):  # audit 2 #3: the reproduction
        old = self.start_consumer()
        release = threading.Event()
        old.consumer.ack_hook = release.wait  # stuck inside acknowledge: it cannot stop within JOIN_S
        led = self.lab.ledger
        led.acked("c", led.attempt("c"))
        old.consumer.inbox.append(FakeMsg(msg(led.epoch, "c", 1)))
        self.assertTrue(self.wait(lambda: old.gate.locked()))
        with mock.patch.object(self.mod, "JOIN_S", 0.2):
            with self.assertRaisesRegex(RuntimeError, "could not be fenced"):
                self.lab.apply({"seed": 7, "producers": 0, "consumers": 0})
        self.assertEqual(self.lab.ledger.epoch, led.epoch)  # no new epoch with an unfenced receiver
        release.set()  # its one acknowledgement (of the old epoch) completes; it then stops
        self.assertTrue(self.wait(lambda: not old.gate.locked()))
        self.lab.apply({"seed": 7, "producers": 0, "consumers": 0})
        new = self.lab.ledger
        self.assertNotEqual(new.epoch, led.epoch)
        # Even a receiver still attached and running refuses a new-epoch message: no ack, no count.
        stray = self.mod.ConsumerApp(self.lab, 9)
        stray.epoch, stray.consumer = led.epoch, FakeConsumer()
        new.acked("c", new.attempt("c"))
        m = FakeMsg(msg(new.epoch, "c", 1))
        stray.handle(m)
        self.assertEqual((stray.consumer.acked, stray.consumer.nacked), ([], [m]))
        self.assertEqual((new.n["received"], new.unreceived()), (0, 1))
        self.assertEqual(self.lab.fenced_deliveries, 1)

    def test_a_stopped_consumer_refuses_what_receive_returns(self):  # audit 2 #3
        c = self.mod.ConsumerApp(self.lab, 1)
        c.consumer = FakeConsumer()
        led = self.lab.ledger
        led.acked("c", led.attempt("c"))
        c.stop()
        c.handle(FakeMsg(msg(led.epoch, "c", 1)))
        self.assertEqual((c.consumer.acked, len(c.consumer.nacked), led.n["received"]), ([], 1, 0))

    def test_workload_change_and_reconciliation_exclude_each_other(self):  # audit 2 #3, round 1 #22
        self.lab.claim_lifecycle("test")
        try:
            with self.assertRaisesRegex(self.mod.Busy, "reconciliation is in progress"):
                self.lab.action({"action": "reconcile"})
            with self.assertRaisesRegex(self.mod.Busy, "in progress"):
                self.lab.drain_and_reconcile()
            with mock.patch.object(self.mod, "JOIN_S", 0.05), mock.patch.object(self.mod, "HANDOVER_S", 0.05), \
                    mock.patch.object(self.mod, "BARRIER_S", 0.05):
                with self.assertRaisesRegex(self.mod.Busy, "in progress"):
                    self.lab.apply({"rate": 10})
        finally:
            self.lab.lifecycle.release()
        self.assertFalse(self.lab.draining)
        self.publish([part(0)])
        r = self.lab.drain_and_reconcile()  # free again: runs, and releases the lock when done
        self.assertIsNotNone(r)
        self.assertFalse(self.lab.lifecycle.locked())

    def test_handover_needs_every_pause_acknowledgement(self):  # audit 2 #3
        self.lab.apply({"producers": 1, "consumers": 0, "rate": 10})
        p = next(a for a in self.lab.apps if isinstance(a, self.mod.ProducerApp))
        with p.gate:  # mid-send: it cannot acknowledge the pause
            with self.assertRaisesRegex(self.mod.Busy, "producer-1 did not acknowledge the pause"):
                self.lab.apply({"producers": 2})
        self.assertEqual((self.lab.workload["producers"], len(self.lab.apps), self.lab.holds), (1, 1, set()))
        self.assertFalse(self.lab.lifecycle.locked())

    def test_add_partition_reads_the_authoritative_count(self):  # audit 2 #1
        self.lab.cluster = {"partitions": [part(0)]}  # a stale, short list
        calls = []

        def call(method, path, body=None, ok=(200, 204), accepted=None, reply=None):  # accepted: C29
            calls.append((method, path, body))
            if reply is not None:
                reply["status"] = 204
            return {"partitions": 6} if method == "GET" else None
        self.lab.admin.call = call
        msg_ = self.lab.action({"action": "add_partition"})
        self.assertEqual(calls, [("GET", "persistent/lab/demo/orders/partitions", None),
                                 ("POST", "persistent/lab/demo/orders/partitions", 7)])
        self.assertIn("partition count change 6 -> 7 accepted by the admin API (HTTP 204", msg_)
        self.lab.admin.call = lambda method, path, body=None, ok=(200, 204), accepted=None, reply=None: None  # JSON null: not a count
        with self.assertRaisesRegex(RuntimeError, "did not give a partition count"):
            self.lab.action({"action": "add_partition"})
        self.assertFalse(self.lab.lifecycle.locked())

    def test_epoch_ids_are_random_per_boot(self):  # audit 2 #10
        from pulsarlab.logic import Incarnations
        a, b = Incarnations(), Incarnations()  # two starts in the same second
        self.assertNotEqual(a.new("epoch"), b.new("epoch"))

    def test_an_old_process_sample_id_never_updates_a_sample(self):  # audit 2 #10: the reproduction
        led = self.lab.ledger
        s1 = self.lab.sampler.pick(time.time() + 100, led.epoch, "c", 1)
        c = self.mod.ConsumerApp(self.lab, 1)
        c.consumer = FakeConsumer()
        led.acked("c", led.attempt("c"))
        c.handle(FakeMsg(msg("old-epoch", "c", 1, sm=s1)))  # same id, an earlier process's message
        c.handle(FakeMsg(msg(led.epoch, "c", 2, sm=s1)))  # same id and epoch, another message
        self.assertNotIn("t_recv", self.lab.sampler.live[s1])
        c.handle(FakeMsg(msg(led.epoch, "c", 1, sm=s1)))
        self.assertEqual(self.lab.sampler.live[s1]["consumer"], "consumer-1")

    def test_trace_keeps_each_delivery_with_its_own_ack(self):  # audit 2 #25
        led = self.lab.ledger
        self.lab.trace = {"id": "t1", "epoch": led.epoch, "key": "c", "seq": 1}
        c1, c2 = self.mod.ConsumerApp(self.lab, 1), self.mod.ConsumerApp(self.lab, 2)
        c1.consumer, c2.consumer = FakeConsumer(), FakeConsumer()
        led.acked("c", led.attempt("c"))
        c1.consumer.fail_ack = True
        c1.handle(FakeMsg(msg(led.epoch, "c", 1, tr="t1")))
        c2.handle(FakeMsg(msg(led.epoch, "c", 1, tr="t1"), redelivery=1))
        tr = self.lab.trace
        self.assertEqual(tr["consumer"], "consumer-1")
        self.assertIsNone(tr["t_cack"])  # the first delivery was never acknowledged
        self.assertIn("ack refused", tr["cack_error"])
        (later,) = tr["redeliveries"]
        self.assertEqual((later["n"], later["consumer"], later["cack_error"]), (1, "consumer-2", None))
        self.assertGreaterEqual(later["t_cack"], later["t_recv"])
        c2.handle(FakeMsg(msg(led.epoch, "c", 2, tr="t1")))  # another message carrying the id: ignored
        self.assertEqual(tr["redelivered"], 1)

    def test_order_counters_are_split_everywhere(self):  # audit 2 #13
        led = self.lab.ledger
        for _ in range(2):
            led.acked("c", led.attempt("c"))
        for s_ in (1, 2, 1):  # in order first deliveries, then a late repeat
            self.lab.on_message("consumer-1", led.epoch, self.mod.payload(msg(led.epoch, "c", s_)), "t-partition-0", 0)
        c = self.lab.c["consumer-1"]
        self.assertEqual((c["ooo"], c["reordered"], c["dup_reordered"]), (1, 0, 1))
        self.assertEqual((self.lab.life["reordered"], self.lab.life["dup_reordered"], self.lab.life["ooo"]), (0, 1, 1))
        self.assertIn("reordered", self.mod.SERIES_KEYS)
        self.assertIn("dup_reordered", self.mod.SERIES_KEYS)
        note = self.lab.records.query(key="c#1")["records"][0]["notes"]
        self.assertEqual([n.get("delivery") for n in note if n["flag"] == "out_of_order"], ["repeat"])

    def test_a_failed_close_is_not_a_closed_client(self):  # audit 2 #23
        c = self.start_consumer()
        FakeClient.fail_close = RuntimeError("io thread stuck")
        self.addCleanup(setattr, FakeClient, "fail_close", None)
        self.lab.apps.remove(c)
        self.assertEqual(self.lab.join_apps([c]), [])
        self.assertFalse(c.is_alive())
        self.assertEqual((c.close["ok"], len(c.unclosed)), (False, 1))
        self.assertIn("io thread stuck", c.close["error"])
        c.check_connection()
        self.assertIsNone(c.connected)  # not "disconnected": the handle may still be connected
        self.assertIn("closing its client failed", c.conn_err)
        left = self.lab.meta()["delivery"]["left_behind"]
        self.assertEqual([(x["name"], x["alive"], x["unclosed"], x["close"]["ok"]) for x in left],
                         [("consumer-1", False, 1, False)])
        FakeClient.fail_close = None
        c.retry_close()
        self.assertEqual((c.close["ok"], c.unclosed), (True, []))
        c.check_connection()
        self.assertIs(c.connected, False)

    def test_payload_shape_is_checked(self):  # 53
        self.assertIsNone(self.mod.payload(b"[1]"))
        self.assertIsNone(self.mod.payload(b'{"e": "x", "k": "c", "s": "1", "t": 1}'))
        self.assertIsNone(self.mod.payload(b"not json"))
        self.assertEqual(self.mod.payload(b'{"e": "x", "k": "c", "s": 1, "t": 1}')["s"], 1)


if __name__ == "__main__":
    unittest.main()



class StuckTextTest(unittest.TestCase):
    def test_unfenced_apps_are_never_called_fenced(self):
        from pulsarlab.lab import Lab
        t = Lab._stuck(["consumer-1", "consumer-2"], ["consumer-2"])
        self.assertIn("fenced (they neither count nor acknowledge deliveries): consumer-1", t)
        self.assertIn("NOT fenced", t)
        self.assertNotIn("fenced (they neither count nor acknowledge deliveries): consumer-1, consumer-2", t)
        self.assertEqual(Lab._stuck([]), "")
