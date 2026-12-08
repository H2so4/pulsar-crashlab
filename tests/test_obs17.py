"""Round 17, obs side (audit round 16): a failed ledger listing reaches the catalog detail and
coverage with its date (#5, producer); a send is stamped after the lab's lock and bookkeeping,
immediately before send_async (#8); a live run's GET answer has its snap_age_s filled at
serialization (#11, C53b producer); the broker ring's silence, an orphan's wait and the drain's
"draining for" have lab-monotonic ages (#13, C57 producer)."""

import json
import unittest
from types import SimpleNamespace
from unittest import mock

from pulsarlab.samples import Sampler

from tests.test_obs4 import LabCase, ledger_md
from tests.test_obs8 import NO_BOOKIES
from tests.test_obs13 import StepClock
from tests.test_obs16 import SequentialPool, SlowLock

BID = "192.0.2.21:8080"


# ---- #5: a failed listing reaches the detail view and the catalog coverage, dated ----------------------


class LedgerListingFailureTest(LabCase):
    """The ledger metadata source's real read_once: one good pass, then the listing fails. The
    frame's internals (state_msg) must say so wherever the kept catalog is shown."""

    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        self.lab.cluster = {"partitions": [{"n": 0}], "bookie_ids": []}
        self.mds = {3: ledger_md(3, "CLOSED"), 4: ledger_md(4, "OPEN")}
        self.listing_fails = False

        def meta(lid):
            c.mono += 1.0
            return self.mds[lid], None

        def listing(*a, **k):
            c.mono += 0.5
            if self.listing_fails:
                raise TimeoutError("timed out")
            return {str(i): None for i in self.mds}
        self.lab.ledger_pool = SequentialPool(c, 0.0)
        for p in (mock.patch.object(self.mod, "time", c),
                  mock.patch.object(self.lab, "ledger_metadata", side_effect=meta),
                  mock.patch.object(self.mod, "http_json", side_effect=listing),
                  mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES))):
            p.start()
            self.addCleanup(p.stop)
        self.src = self.lab.sources["ledger metadata"]

    def internals(self):
        msg, _ = self.lab.state_msg(0)
        return msg["cluster"]["internals"]

    def test_a_failed_listing_is_said_with_its_date(self):  # the audit's "source: last error … timeout"
        c = self.clock
        g = self.src.read_once()
        self.assertEqual(g.err, "")
        listed = g.value["coverage"]["listed_mono"]
        i = self.internals()
        self.assertIsNone(i["ledger_coverage"]["listing_error"])
        self.assertIsNone(i["ledger_coverage"]["listing_failed_age_s"])
        self.assertIsNone(i["ledger_coverage"]["source_error"])
        self.assertIsNone(i["ledgers"][0]["listing_error"])
        self.assertIsNone(i["ledgers"][0]["source_error"])

        c.mono += 40
        self.listing_fails = True
        g = self.src.read_once()
        failed_mono = c.mono  # the failed listing completed here
        self.assertIn("no bookie listed the ledgers", g.err)
        c.mono += 10
        c.step = -45  # a wall step: no age below may follow it
        i = self.internals()
        cov, d = i["ledger_coverage"], i["ledgers"][0]
        self.assertIn("TimeoutError: timed out", cov["listing_error"])
        self.assertEqual(cov["listing_failed_age_s"], round(c.mono - failed_mono, 3))
        self.assertEqual(cov["listed_age_s"], round(c.mono - listed, 3))  # the catalog is that old
        self.assertIn("no bookie listed the ledgers", cov["source_error"])
        self.assertIn("TimeoutError", d["listing_error"])
        self.assertIn("no bookie listed the ledgers", d["source_error"])
        self.assertEqual(d["read_age_s"], round(c.mono - listed, 3))
        self.assertEqual(d["current_ledger"], 4)  # kept as dated history, qualified by the errors above
        self.assertIsNone(g.value["summary"][0].get("listing_error"))

        self.listing_fails = False  # a good listing clears both
        self.src.read_once()
        i = self.internals()
        self.assertIsNone(i["ledger_coverage"]["listing_error"])
        self.assertIsNone(i["ledger_coverage"]["source_error"])
        self.assertIsNone(i["ledgers"][0]["listing_error"])

    def test_the_admin_partition_says_the_kept_reading_is_not_current(self):
        self.src.read_once()
        self.listing_fails = True
        self.src.read_once()
        led_gen = self.src.gen
        self.assertTrue(led_gen.err)
        self.assertEqual(led_gen.value["coverage"]["listing_error"][:27], "no bookie listed the ledger")

    def test_a_first_listing_failure_has_nothing_to_keep(self):
        self.listing_fails = True
        g = self.src.read_once()
        self.assertIsNone(g.value)
        i = self.internals()
        self.assertIsNone(i["ledger_coverage"])
        self.assertIsNone(i["ledgers"])

    def test_the_kept_value_is_never_changed(self):
        g = self.src.read_once()
        before = json.dumps(g.value, sort_keys=True, default=str)
        self.listing_fails = True
        self.src.read_once()
        self.assertEqual(json.dumps(g.value, sort_keys=True, default=str), before)


# ---- #8: the send is stamped after the lock and bookkeeping, right before send_async ------------------


class SendStampTest(LabCase):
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

    def send(self, slow_send=True, slow_ack=True, ack_after=1.0):
        c, sent, lock = self.clock, {}, self.lock

        class Producer:
            def send_async(self, data, cb, partition_key=None):
                sent["call_mono"], sent["call_wall"] = c.mono, c.time()
                sent["cb"], sent["data"] = cb, json.loads(data)
                # contention before the send only: since round 18 the sample and trace are committed
                # under the lock after the call, which this sequential fixture would otherwise count
                # as time before the answer (PendingSendTest covers contention after the call)
                lock.slow = False
        p = self.mod.ProducerApp(self.lab, 1)
        p.producer = Producer()
        self.lab.trace, self.lab.trace_armed = {"id": "tr1", "armed": c.time()}, "tr1"
        sent["before"] = c.mono
        self.lock.slow = slow_send  # contention before the send: every lock acquisition waits 10 s
        p.send()
        self.lock.slow = False
        c.mono += ack_after
        self.lock.slow = slow_ack
        msg_id = SimpleNamespace(partition=lambda: 0, ledger_id=lambda: 7, entry_id=lambda: 1)
        with mock.patch.object(self.mod.threading, "Thread"):
            sent["cb"](self.mod.pulsar.Result.Ok, msg_id)
        self.lock.slow = False
        return sent

    def test_contention_before_the_send_is_not_latency(self):  # the audit's fixture: 11 000 ms, not 1 000
        sent = self.send()
        data = sent["data"]
        self.assertGreater(sent["call_mono"], sent["before"] + 9)  # the lock wait did happen
        self.assertEqual(data["m"], sent["call_mono"])  # stamped at the send_async boundary
        self.assertEqual(data["t"], sent["call_wall"])
        s = self.lab.sampler.live[data["sm"]]
        self.assertEqual(self.lab.pub_lat, [1000.0])
        self.assertEqual(s["ack_ms"], 1000.0)
        self.assertEqual(s["t_send"], data["t"])
        self.assertEqual(self.lab.trace["ack_ms"], 1000.0)
        self.assertEqual(self.lab.trace["t_send"], data["t"])
        self.assertEqual((self.lab.trace["epoch"], self.lab.trace["key"], self.lab.trace["seq"]),
                         (data["e"], data["k"], data["s"]))

    def test_the_delivery_is_timed_from_the_same_stamp(self):
        sent = self.send(slow_ack=False)
        data = sent["data"]
        app = self.mod.ConsumerApp(self.lab, 1)
        app.consumer = SimpleNamespace(acknowledge=lambda m: None)
        msg = SimpleNamespace(data=lambda: json.dumps(data).encode(), redelivery_count=lambda: 0,
                              topic_name=lambda: "persistent://lab/demo/orders-partition-0")
        self.clock.mono += 0.5
        app._handle(msg, self.clock.time(), self.clock.mono)
        s = self.lab.sampler.live.get(data["sm"]) or next(
            x for x in self.lab.sampler.finished if x["id"] == data["sm"])
        self.assertAlmostEqual(s["recv_ms"], 1500.0)
        self.assertAlmostEqual(self.lab.trace["recv_ms"], 1500.0)
        self.assertAlmostEqual(self.lab.e2e_lat[-1], 1500.0)

    def test_the_payload_is_still_a_lab_message(self):
        data = self.send(slow_send=False, slow_ack=False)["data"]
        raw = json.dumps(data).encode()
        self.assertIsNotNone(self.mod.payload(raw))
        self.assertEqual({"t", "m", "e", "k", "s", "x"} - set(data), set())

    def test_a_refused_send_has_no_latency(self):
        c = self.clock

        class Producer:
            def send_async(self, data, cb, partition_key=None):
                raise RuntimeError("closed")
        p = self.mod.ProducerApp(self.lab, 1)
        p.producer = Producer()
        self.lock.slow = True
        p.send()
        self.lock.slow = False
        self.assertEqual(self.lab.pub_lat, [])
        self.assertEqual(self.lab.counters("producer-1")["errors"], 1)
        self.assertGreater(c.mono, 100)

    def test_the_stamp_is_committed_only_after_the_call(self):  # round 18 replaced the unlocked stamp writers
        sm = Sampler(1000.0, clock=lambda: 5.0, prefix="x")
        sid = sm.reserve("e", "k", 1, mono=5.0)
        self.assertNotIn(sid, sm.live)
        self.assertTrue(sm.commit(sid, 2.0, 6.0))
        self.assertEqual((sm.live[sid]["t_send"], sm.mono[sid]["send"]), (2.0, 6.0))
        self.assertFalse(sm.commit(sid, 3.0, 7.0))  # once only
        self.assertFalse(sm.commit("missing", 1.0, 1.0))  # a finished or unknown sample: nothing


class LiveRunAnswerAgeTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        p = mock.patch.object(self.mod, "time", c)
        p.start()
        self.addCleanup(p.stop)
        self.mod.LAB = self.lab

    def get(self, rec, serialize_s=0.0):
        real, sent = self.mod.to_json, []

        def slow_json(obj):
            self.clock.mono += serialize_s
            return real(obj)
        h = mock.Mock(path="/api/runs/r1")
        h._raw_json = lambda code, body: sent.append((code, body))
        h._json = lambda code, obj: self.mod.Handler._json(h, code, obj)
        with mock.patch.object(self.lab.runs, "get", return_value=rec), \
                mock.patch.object(self.mod, "to_json", side_effect=slow_json):
            self.mod.Handler.do_GET(h)
        code, body = sent[-1]
        return code, body, json.loads(body)

    def test_reassessment_and_serialization_are_counted(self):  # the audit's fixture: 5 s of reassessment
        cap = self.clock.mono
        self.clock.mono += 5  # Runner.get captured at cap, then reassessed for 5 s
        rec = {"id": "r1", "phase": "during", "phase_elapsed_s": 0.0, "deadline_in_s": 30.0, "snap_age_s": 0.0,
               "snap_mono": cap}
        code, body, got = self.get(rec, serialize_s=2.0)
        self.assertEqual(code, 200)
        self.assertEqual(got["snap_age_s"], 7.0)
        self.assertEqual((got["phase_elapsed_s"], got["deadline_in_s"]), (0.0, 30.0))
        self.assertNotIn("snap_mono", got)
        self.assertNotIn(b"send-age", body)

    def test_a_saved_record_is_served_as_it_is(self):
        rec = {"id": "r1", "phase": "done", "verdict": "pass"}
        _, _, got = self.get(rec, serialize_s=2.0)
        self.assertEqual(got, rec)

    def test_an_unusable_capture_gives_no_age(self):
        for bad in (None, float("nan"), "x", True):
            rec = {"id": "r1", "phase_elapsed_s": 1.0, "snap_age_s": 0.0, "snap_mono": bad}
            v = self.mod.served_run(rec)
            self.assertIsNone(v["snap_age_s"], bad)
            self.assertNotIn("snap_mono", v)

    def test_resolve_send_ages_covers_both_places(self):
        m = self.clock.mono
        msg = {"client_log": {"age_s": self.mod.SendAge(m - 1)}, "snap_age_s": self.mod.SendAge(m - 3)}
        got = self.mod.resolve_send_ages(msg)
        self.assertEqual((got["client_log"]["age_s"], got["snap_age_s"]), (1.0, 3.0))
        body = self.mod.fill_send_ages(self.mod.to_json(msg), msg)
        self.assertEqual(json.loads(body), {"client_log": {"age_s": 1.0}, "snap_age_s": 3.0})


# ---- #13 / C57: silences, orphan waits and the drain are timed on the lab's monotonic clock ------------


class SilenceAgesTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        for p in (mock.patch.object(self.mod, "time", c),
                  mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES))):
            p.start()
            self.addCleanup(p.stop)

    def frame_cluster(self, down, id_of):
        value = {"down": down, "down_mono": self.lab.down_mono_view(id_of), "orphans": self.lab.orphan_view()}
        self.lab.sources["admin"].publish(value, ok=True)
        msg, _ = self.lab.state_msg(0)
        return msg["cluster"]

    def test_silence_then_leaving_survive_a_backward_wall_step(self):  # the audit's "silent -100s"
        c = self.clock
        silent_at = c.mono
        down = self.lab.track_brokers({"broker-1": BID}, {"broker-1": None}, {})
        self.assertEqual(list(down), ["broker-1"])
        c.mono += 20
        cl = self.frame_cluster(down, {"broker-1": BID})
        self.assertEqual(cl["down_age_s"], {"broker-1": 20.0})
        self.assertEqual(cl["orphans"]["broker-1"]["since_age_s"], 20.0)
        self.assertIsNone(cl["orphans"]["broker-1"]["left_age_s"])

        c.mono += 10
        c.step = -200  # the wall clock steps back: left_at - since would be negative
        left_at_mono = c.mono
        self.lab.track_brokers({}, {}, {"broker_ids": [BID], "broker_names": {"broker-1": BID}})
        o = self.lab.orphans[BID]
        self.assertLess(o["left_at"] - o["since"], 0)  # what the wall difference says
        c.mono += 5
        cl = self.frame_cluster({}, {})
        orph = cl["orphans"]["broker-1"]
        self.assertEqual(orph["since_age_s"], round(c.mono - silent_at, 3))
        self.assertEqual(orph["left_age_s"], round(c.mono - left_at_mono, 3))
        self.assertEqual(orph["since_age_s"] - orph["left_age_s"], 30.0)  # silent 30 s, then left
        self.assertEqual(cl["down_age_s"], {})

    def test_a_broker_that_left_without_silence(self):
        c = self.clock
        self.lab.track_brokers({}, {}, {"broker_ids": [BID], "broker_names": {"broker-1": BID}})
        c.mono += 4
        orph = self.frame_cluster({}, {})["orphans"]["broker-1"]
        self.assertEqual((orph["why"], orph["since_age_s"], orph["left_age_s"]), ("left", 4.0, 4.0))

    def test_an_answer_again_forgets_the_silence(self):
        self.lab.track_brokers({"broker-1": BID}, {"broker-1": None}, {})
        down = self.lab.track_brokers({"broker-1": BID}, {"broker-1": ["0x0_0x1"]}, {})
        self.assertEqual((down, self.lab.down_mono), ({}, {}))

    def test_admin_view_without_monotonic_times(self):  # an older generation: unknown, never wall
        v = self.mod.admin_view({"down": {"broker-1": 1.0}, "orphans": {"broker-1": {"since": 1.0}}}, 500.0)
        self.assertEqual(v["down_age_s"], {"broker-1": None})
        self.assertIsNone(v["orphans"]["broker-1"]["since_age_s"])
        self.assertIsNone(v["orphans"]["broker-1"]["left_age_s"])


class DrainAgeTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        for p in (mock.patch.object(self.mod, "time", c),
                  mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES))):
            p.start()
            self.addCleanup(p.stop)

    def test_draining_for_is_monotonic(self):  # the audit's lab.html:3294 fixture, through _drain
        c, seen = self.clock, {}
        began = c.mono

        def hold(_why):
            c.mono += 12
            c.step = -100  # a wall step during the drain
            msg, ref = self.lab.state_msg(0)
            seen["recon"], seen["ref"] = msg["recon"], ref
            raise RuntimeError("stop here")
        self.lab.start_drain()
        with mock.patch.object(self.lab, "hold_producers", side_effect=hold), \
                mock.patch.object(self.lab, "release_producers"):
            self.assertIsNone(self.lab._drain())
        r = seen["recon"]
        self.assertEqual(r["state"], "draining")
        self.assertEqual(r["since_mono"], began)
        self.assertEqual(r["since_age_s"], 12.0)  # + the reply's age_s gives the elapsed time
        self.assertLess(c.time() - r["since"], 0)  # what a wall difference would have said

    def test_a_drain_after_the_reference_has_no_age(self):
        c = self.clock
        self.lab._recon("draining", since=c.time(), since_mono=c.mono)
        self.assertIsNone(self.lab.recon_view(c.mono - 1)["since_age_s"])
        self.assertIsNone(self.lab.recon_view(None)["since_age_s"])
        self.assertEqual(self.lab.recon_view(c.mono + 2.5)["since_age_s"], 2.5)
        self.lab._recon("draining", since=c.time())  # an older state without since_mono
        self.assertIsNone(self.lab.recon_view(c.mono)["since_age_s"])

    def test_the_stream_dates_it_by_its_frame(self):
        c = self.clock
        self.lab._recon("draining", since=c.time(), since_mono=c.mono - 3)
        self.lab.frames.append({"seq": 1, "t": c.time()})
        self.lab.frame_mono, self.lab.frame_meas = c.mono - 1, {1: c.mono - 1}
        msg, mono = self.lab.stream_msg(False, 0, 0)
        self.assertEqual(mono, c.mono - 1)
        self.assertEqual(msg["recon"]["since_age_s"], 2.0)


if __name__ == "__main__":
    unittest.main()
