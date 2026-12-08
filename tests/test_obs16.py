"""Round 16, obs side (audit round 15): registration and ledger-catalog readings carry lab-monotonic
ages (C54, #3); a ledger read's monotonic completion is stamped in its worker (#4); a drain
rechecks its consumers after the backlog is verified (#5); the sampler measures from callback-entry
stamps, never lock waits or bookkeeping (#6); recorded routes carry their ownership evidence's ages
at the receipt (#7); client_log.age_s dates the health view at the reply's serialization (C54,
#13)."""

import json
import socket
import threading
import time
import unittest
from io import BytesIO
from types import SimpleNamespace
from unittest import mock

from pulsarlab import logic
from pulsarlab.samples import Sampler
from http.server import ThreadingHTTPServer

from tests import test_convo
from tests.test_obs4 import LabCase, ledger_md
from tests.test_obs8 import NO_BOOKIES
from tests.test_obs9 import TickCase
from tests.test_obs13 import StepClock

BROKER_ID = "192.0.2.21:8080"


def names():
    return logic.Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                       reverse=lambda ip: "pulsar-crashlab-broker-1.pulsar-crashlab_default")


# ---- #3 / C54: registration connections ----------------------------------------------------------------


class RegistrationAgesTest(LabCase):
    """read_zk through the real read_conns: the dump lists broker-1's registration; zk2's
    connection list names its session. 50 s later the wall clock has stepped back 49 s, so every
    wall difference says 1 s."""

    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        leader = {"name": "zk1", "reachable": True, "serving": True, "state": "leader",
                  "mntr_read_at": c.time(), "mntr_read_mono": c.mono}
        follower = {**leader, "name": "zk2", "state": "follower"}
        sessions = {"0x1": {"expire": None, "expire_error": None, "connected": None,
                            "paths": [f"/loadbalance/brokers/{BROKER_ID}"]}}

        def member(hp, _was):
            return (dict(leader if hp.startswith("zk1") else follower), {"ephemerals_count": 1.0})

        def word(cmd, hp, timeout=1.0):
            c.mono += 0.5  # every read takes half a second
            return {"zk1:2181": set(), "zk2:2181": {"0x1"}}[hp] if cmd == "cons" else ""
        for p in (mock.patch.object(self.mod, "time", c), mock.patch.object(self.mod, "name_of", names()),
                  mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181", "zk2:2181"]),
                  mock.patch.object(self.lab, "zk_member", side_effect=member),
                  mock.patch.object(self.mod, "zk_word", side_effect=word),
                  mock.patch.object(self.mod, "parse_zk_dump", return_value=sessions),
                  mock.patch.object(self.mod, "parse_mntr", return_value={"ephemerals_count": 1.0}),
                  mock.patch.object(self.mod.logic, "dump_complete"),
                  mock.patch.object(self.mod, "cons_sessions", side_effect=lambda r: r),
                  mock.patch.object(self.lab, "faults_current", return_value=None)):
            p.start()
            self.addCleanup(p.stop)

    def test_connected_and_span_ages_survive_a_wall_step(self):  # the audit's fixture: "read 1.0s ago"
        c = self.clock
        zk = self.lab.read_zk(None)
        (label, reg), = zk["regs"].items()
        self.assertEqual((reg["connected"], reg["connected_by"]), (True, "zk2"))
        listed_mono, from_mono, to_mono = reg["connected_mono"], reg["conns_from_mono"], reg["conns_to_mono"]
        self.assertEqual(listed_mono, to_mono)  # zk2's list, the second and last read
        self.assertLess(from_mono, to_mono)
        c.mono = listed_mono + 50
        c.step = -49
        self.assertAlmostEqual(c.time() - reg["connected_at"], 1.0)  # what a wall difference says
        v = self.lab.zk_view(zk, c.mono)
        r = v["regs"][label]
        self.assertEqual(r["connected_age_s"], 50.0)
        self.assertEqual(r["conns_to_age_s"], 50.0)
        self.assertEqual(r["conns_from_age_s"], round(50.0 + (to_mono - from_mono), 3))
        self.assertEqual((v["conns_from_age_s"], v["conns_to_age_s"]), (r["conns_from_age_s"], 50.0))
        self.assertIsNotNone(v["conns_started_age_s"])
        b = v["registry"]["brokers"][0]  # the registry the page's internals show
        self.assertEqual((b["connected"], b["connected_age_s"]), (True, 50.0))
        self.assertEqual(v["registry"]["conns_to_age_s"], 50.0)
        self.assertNotIn("connected_age_s", zk["regs"][label])  # the source's reading is not changed
        # the frame's internals and a guided-run reading carry the same ages
        self.lab.sources["zookeeper"].publish(zk, ok=True)
        i = self.lab.internals_view(None, c.mono)
        self.assertEqual(i["zk_registry"]["brokers"][0]["connected_age_s"], 50.0)
        rz = self.lab.reading()["zk"]
        self.assertEqual(rz["regs"][label]["connected_age_s"], 50.0)
        self.assertEqual((rz["conns_to_age_s"], rz["conns_from_age_s"]), (50.0, r["conns_from_age_s"]))

    def test_not_listed_is_dated_by_the_earliest_list(self):
        c = self.clock
        conns = self.mod.Lab.read_conns([{"name": "zk1", "serving": True}, {"name": "zk2", "serving": True}])
        got = conns["connected"]("0x9")  # every list read, none named it
        self.assertIs(got["connected"], False)
        self.assertEqual(got["connected_mono"], conns["conns_read_mono"])
        c.mono += 7
        aged = self.mod.aged(got, c.mono, self.mod.REG_AGES)
        self.assertEqual(aged["connected_age_s"], round(c.mono - conns["conns_read_mono"], 3))

    def test_unknown_connection_has_no_age(self):
        with mock.patch.object(self.mod, "zk_word", side_effect=OSError("refused")):
            conns = self.mod.Lab.read_conns([{"name": "zk1", "serving": True}])
        got = conns["connected"]("0x1")
        self.assertIsNone(got["connected"])
        self.assertIsNone(self.mod.aged(got, 1e6, self.mod.REG_AGES)["connected_age_s"])
        self.assertEqual((conns["conns_from_mono"], conns["conns_to_mono"], conns["conns_started_mono"]),
                         (None, None, None))


# ---- #3 / C54 and #4: ledger catalog ages, stamped in the worker ---------------------------------------


class SequentialPool:
    """The ledger pool in submission order; every result is collected `collect_s` after the last
    read completed (a fast read waiting behind a slow one in the ordered map)."""

    def __init__(self, clock, collect_s):
        self.clock, self.collect_s = clock, collect_s

    def map(self, fn, items):
        done = [fn(x) for x in items]
        self.clock.mono += self.collect_s
        return iter(done)


class LedgerAgesTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        self.lab.cluster = {"partitions": [{"n": 0}], "bookie_ids": []}
        self.mds = {3: ledger_md(3, "CLOSED"), 4: ledger_md(4, "OPEN")}
        self.completed = {}

        def meta(lid):
            c.mono += 1.0  # each server read takes a second
            self.completed[lid] = c.mono
            return self.mds[lid], None

        def listing(*a, **k):
            c.mono += 0.5
            return {str(i): None for i in self.mds}
        self.lab.ledger_pool = SequentialPool(c, 20.0)
        for p in (mock.patch.object(self.mod, "time", c),
                  mock.patch.object(self.lab, "ledger_metadata", side_effect=meta),
                  mock.patch.object(self.mod, "http_json", side_effect=listing)):
            p.start()
            self.addCleanup(p.stop)

    def test_read_mono_is_the_server_reads_completion(self):  # the audit's lab.py:2787 / :2890
        got = self.lab.read_ledgers(None)
        chain = got["detail"][0]["ledgers"]
        for e in chain:  # collection was 20 s later; the monotonic twin dates the read itself
            self.assertEqual(e["read_mono"], self.completed[e["id"]], e["id"])
        self.assertEqual(got["summary"][0]["ledger_read_mono"], self.completed[4])
        self.assertEqual(self.lab.catalog[4]["read_mono"], self.completed[4])

    def test_catalog_ages_survive_a_wall_step(self):  # the audit's fixture: "OPEN ..., read 1.0s ago"
        c = self.clock
        got = self.lab.read_ledgers(None)
        self.lab.sources["ledger metadata"].publish(got, ok=True)
        listed = got["coverage"]["listed_mono"]
        self.assertEqual(got["detail"][0]["read_mono"], listed)
        now = self.completed[4] + 60
        c.mono, c.step = now, -59
        i = self.lab.internals_view(None, now)
        d, cov = i["ledgers"][0], i["ledger_coverage"]
        self.assertEqual(cov["listed_age_s"], round(now - listed, 3))
        self.assertEqual(d["read_age_s"], round(now - listed, 3))
        self.assertEqual(d["current_ledger"], 4)
        self.assertEqual(d["current_ledger_read_age_s"], 60.0)
        self.assertEqual({e["id"]: e["read_age_s"] for e in d["ledgers"]},
                         {3: round(now - self.completed[3], 3), 4: 60.0})
        self.assertNotIn("read_age_s", got["detail"][0])  # the source's reading is not changed

    def test_partition_quorum_is_aged_by_its_ledger_read(self):
        got = self.lab.read_ledgers(None)
        q = got["summary"][0]["quorum"]
        self.assertEqual(q["read_mono"], self.completed[4])
        v = self.mod.admin_view({"partitions": [{"n": 0, "quorum": q}]}, self.completed[4] + 9)
        self.assertEqual(v["partitions"][0]["quorum"]["read_age_s"], 9.0)

    def test_unknown_completion_has_no_age(self):
        v = self.mod.ledger_detail_view([{"n": 0, "read_at": 1.0, "ledgers": [{"id": 1, "read_at": 1.0}],
                                          "cursors": [{"name": "lab", "read_at": 1.0}]}], 500.0)[0]
        self.assertIsNone(v["read_age_s"])
        self.assertIsNone(v["current_ledger_read_age_s"])
        self.assertIsNone(v["ledgers"][0]["read_age_s"])
        self.assertIsNone(v["cursors"][0]["read_age_s"])


# ---- #5: the consumers are rechecked after the backlog is verified ------------------------------------


@unittest.skipIf(test_convo.sys.modules.get("pulsar") not in (None, test_convo.FAKE), "a real pulsar client is loaded")
class DrainRecheckTest(unittest.TestCase):
    """Uses test_convo.LabTest's lab, stand-ins and publisher (not its tests)."""
    _L = test_convo.LabTest
    setUp, tearDown, acked_not_received = _L.setUp, _L.tearDown, _L.acked_not_received

    def fresh_consumer(self):
        c = self.mod.ConsumerApp(self.lab, 1)
        c.is_alive = lambda: True
        c.connected, c.conn_err = True, ""
        c.conn_at, c.conn_mono = time.time(), time.monotonic()
        self.lab.apps.append(c)
        return c

    def gap_with_backlog_read(self, during):
        self.acked_not_received()
        began = time.monotonic() - 60  # the drain began a minute ago

        def backlog():
            during()
            return 0, ""
        with mock.patch.object(self.lab, "backlog_after", side_effect=backlog):
            return self.lab.drain_gap({"unacknowledged": []}, 0, 1, began)

    def test_disconnect_during_the_backlog_read_fails_the_drain(self):  # the audit's fixture
        c = self.fresh_consumer()

        def disconnect():  # the backlog read waits for later admin passes; meanwhile the tick sees it go
            c._conn = (False, time.time(), time.monotonic(), "")
        why = self.gap_with_backlog_read(disconnect)
        self.assertIn("consumer-1 is disconnected", why)
        self.assertIn("after the backlog was verified", why)

    def test_an_observation_gone_stale_during_the_backlog_read_fails_the_drain(self):  # 50 s, no new observation
        c = self.fresh_consumer()
        why = self.gap_with_backlog_read(lambda: setattr(c, "conn_mono", time.monotonic() - 50))
        self.assertIn("last observed 50", why)

    def test_still_connected_and_fresh_establishes_it(self):
        self.fresh_consumer()
        self.assertEqual(self.gap_with_backlog_read(lambda: None), "")

    def test_the_observation_is_read_as_one_snapshot(self):
        c = self.fresh_consumer()
        c.check_connection = None  # not used: conn_obs is the stored tuple
        self.assertEqual(c.conn_obs, (True, c.conn_at, c.conn_mono, ""))
        c.consumer = SimpleNamespace(is_connected=lambda: False)
        self.mod.ConsumerApp.check_connection(c)
        connected, _, mono, err = c.conn_obs
        self.assertEqual((connected, err), (False, ""))
        c.consumer = SimpleNamespace(is_connected=lambda: (_ for _ in ()).throw(OSError("gone")))
        self.mod.ConsumerApp.check_connection(c)
        self.assertEqual(c.conn_obs[0], None)
        self.assertEqual(c.conn_obs[2], mono)  # the last successful observation's time is kept
        self.assertIn("OSError", c.conn_obs[3])


# ---- #6 and #7: sampled timings from callback-entry stamps; routes aged at the receipt ----------------


class SlowLock:
    """The lab's lock, taking `wait` seconds of the clock to get while slow."""

    def __init__(self, inner, clock, wait=10.0):
        self.inner, self.clock, self.wait, self.slow = inner, clock, wait, False

    def __enter__(self):
        if self.slow:
            self.clock.mono += self.wait
        return self.inner.__enter__()

    def __exit__(self, *a):
        return self.inner.__exit__(*a)


class SampledTimingTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        self.lab.sampler = Sampler(1000.0, clock=c.monotonic, prefix="t")  # the sampler's clock moves too
        p = mock.patch.object(self.mod, "time", c)
        p.start()
        self.addCleanup(p.stop)
        self.lock = SlowLock(self.lab.lock, c)
        self.lab.lock = self.lock
        self.addCleanup(setattr, self.lab, "lock", self.lock.inner)
        # an admin generation that owns partition 0, published at mono 100 from reads completed then
        part = {"n": 0, "owner": "broker-1", "state": logic.OWNED, "bundle": "0x0_0x1",
                "claim_read_at": c.time(), "claim_read_mono": c.mono, "ownership_read_at": c.time(),
                "ownership_read_mono": c.mono, "bundle_read_mono": c.mono, "bundle_lookup_mono": c.mono,
                "lock_known": True, "lock_read_mono": c.mono - 1, "lock_read_at": c.time() - 1}
        self.lab.sources["admin"].publish({"partitions": [part]}, ok=True)

    def send_and_ack(self, ack_after=1.0):
        sent = {}

        class Producer:
            def send_async(self, data, cb, partition_key=None):
                sent["cb"], sent["data"] = cb, json.loads(data)
        p = self.mod.ProducerApp(self.lab, 1)
        p.producer = Producer()
        self.lab.trace, self.lab.trace_armed = {"id": "tr1", "armed": self.clock.time()}, "tr1"
        p.send()
        self.clock.mono += ack_after
        self.lock.slow = True  # every lock acquisition in the callback now waits 10 s
        msg_id = SimpleNamespace(partition=lambda: 0, ledger_id=lambda: 7, entry_id=lambda: 1)
        with mock.patch.object(self.mod.threading, "Thread"):  # no ensemble read
            sent["cb"](self.mod.pulsar.Result.Ok, msg_id)
        self.lock.slow = False
        return sent["data"]

    def test_the_sample_ack_is_the_callbacks_own(self):  # the audit's fixture: 1 000 ms, not 41 000
        data = self.send_and_ack()
        s = self.lab.sampler.live[data["sm"]]
        self.assertEqual(self.lab.pub_lat, [1000.0])
        self.assertEqual(s["ack_ms"], 1000.0)
        self.assertEqual(self.lab.trace["ack_ms"], 1000.0)

    def test_consumer_receipt_and_ack_are_the_deliverys_own(self):
        data = self.send_and_ack()
        self.clock.mono += 0.5  # received 1.5 s after the send
        acked = []

        class Consumer:
            def acknowledge(self, msg):
                self_.clock.mono += 0.25  # acknowledge() returns 0.25 s later
                acked.append(self_.clock.mono)
        self_ = self
        app = self.mod.ConsumerApp(self.lab, 1)
        app.consumer = Consumer()
        msg = SimpleNamespace(data=lambda: json.dumps(data).encode(), redelivery_count=lambda: 0,
                              topic_name=lambda: "persistent://lab/demo/orders-partition-0")
        self.lock.slow = True
        at_mono = self.clock.mono  # the receipt, as handle() stamps it on entry
        app._handle(msg, self.clock.time(), at_mono)
        self.lock.slow = False
        s = self.lab.sampler.live.get(data["sm"]) or next(x for x in self.lab.sampler.finished if x["id"] == data["sm"])
        self.assertEqual(len(acked), 1)
        # cack: when acknowledge() returned (the earlier lock waits did delay it); the lock waits
        # after it, before the sampler and the trace record it, are not counted
        recv, cack = (at_mono - data["m"]) * 1000, (acked[0] - data["m"]) * 1000
        self.assertAlmostEqual(s["recv_ms"], recv)  # never the 10 s lock waits in _handle
        self.assertAlmostEqual(s["cack_ms"], cack)
        self.assertAlmostEqual(self.lab.trace["recv_ms"], recv)
        self.assertAlmostEqual(self.lab.trace["cack_ms"], cack)

    def test_the_route_is_aged_at_the_receipt(self):  # audit #7
        data = self.send_and_ack(ack_after=2.0)
        s = self.lab.sampler.live[data["sm"]]
        r = s["at_receipt"]
        self.assertEqual(r["basis"], "receipt")
        self.assertEqual((r["owner_age_s"], r["claim_read_age_s"], r["ownership_read_age_s"]), (2.0, 2.0, 2.0))
        self.assertEqual((r["bundle_read_age_s"], r["bundle_lookup_age_s"], r["lock_read_age_s"]), (2.0, 2.0, 3.0))
        self.assertEqual(s["owner_age_s"], 2.0)  # lock waits after the receipt are not counted
        self.assertEqual(s["owner"], "broker-1")
        self.assertEqual(self.lab.trace["at_receipt"], r)  # one lookup serves the sample and the trace

    def test_evidence_after_the_receipt_is_not_evidence_at_it(self):
        c = self.clock
        g = self.lab.sources["admin"].gen
        part = {**g.value["partitions"][0], "claim_read_mono": c.mono + 1}
        self.lab.sources["admin"].publish({"partitions": [part]}, ok=True)
        w = self.lab.where(0, c.mono - 1)  # the receipt came before this generation was published
        self.assertIsNone(w["owner"])
        self.assertIn("published after the receipt", w["owner_error"])
        self.assertIsNone(w["at_receipt"]["claim_read_age_s"])
        self.assertIsNone(w["at_receipt"]["owner_age_s"])
        w = self.lab.where(0, c.mono + 2)
        self.assertEqual((w["at_receipt"]["claim_read_age_s"], w["owner_age_s"]), (1.0, 2.0))
        self.assertEqual(w["owner"], "broker-1")


# ---- #13 / C54: client_log.age_s at the reply's serialization -------------------------------------------


class ClientLogAgeTest(TickCase):
    def slow(self, by):
        real = self.mod.to_json

        def slow_json(obj):
            self.clock.mono += by
            return real(obj)
        return mock.patch.object(self.mod, "to_json", side_effect=slow_json)

    def test_state_reply_dates_the_health_at_serialization(self):
        self.mod.LAB = self.lab
        sent = []
        h = mock.Mock(path="/api/state")
        h._raw_json = lambda code, body: sent.append((code, body))
        with self.slow(3), mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            self.mod.Handler.do_GET(h)
        code, body = sent[-1]
        got = json.loads(body)
        self.assertEqual(code, 200)
        self.assertEqual(got["client_log"]["age_s"], 3.0)  # captured, then 3 s serializing the reply
        self.assertEqual(got["age_s"], 3.0)
        self.assertNotIn(b"send-age", body)

    def test_stream_message_dates_the_health_at_serialization(self):
        self.clock.mono += 1
        self.tick()
        self.mod.LAB = self.lab
        out = []

        class Out(BytesIO):
            def write(self, b):
                out.append(bytes(b))
                if b.startswith(b"data: "):
                    raise OSError("tab closed")
                return len(b)
        h = mock.Mock(wfile=Out())
        with self.slow(2):
            self.mod.Handler.stream(h)
        body = json.loads(out[-1][len(b"data: "):])
        self.assertEqual(body["client_log"]["age_s"], 2.0)
        self.assertEqual(body["age_s"], 2.0)

    def test_dict_callers_get_a_number(self):
        with mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            msg, _ = self.lab.state_msg(0)
            self.clock.mono += 4
            self.assertEqual(self.mod.resolve_send_ages(msg)["client_log"]["age_s"], 4.0)
            self.assertEqual(self.lab.state(0)["client_log"]["age_s"], 0.0)
        self.assertIsInstance(self.lab.stream(True, 0)["client_log"]["age_s"], float)


# ---- framing (coordinator addition, matching ops' Handler.framing_error) ---------------------------------


class FramingTest(LabCase):
    """Raw request bytes through the real handler: ambiguous framing is a 400 with the connection
    closed, before anything is dispatched; a request pipelined behind it is never served."""

    def setUp(self):
        super().setUp()
        self.mod.LAB = self.lab
        self.armed = []
        p = mock.patch.object(self.lab, "arm_trace", side_effect=lambda: self.armed.append(1) or "armed")
        p.start()
        self.addCleanup(p.stop)
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), self.mod.Handler)
        self.srv.daemon_threads = True
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def raw(self, headers: bytes, body: bytes = b"{}") -> bytes:
        nxt = b"POST /api/trace HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2\r\n\r\n{}"  # pipelined
        with socket.create_connection(self.srv.server_address, timeout=10) as s:
            s.sendall(b"POST /api/trace HTTP/1.1\r\nHost: 127.0.0.1\r\n" + headers + b"\r\n" + body + nxt)
            out = b""
            while True:  # until the server closes the connection
                got = s.recv(65536)
                if not got:
                    return out
                out += got

    def refused(self, headers, why, body=b"{}"):
        out = self.raw(headers, body)
        self.assertTrue(out.startswith(b"HTTP/1.0 400") or out.startswith(b"HTTP/1.1 400"), out[:80])
        self.assertEqual(out.count(b"HTTP/1."), 1, out)  # closed: the pipelined request was not served
        self.assertIn(why.encode(), out)
        self.assertEqual(self.armed, [])  # nothing dispatched

    def test_an_empty_transfer_encoding_is_refused(self):
        self.refused(b"Transfer-Encoding: \r\nContent-Length: 2\r\n", "Transfer-Encoding")

    def test_chunked_is_refused(self):
        self.refused(b"Transfer-Encoding: chunked\r\n", "Transfer-Encoding", b"2\r\n{}\r\n0\r\n\r\n")

    def test_a_repeated_content_length_is_refused(self):
        self.refused(b"Content-Length: 2\r\nContent-Length: 2\r\n", "given 2 times")

    def test_an_unparseable_header_line_is_refused(self):  # the stdlib drops it and every header after it
        self.refused(b"Bad Header: x\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\n",
                     "could not be parsed")

    def test_plain_framing_is_served(self):
        out = self.raw(b"Content-Length: 2\r\nConnection: close\r\n")
        self.assertIn(b" 200 ", out.split(b"\r\n", 1)[0])
        self.assertEqual(self.armed, [1])


if __name__ == "__main__":
    unittest.main()
