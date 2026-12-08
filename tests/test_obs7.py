"""Round 7, obs side: frame bookie facts from the frame's own generations (C18), rates that never
round a nonzero value to 0, refusal wording (C17), session timeout provenance (C24), ops refusal
pass-through (C22/C23), the absolute request deadline, ZooKeeper connection provenance (C25) and
ownership evidence on sampled routes (C26)."""

import http.client
import inspect
import json
import socket
import threading
import time
import unittest
import urllib.error
from http.server import ThreadingHTTPServer
from io import BytesIO
from unittest import mock

from pulsarlab import logic
from pulsarlab.logic import Names
from tests.test_obs4 import LabCase

B = "192.0.2.11:3181"
PREFIX = "persistent://lab/demo/orders-partition-"


def no_dns():
    return Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                 reverse=lambda ip: (_ for _ in ()).throw(OSError("no PTR")))


# ---- #4 (C18): a frame's bookie facts come from the generations the frame captured ------------------


class FrameBookieFactsTest(LabCase):
    def setUp(self):
        super().setUp()
        p = mock.patch.object(self.mod, "name_of", no_dns())
        p.start()
        self.addCleanup(p.stop)

    def frame(self):
        with self.lab.lock:
            gens = {name: s.gen for name, s in self.lab.sources.items()}
        bookies = self.lab.frame_bookies(gens)
        with self.lab.lock:
            return gens, self.lab.frame_view(gens, bookies)

    def test_frame_ignores_the_admin_copy_and_keeps_the_error(self):  # the reproduction
        # an earlier admin pass copied "registered and answering"
        self.lab.cluster = {"partitions": [], "broker_names": {}, "bookies": ["192.0.2.11"], "bookie_ids": [B],
                            "bookie_facts": {"192.0.2.11": {"registered": True, "reachable": True, "id": B}}}
        self.lab.sources["bookie registry"].publish([B], ok=True)
        src = self.lab.sources["bookie registry"]
        src.fn = lambda prev: (_ for _ in ()).throw(OSError("registry down"))
        src.read_once()  # a newer generation: the read failed
        self.lab.sources["bookie ports"].publish(
            {B: {"open": False, "err": None, "read_at": time.time(), "mono": time.monotonic()}}, ok=True)
        gens, f = self.frame()
        fx = f["cluster"]["bookie_facts"]["192.0.2.11"]
        self.assertIn("registry down", fx["rw_err"])
        self.assertEqual(fx["rw_read_at"], gens["bookie registry"].read_at)
        self.assertIs(fx["reachable"], False)
        self.assertEqual(fx["port_read_at"], gens["bookie ports"].value[B]["read_at"])
        self.assertEqual(f["cluster"]["bookie_names"], {"192.0.2.11": B})
        # the frame's generation numbers and sources are those same generations
        self.assertEqual(f["generation"]["bookie registry"], gens["bookie registry"].n)
        self.assertEqual(f["cluster"]["sources"]["bookie registry"]["generation"], gens["bookie registry"].n)
        self.assertIn("registry down", f["cluster"]["sources"]["bookie registry"]["err"])

    def test_state_uses_the_same_builder(self):
        self.lab.cluster = {"partitions": [], "bookie_facts": {"x": {"registered": True}}}
        self.lab.sources["bookie registry"].publish([], ok=True)
        self.lab.sources["bookie ports"].publish({}, ok=True)
        c = self.lab.state(0)["cluster"]
        self.assertEqual(c["bookie_facts"], {})
        self.assertEqual(c["bookies"], [])


# ---- #6: a nonzero rate never becomes 0 ---------------------------------------------------------


class NonzeroRateTest(unittest.TestCase):
    def test_broker_rate_keeps_a_small_nonzero_value(self):  # the reproduction: round(0.04, 1) == 0.0
        text = (f'pulsar_rate_in{{topic="{PREFIX}0"}} 0.04\n'
                f'pulsar_rate_out{{topic="{PREFIX}0"}} 0.00497512\n'
                f'pulsar_producers_count{{topic="{PREFIX}0"}} 1\n')
        v = logic.topic_metrics(text, PREFIX, "lab")[0]
        self.assertEqual(v["rate_in"], 0.04)
        self.assertEqual(v["rate_out"], 0.00497512)
        self.assertNotEqual(v["rate_out"], 0)

    def test_zero_stays_zero_and_helpers(self):
        self.assertEqual(logic.sig(0.0), 0.0)
        self.assertEqual(logic.rate_of(1, 201), 0.00497512)
        self.assertEqual(logic.shown(12.345), 12.3)
        self.assertEqual(logic.shown(0.04), 0.04)
        self.assertEqual(logic.shown(0.0), 0.0)
        self.assertEqual(logic.pct([0.04], 0.5), 0.04)


# ---- #8 (C17): a refusal is only a refusal ------------------------------------------------------------


class RefusalWordingTest(LabCase):
    def test_no_listener_claim(self):
        for fn in (logic.port_probe, logic.bookie_facts, self.mod.Lab.port_open, self.mod.Lab.bookie_view):
            doc = inspect.getdoc(fn)
            self.assertNotIn("nothing listens", doc)
            self.assertNotIn("accepting connections", doc)
        self.assertIn("does not establish whether anything listens", inspect.getdoc(logic.port_probe))


# ---- #9 (C24): the session timeout says where it came from -------------------------------------------


class SessionTimeoutConfTest(unittest.TestCase):
    def test_metadata_store_key(self):
        got = logic.session_timeout_conf({"metadataStoreSessionTimeoutMillis": "30000",
                                          "zooKeeperSessionTimeoutMillis": "-1"})
        self.assertEqual(got, {"seconds": 30, "key": "metadataStoreSessionTimeoutMillis", "err": None})

    def test_deprecated_key_wins_when_positive(self):  # ServiceConfiguration.getMetadataStoreSessionTimeoutMillis
        got = logic.session_timeout_conf({"metadataStoreSessionTimeoutMillis": "30000",
                                          "zooKeeperSessionTimeoutMillis": "12500"})
        self.assertEqual(got, {"seconds": 12.5, "key": "zooKeeperSessionTimeoutMillis", "err": None})

    def test_missing_or_bad(self):
        self.assertIsNone(logic.session_timeout_conf({})["seconds"])
        self.assertIn("not in the runtime", logic.session_timeout_conf({})["err"])
        self.assertIn("not an integer", logic.session_timeout_conf({"metadataStoreSessionTimeoutMillis": "x"})["err"])
        self.assertIn("not a timeout", logic.session_timeout_conf({"metadataStoreSessionTimeoutMillis": "0"})["err"])
        self.assertIsNone(logic.session_timeout_conf(None)["seconds"])

    def test_view(self):
        ok = {"seconds": 30, "key": "metadataStoreSessionTimeoutMillis", "err": None}
        v = logic.session_timeout_view({"broker-1": {"session": ok, "read_at": 100.0},
                                        "broker-2": {"session": ok, "read_at": 90.0}}, 45)
        self.assertEqual((v["session_timeout"], v["session_timeout_source"], v["session_timeout_key"],
                          v["session_timeout_read_at"], v["session_timeout_err"]),
                         (30, "broker", "metadataStoreSessionTimeoutMillis", 90.0, None))
        v = logic.session_timeout_view({}, 45)
        self.assertEqual((v["session_timeout"], v["session_timeout_source"], v["session_timeout_read_at"]),
                         (45, "assumed", None))
        other = {**ok, "seconds": 10}
        v = logic.session_timeout_view({"broker-1": {"session": ok, "read_at": 1.0},
                                        "broker-2": {"session": other, "read_at": 1.0}}, 45)
        self.assertEqual(v["session_timeout_source"], "assumed")
        self.assertIn("disagree", v["session_timeout_err"])
        v = logic.session_timeout_view({"broker-1": {"session": ok, "read_at": 1.0},
                                        "broker-2": {"session": None, "read_at": None, "error": "boom"}}, 45)
        self.assertEqual(v["session_timeout_source"], "broker")
        self.assertIn("boom", v["session_timeout_err"])


class SessionTimeoutLabTest(LabCase):
    def test_meta_is_assumed_before_a_reading(self):
        m = self.lab.meta()
        self.assertEqual((m["session_timeout"], m["session_timeout_source"], m["session_timeout_read_at"]),
                         (self.mod.SESSION_TIMEOUT, "assumed", None))
        self.assertIsNone(m["session_timeout_key"])

    def test_read_runtime_reads_both_settings_once(self):
        calls = []

        def broker_get(bid, path, text=False, timeout=2.0):
            calls.append(path)
            return {"exposePreciseBacklogInPrometheus": "true", "metadataStoreSessionTimeoutMillis": "20000",
                    "zooKeeperSessionTimeoutMillis": "-1"}
        self.lab.broker_get = broker_get
        r = self.lab.read_runtime("b:8080")
        self.assertEqual(calls, ["admin/v2/brokers/configuration/runtime"])
        self.assertEqual((r["precise"], r["session"]["seconds"]), (True, 20))
        self.assertIsNotNone(r["read_at"])
        self.lab.broker_get = lambda *a, **k: (_ for _ in ()).throw(OSError("down"))
        r = self.lab.read_runtime("b:8080")
        self.assertIsNone(r["session"]["seconds"])
        self.assertIn("down", r["session"]["err"])

    def test_session_view_binds_to_the_process(self):
        self.lab.precise_seen = {"b:8080": {"start": 5.0, "precise": True, "error": None, "read_at": 1.0, "mono": 0.0,
                                            "session": {"seconds": 20, "key": "metadataStoreSessionTimeoutMillis",
                                                        "err": None}, "conf_read_at": 1.0}}
        v = self.lab.session_view({"broker-1": {"parts": {}, "process_start": 5.0}}, {"broker-1": "b:8080"})
        self.assertEqual((v["session_timeout"], v["session_timeout_source"]), (20, "broker"))
        v = self.lab.session_view({"broker-1": {"parts": {}, "process_start": 6.0}}, {"broker-1": "b:8080"})
        self.assertEqual(v["session_timeout_source"], "assumed")  # a restarted broker: not its reading
        self.lab.cluster = {"partitions": [], "session_conf": {**v, "session_timeout": 7}}
        self.assertEqual(self.lab.meta()["session_timeout"], 7)

    def test_no_expiry_bound_in_the_event(self):
        events = []
        self.lab.event = lambda kind, msg, origin=None: events.append(msg)
        self.lab.diff({"down": {}}, {"down": {"broker-1": 1.0}, "broker_errors": {}})
        msg = " ".join(events)
        self.assertIn("broker-1", msg)
        self.assertNotIn("up to", msg)
        self.assertNotIn("heartbeat", msg)


# ---- #10 (C22, C23): ops refusals pass through the lab unchanged ---------------------------------------


class Resp(BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def http_error(code, body: dict):
    return urllib.error.HTTPError("http://ops/x", code, "err", {}, BytesIO(json.dumps(body).encode()))


class OpsForwardTest(LabCase):
    def call(self, outcome, body=None, path="/restore"):
        sent = []

        def opener(req, timeout=None):
            sent.append(json.loads(req.data))
            if isinstance(outcome, BaseException):
                raise outcome
            return Resp(json.dumps(outcome).encode())
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=opener):
            return sent, self.lab.ops_call(body or {"what": "broker", "n": 1, "instance": "i1:3"}, path)

    def test_instance_is_sent(self):
        sent, got = self.call({"message": "not restored", "restored": False, "ended_how": "expired",
                               "ended_at": 5.0, "active_instance": None, "instance": "i1:3"})
        self.assertEqual(sent, [{"what": "broker", "n": 1, "instance": "i1:3"}])
        self.assertEqual((got["restored"], got["ended_how"], got["ended_at"]), (False, "expired", 5.0))

    def test_inspect_bearing_409_with_mutated_false_is_a_refusal(self):  # the audit's reproduction
        body = {"error": "container changed: expected aaa, found bbb", "mutated": False,
                "commands": [{"cmd": "docker inspect x", "rc": 0}]}
        with self.assertRaises(self.mod.Busy) as cm:
            self.call(http_error(409, body), {"what": "broker", "n": 1, "kind": "stop"}, "/fault")
        self.assertIs(cm.exception.reply["mutated"], False)
        self.assertTrue(cm.exception.noop)
        self.assertEqual(cm.exception.reply["commands"], body["commands"])

    def test_missing_mutated_is_null_and_not_a_refusal(self):
        with self.assertRaises(ValueError) as cm:
            self.call(http_error(400, {"error": "bad"}))
        self.assertIsNone(cm.exception.reply["mutated"])
        self.assertFalse(cm.exception.noop)
        with self.assertRaises(RuntimeError) as cm:
            self.call(http_error(500, {"error": "half done", "mutated": True, "instance": "i1:3"}))
        self.assertEqual((cm.exception.reply["mutated"], cm.exception.reply["instance"]), (True, "i1:3"))
        with self.assertRaises(RuntimeError) as cm:
            self.call(OSError("connection refused"))
        self.assertIsNone(cm.exception.reply["mutated"])



class HttpCase(LabCase):
    def setUp(self):
        super().setUp()
        self.mod.LAB = self.lab
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), self.mod.Handler)
        self.srv.daemon_threads = True
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def post(self, path, body: bytes):
        c = http.client.HTTPConnection("127.0.0.1", self.srv.server_address[1], timeout=10)
        c.request("POST", path, body, {"Host": "127.0.0.1", "Content-Type": "application/json"})
        r = c.getresponse()
        got = r.status, json.loads(r.read() or b"null")
        c.close()
        return got


class ApiForwardTest(HttpCase):
    def test_409_keeps_mutated_and_instances(self):
        err = http_error(409, {"error": "fault instance changed: expected i1:3, found i1:4", "mutated": False,
                               "instance": "i1:4", "instances": ["i1:4"]})
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=err):
            code, got = self.post("/api/restore", b'{"what": "broker", "n": 1, "instance": "i1:3"}')
        self.assertEqual(code, 409)
        self.assertEqual((got["mutated"], got["instance"], got["instances"]), (False, "i1:4", ["i1:4"]))
        self.assertIn("instance changed", got["error"])

    def test_restored_false_is_a_200(self):
        reply = {"message": "fault already ended", "restored": False, "ended_how": "expired", "ended_at": 1.0,
                 "active_instance": None, "instance": "i1:3"}
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", return_value=Resp(json.dumps(reply).encode())):
            code, got = self.post("/api/restore", b'{"what": "broker", "n": 1, "instance": "i1:3"}')
        self.assertEqual(code, 200)
        self.assertEqual((got["restored"], got["ended_how"], got["instance"]), (False, "expired", "i1:3"))

    def test_408_from_ops_keeps_mutated(self):
        err = http_error(408, {"error": "the request did not arrive in time", "mutated": False})
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=err):
            code, got = self.post("/api/fault", b'{"what": "broker", "n": 1, "kind": "stop"}')
        self.assertEqual(code, 502)
        self.assertIs(got["mutated"], False)


# ---- #13: the request deadline is absolute ------------------------------------------------------------


class DeadlineTest(HttpCase):
    def test_a_dripped_body_cannot_outlast_the_deadline(self):  # the reproduction
        with mock.patch.object(self.mod.Handler, "timeout", 0.6):
            s = socket.create_connection(("127.0.0.1", self.srv.server_address[1]), timeout=10)
            self.addCleanup(s.close)
            s.sendall(b"POST /api/trace HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 100\r\n\r\n")
            t0 = time.monotonic()
            got = b""
            s.settimeout(0.25)
            for _ in range(40):  # a byte every 0.25 s: each well within the per-read timeout
                try:
                    s.sendall(b" ")
                except OSError:
                    break
                try:
                    chunk = s.recv(4096)
                except socket.timeout:
                    continue
                got += chunk
                if not chunk or b"\r\n\r\n" in got:
                    break
            took = time.monotonic() - t0
        self.assertIn(b" 408 ", got.split(b"\r\n")[0])
        self.assertLess(took, 2.5)

    def test_a_normal_request_still_works_and_get_is_unbounded_after(self):
        code, _ = self.post("/api/trace", b"{}")
        self.assertIn(code, (200, 400, 409, 502))  # answered, not dropped


# ---- #14 (C25): connection state has its own read time ----------------------------------------------


class ConnsTest(LabCase):
    def members(self, *serving):
        return [{"name": f"zookeeper-{i + 1}", "serving": s} for i, s in enumerate(serving)]

    def test_listed_unlisted_and_failed(self):
        replies = {0: {"0x1"}, 1: OSError("cons refused"), 2: {"0x2"}}
        hosts = [f"zk{i}:2181" for i in range(3)]

        def word(cmd, hp, timeout=1.0):
            r = replies[hosts.index(hp)]
            if isinstance(r, Exception):
                raise r
            return r

        with mock.patch.object(self.mod, "ZK_HOSTS", hosts), mock.patch.object(self.mod, "zk_word", side_effect=word), \
                mock.patch.object(self.mod, "cons_sessions", side_effect=lambda r: r):
            t0 = time.time()
            got = self.mod.Lab.read_conns(self.members(True, True, True))
        c = got["connected"]
        self.assertEqual((c("0x1")["connected"], c("0x1")["connected_by"]), (True, "zookeeper-1"))
        self.assertEqual(c("0x2")["connected_by"], "zookeeper-3")
        self.assertIsNone(c("0x9")["connected"])  # zookeeper-2's list is missing: unknown, not False
        self.assertIn("cons refused", got["conns_err"])
        self.assertEqual(got["conns_member"], ["zookeeper-1", "zookeeper-3"])
        self.assertGreaterEqual(got["conns_read_at"], t0)
        self.assertLessEqual(got["conns_read_at"], c("0x2")["connected_at"])

    def test_all_read_gives_false(self):
        with mock.patch.object(self.mod, "ZK_HOSTS", ["zk0:2181"]), \
                mock.patch.object(self.mod, "zk_word", return_value={"0x1"}), \
                mock.patch.object(self.mod, "cons_sessions", side_effect=lambda r: r):
            got = self.mod.Lab.read_conns(self.members(True))
        self.assertIs(got["connected"]("0x9")["connected"], False)
        self.assertEqual(got["connected"]("0x9")["connected_at"], got["conns_read_at"])
        self.assertIsNone(got["conns_err"])

    def test_nothing_read(self):
        with mock.patch.object(self.mod, "ZK_HOSTS", ["zk0:2181"]):
            got = self.mod.Lab.read_conns(self.members(None))
        self.assertIsNone(got["conns_read_at"])
        self.assertIsNone(got["connected"]("0x1")["connected"])
        self.assertTrue(got["conns_err"])

    def test_reading_carries_the_fields(self):
        self.lab.sources["zookeeper"].publish({"members": [], "regs": {}, "regs_at": 5.0, "conns_read_at": 6.0,
                                               "conns_member": ["zookeeper-1"], "conns_err": None,
                                               "conns_started_at": 5.5}, ok=True)
        z = self.lab.reading()["zk"]
        self.assertEqual((z["regs_at"], z["conns_read_at"], z["conns_member"], z["conns_err"]),
                         (5.0, 6.0, ["zookeeper-1"], None))


# ---- #7 (C26): sampled routes carry every constituent of the ownership evidence ------------------------


class RouteEvidenceTest(LabCase):
    def test_where_carries_lock_and_mapping(self):
        self.lab.cluster = {"partitions": [{"n": 0, "state": "owned", "owner": "broker-1", "claim_read_at": 101.0,
                                            "bundle": "a_b", "bundle_read_at": 99.0, "bundle_err": None,
                                            "lock_known": True, "lock_read_at": 109.0, "lock_err": None}]}
        w = self.lab.where(0)
        self.assertEqual((w["claim_read_at"], w["lock_at"], w["lock_err"], w["bundle_read_at"], w["bundle_err"]),
                         (101.0, 109.0, None, 99.0, None))
        self.assertEqual(w["owner_read_at"], 101.0)

    def test_where_names_why_the_lock_is_unknown(self):
        self.lab.cluster = {"partitions": [{"n": 0, "state": "owned", "owner": "broker-1", "lock_known": False,
                                            "lock_err": "the last ZooKeeper dump is 9.0s old (current for 6s)"}]}
        self.assertIn("9.0s old", self.lab.where(0)["lock_err"])
        w = self.lab.where(3)
        self.assertIn("not in the last observation", w["lock_err"])
        self.assertIn("not in the last observation", w["bundle_err"])

    def test_lock_check_says_why(self):
        st = {"r": {"state": "owned", "owner": "broker-1", "last_owner": "broker-1", "holders": ["broker-1"]}}
        claims = {"broker-1": {"at": 1.0, "mono": 1.0}}
        got = logic.lock_check(st, [{"range": "r", "owner_id": "b1"}], {"at": 1.0, "mono": 0.0}, claims,
                               {"broker-1": "b1"}, 9.0, 6.0, "dump: timed out")["r"]
        self.assertFalse(got["lock_known"])
        self.assertIn("9.0s old", got["lock_err"])
        self.assertIn("timed out", got["lock_err"])
        got = logic.lock_check(st, None, None, claims, {"broker-1": "b1"}, 9.0, 6.0)["r"]
        self.assertIn("no ZooKeeper dump", got["lock_err"])
        got = logic.lock_check(st, [{"range": "r", "owner_id": "b1"}], {"at": 1.0, "mono": 8.0}, claims,
                               {"broker-1": "b1"}, 9.0, 6.0)["r"]
        self.assertIsNone(got["lock_err"])


# ---- stale text ----------------------------------------------------------------------------------------


class StaleTextTest(LabCase):
    def test_wheel_keys_are_the_first_ids(self):
        from pulsarlab.convo import conv_id
        self.assertEqual(self.mod.WHEEL_KEYS, {conv_id(i) for i in range(64)})
        src = inspect.getsource(self.mod)
        self.assertNotIn("hottest", src)

    def test_dump_comment_states_only_the_evidence(self):
        src = inspect.getsource(logic.parse_zk_dump)
        self.assertNotIn("counts every open connection", src)
        self.assertIn("not established", src)


if __name__ == "__main__":
    unittest.main()


# ---- coordinator round-7 additions: bookie identity (C9 for bookies), port_err kept apart ------------


class BookieIdentityTest(LabCase):
    DNS = "pulsar-crashlab-bookie-1.pulsar-crashlab_default"

    def setUp(self):
        super().setUp()
        p = mock.patch.object(self.mod, "name_of", Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                                                         reverse=lambda ip: self.DNS))
        p.start()
        self.addCleanup(p.stop)
        self.lab.sources["bookie registry"].publish(["192.0.2.11:3181"], ok=True)
        self.lab.sources["bookie ports"].publish({}, ok=True)

    def versions(self, containers):
        self.lab.sources["versions"].publish({"docker": {"containers": containers, "mono": time.monotonic(),
                                                         "read_at": time.time()}}, ok=True)

    def test_resolved_bookie(self):
        self.versions([{"name": "pulsar-crashlab-bookie-1", "status": "running", "ips": ["192.0.2.11"],
                        "id": "ab" * 32, "inspect_age_s": 1.0}])
        r = self.lab.reading()
        got = r["bookie_identity"]["bookie-1"]
        self.assertEqual((got["resolved"], got["container"], got["container_id"], got["why"]),
                         (True, "pulsar-crashlab-bookie-1", "ab" * 32, ""))
        self.assertEqual(r["bookie_names"], {"bookie-1": "192.0.2.11:3181"})

    def test_unresolved_bookie_says_why(self):
        self.versions([{"name": "pulsar-crashlab-bookie-1", "status": "running", "ips": ["192.0.2.99"],
                        "id": "ab" * 32, "inspect_age_s": 1.0}])
        got = self.lab.reading()["bookie_identity"]["bookie-1"]
        self.assertFalse(got["resolved"])  # the same rules as brokers: the address is not among its IPs
        self.assertIn("192.0.2.11", got["why"])
        self.lab.sources["versions"].publish({}, ok=True)
        got = self.lab.reading()["bookie_identity"]["bookie-1"]
        self.assertFalse(got["resolved"])
        self.assertIn("bookie-1", got["why"])


class PortErrApartTest(LabCase):
    def test_refusal_does_not_hide_the_source_error_and_vice_versa(self):
        b = "192.0.2.11:3181"
        p = mock.patch.object(self.mod, "name_of", no_dns())
        p.start()
        self.addCleanup(p.stop)
        src = self.lab.sources["bookie ports"]
        src.publish({b: {"open": False, "err": None, "read_at": time.time(), "mono": time.monotonic()}}, ok=True)
        src.fn = lambda prev: (_ for _ in ()).throw(OSError("probe pool broken"))
        src.read_once()
        f = self.lab.reading()["bookies"]["192.0.2.11"]
        self.assertIsNone(f["reachable"])  # round 8: the kept probe after a failed read is not current
        self.assertIn("probe pool broken", f["reachable_err"])
        self.assertIn("probe pool broken", f["port_err"])
        self.assertEqual(f["port_read_at"], src.gen.value[b]["read_at"])  # still dated by its own probe


class AckForwardTest(OpsForwardTest):
    """Unresolved cleanup obligations can be acknowledged from the lab (ops POST /unresolved/ack)."""

    def test_ack_forwards_id_and_note(self):
        sent, got = self.call({"acknowledged": True, "id": "u-0123456789ab", "message": "acknowledged"},
                              {"id": "u-0123456789ab", "note": "checked by hand", "junk": 1}, "/unresolved/ack")
        self.assertEqual(sent, [{"id": "u-0123456789ab", "note": "checked by hand"}])
        self.assertTrue(got["acknowledged"])

    def test_route_is_a_change(self):
        self.assertIn("/api/unresolved/ack", self.mod.CHANGES)
