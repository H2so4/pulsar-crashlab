"""Regression tests for the observer fixes of audit round 5: integer counter deltas (C13), bookie
facts from their own generations (C18), TCP probe outcomes (C17), bundle-mapping provenance
(C19), Docker identity aged by its inspection inside the versions generation (C20), backlog
precision (C21), the lab's HTTP boundary, redirects, and fault-instance pass-through (C15/C16)."""

import errno
import http.client
import json
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from unittest import mock

from pulsarlab import logic
from pulsarlab.logic import Names
from tests.test_obs4 import BOUNDS, BROKER, RANGES, LabCase

CID = "cd" * 32


# ---- #2 (C13): exact integer counts beside display rates ------------------------------------------


class CounterDeltaTest(LabCase):
    def test_counts_are_exact_over_many_long_ticks(self):  # the reproduction: 300 acks over 300 x 1.006 s
        last, total = dict(self.lab.life), 0
        for _ in range(300):
            self.lab.life["acked"] += 1
            point, last = self.lab.rates(last, 1.006)
            total += point["counts"]["acked"]
            self.assertIs(type(point["counts"]["acked"]), int)
        self.assertEqual(total, 300)

    def test_a_dense_tick_keeps_its_count(self):  # 16000 acks over 1.00049 s
        last = dict(self.lab.life)
        self.lab.life["acked"] += 16000
        point, _ = self.lab.rates(last, 1.00049)
        self.assertEqual(point["counts"]["acked"], 16000)
        # C31 (round 9): counts also carry unclassified, a count with no rate
        self.assertEqual(set(point["counts"]), {*self.mod.SERIES_KEYS, *self.mod.COUNT_ONLY_KEYS})

    def test_one_error_over_a_long_tick_is_not_a_zero_rate(self):  # one error over 201 s
        last = dict(self.lab.life)
        self.lab.life["errors"] += 1
        point, _ = self.lab.rates(last, 201.0)
        self.assertGreater(point["errors"], 0)
        self.assertEqual(point["counts"]["errors"], 1)

    def test_a_counter_going_back_has_no_counts(self):
        last = {**self.lab.life, "acked": 5}
        point, _ = self.lab.rates(last, 1.0)
        self.assertIsNone(point["acked"])
        self.assertEqual(point["counts"], dict.fromkeys((*self.mod.SERIES_KEYS, *self.mod.COUNT_ONLY_KEYS)))
        self.assertIsNone(point["anomalies_lower_bound"])  # coverage unknown (C31)
        self.assertIn("gap", point)

    def test_rate_rounding_never_zeroes(self):
        self.assertEqual(logic.rate_of(0, 5), 0.0)
        self.assertGreater(logic.rate_of(1, 1e6), 0)
        self.assertGreater(logic.counter_rate({"total": 1, "start": 1, "mono": 0}, {"total": 2, "start": 1, "mono": 40}), 0)


# ---- #11 (C17): a TCP probe that failed is not a closed port -----------------------------------------


class PortProbeTest(unittest.TestCase):
    def probe(self, exc):
        def connect(addr):
            raise exc
        return logic.port_probe(connect, ("192.0.2.7", 3181))

    def test_only_refused_is_closed(self):
        self.assertEqual(self.probe(ConnectionRefusedError(errno.ECONNREFUSED, "refused"))["open"], False)
        self.assertIsNone(self.probe(ConnectionRefusedError())["err"])
        for exc in (socket.timeout("timed out"), socket.gaierror("no such host"),
                    OSError(errno.EHOSTUNREACH, "no route to host")):
            got = self.probe(exc)
            self.assertIsNone(got["open"], exc)
            self.assertTrue(got["err"], exc)

    def test_connected_is_open_with_its_times(self):
        t0, m0 = time.time(), time.monotonic()
        got = logic.port_probe(lambda a: mock.MagicMock(), ("192.0.2.7", 3181))
        self.assertEqual((got["open"], got["err"]), (True, None))
        self.assertGreaterEqual(got["read_at"], t0)
        self.assertGreaterEqual(got["mono"], m0)

    def test_a_real_refusal(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()  # nothing listens there now
        got = logic.port_probe(lambda a: socket.create_connection(a, 0.5), ("127.0.0.1", port))
        self.assertEqual(got["open"], False)

    def test_bad_id_is_unknown(self):
        from tests.test_convo import load_lab
        got = load_lab().Lab.port_open("bookie-1:notaport")
        self.assertIsNone(got["open"])
        self.assertIn("bad bookie id", got["err"])

    def test_a_stale_probe_is_not_current(self):
        pr = {"open": True, "err": None, "read_at": 1.0, "mono": 10.0}
        f = logic.bookie_facts(["b:3181"], [], {"b:3181": pr}, now_mono=20.0, max_age=3.0)["b:3181"]
        self.assertIsNone(f["reachable"])
        self.assertIn("10.0s old", f["reachable_err"])
        self.assertEqual((f["port_read_at"], f["port_age_s"]), (1.0, 10.0))


# ---- #5 (C18): bookie facts from the reading's own registry and port generations -------------------


class BookieFactsProvenanceTest(LabCase):
    def setUp(self):
        super().setUp()
        self.names = Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                           reverse=lambda ip: (_ for _ in ()).throw(OSError("no PTR")))
        p = mock.patch.object(self.mod, "name_of", self.names)
        p.start()
        self.addCleanup(p.stop)

    def test_reading_never_uses_the_admin_copy(self):  # the reproduction
        b = "192.0.2.11:3181"
        # an earlier admin pass copied "registered and answering"
        self.lab.cluster = {"partitions": [], "broker_names": {},
                            "bookie_facts": {"192.0.2.11": {"registered": True, "reachable": True, "id": b}}}
        reg = self.lab.sources["bookie registry"].publish([], ok=True)  # newer: not registered
        ports = self.lab.sources["bookie ports"].publish(
            {b: {"open": False, "err": None, "read_at": time.time(), "mono": time.monotonic()}}, ok=True)
        f = self.lab.reading()["bookies"]["192.0.2.11"]
        self.assertEqual((f["registered"], f["reachable"], f["id"]), (False, False, b))
        self.assertEqual((f["rw_read_at"], f["rw_err"]), (reg.read_at, None))
        self.assertEqual(f["port_read_at"], ports.value[b]["read_at"])
        self.assertIsNone(f["port_err"])
        self.assertEqual(self.lab.reading()["bookie_names"], {"192.0.2.11": b})

    def test_a_failed_registry_read_carries_its_error(self):
        b = "192.0.2.11:3181"
        self.lab.sources["bookie registry"].publish([b], ok=True)
        src = self.lab.sources["bookie registry"]
        src.fn = lambda prev: (_ for _ in ()).throw(OSError("registry down"))
        src.read_once()
        f = self.lab.reading()["bookies"]["192.0.2.11"]
        self.assertIsNone(f["registered"])  # round 8: a failed latest read leaves membership unknown
        self.assertIn("registry down", f["rw_err"])

    def test_a_timed_out_probe_is_unknown_with_its_error(self):
        b = "192.0.2.11:3181"
        self.lab.sources["bookie ports"].publish(
            {b: {"open": None, "err": "timeout: timed out", "read_at": time.time(), "mono": time.monotonic()}}, ok=True)
        shown, facts = self.lab.bookie_view()
        self.assertEqual(shown, [b])  # unknown is drawn, never dropped as if gone
        f = facts["192.0.2.11"]
        self.assertIsNone(f["reachable"])
        self.assertIn("timed out", f["reachable_err"])
        self.assertIsNone(f["port_err"])  # round 7: the port source's own error only; it read fine


# ---- #9 (C19): a partition's bundle mapping carries its own provenance ------------------------------


class BundleMappingTest(LabCase):
    def setUp(self):
        super().setUp()
        self.names = Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                           reverse=lambda ip: "pulsar-crashlab-broker-1.pulsar-crashlab_default")
        self.ranges_error = None
        self.lookup = {0: RANGES[0], 1: RANGES[1]}

        def adm(path, timeout=2.0):
            if path.startswith("brokers/"):
                return [BROKER]
            if path.endswith("/bundles"):
                if self.ranges_error:
                    raise OSError(self.ranges_error)
                return BOUNDS
            if path.endswith("/partitions"):
                return {"partitions": 2}
            raise AssertionError(path)

        def get(path, text=False, timeout=2.0):
            n = int(path.split("-partition-")[1].split("/")[0])
            got = self.lookup[n]
            if isinstance(got, Exception):
                raise got
            return got

        def metrics(_id):
            parts = {n: {"rate_in": 1.0, "rate_out": 1.0, "publishers": 1, "backlog": 3, "consumers": 1,
                         "unacked": 0, "blocked": False, "missing": [], "invalid": []} for n in range(2)}
            return {"parts": parts, "read_at": time.time(), "mono": time.monotonic(), "error": None,
                    "process_start": 1000.0}

        def snapshot(_id):
            return {"consumers": {n: [{"name": "consumer-1"}] for n in range(2)}, "read_at": time.time(),
                    "mono": time.monotonic(), "generated_after": None, "error": None}
        self.precise = (True, None)
        lab = self.lab
        for p in (mock.patch.object(self.mod, "name_of", self.names),
                  mock.patch.object(lab, "adm", side_effect=adm),
                  mock.patch.object(lab, "get", side_effect=get),
                  mock.patch.object(lab, "bookie_view", return_value=([], {})),
                  mock.patch.object(lab, "owned_by_read", return_value={
                      "owned": set(RANGES), "error": None, "read_at": time.time(), "mono": time.monotonic()}),
                  mock.patch.object(lab, "broker_metrics", side_effect=metrics),
                  mock.patch.object(lab, "broker_snapshot", side_effect=snapshot),
                  mock.patch.object(lab, "read_runtime", side_effect=lambda bid: runtime(self.precise))):
            p.start()
            self.addCleanup(p.stop)

    def observe(self):
        self.lab.sources["admin"].read_once()
        return self.lab.cluster

    def test_confirmed_mapping_is_current(self):
        p = self.observe()["partitions"][0]
        self.assertEqual((p["state"], p["owner"], p["bundle_err"]), ("owned", "broker-1", None))
        self.assertGreaterEqual(p["bundle_read_at"], p["bundle_lookup_at"])

    def test_failed_lookup_makes_ownership_unknown(self):  # the reproduction
        self.observe()
        self.lab.obs_tick = 0  # the next pass refreshes the mapping
        self.lookup[0] = OSError("lookup timed out")
        c = self.observe()
        p = c["partitions"][0]
        self.assertEqual((p["state"], p["owner"], p["last_owner"]), ("unknown", None, "broker-1"))
        self.assertIn("lookup timed out", p["bundle_err"])
        self.assertEqual(p["bundle"], RANGES[0])  # shown as the last mapping, not as evidence
        self.assertEqual(c["partitions"][1]["state"], "owned")
        r = self.lab.reading()["partitions"][0]
        self.assertEqual((r["owner"], r["bundle_err"]), (None, p["bundle_err"]))
        w = self.lab.where(0)
        self.assertIsNone(w["owner"])

    def test_claim_err_per_partition(self):  # round 7, C26: runs reads claim_read_at and claim_err
        r = self.lab.reading() if self.observe() else None
        p = r["partitions"][0]
        self.assertIsNone(p["claim_err"])
        self.assertIsNotNone(p["claim_read_at"])
        self.assertIsNone(self.lab.where(0)["claim_err"])
        with mock.patch.object(self.lab, "owned_by_read", return_value={
                "owned": None, "error": "OSError: timed out", "read_at": None, "mono": None}):
            c = self.observe()
        p = c["partitions"][0]
        self.assertIn("timed out", p["claim_err"])
        self.assertIsNone(p["claim_read_at"])
        self.assertIn("timed out", self.lab.reading()["partitions"][0]["claim_err"])

    def test_a_failed_lookup_is_retried_next_pass(self):
        self.observe()
        self.lab.obs_tick = 0
        self.lookup[0] = OSError("lookup timed out")
        self.observe()
        self.lookup[0] = RANGES[0]
        self.assertEqual(self.observe()["partitions"][0]["bundle_err"], None)

    def test_unread_ranges_do_not_confirm_a_mapping(self):
        self.observe()
        self.ranges_error = "admin down"
        p = self.observe()["partitions"][0]
        self.assertEqual(p["state"], "unknown")
        self.assertIn("bundles were not read in this pass", p["bundle_err"])

    def test_bundle_of_a_split_bundle(self):
        self.lab.part_bundle, self.lab.part_bundle_at, self.lab.part_bundle_err = {0: "a_b"}, {0: 1.0}, {0: None}
        got = self.lab.bundle_of(0, {"a_c", "c_b"}, 5.0, None)
        self.assertIn("no longer one of", got["bundle_err"])
        self.assertEqual(got["bundle_read_at"], 1.0)
        got = self.lab.bundle_of(0, {"a_b"}, 5.0, None)
        self.assertEqual((got["bundle_err"], got["bundle_read_at"], got["bundle_lookup_at"]), (None, 5.0, 1.0))

    # ---- #17 (C21): backlog precision ---------------------------------------------------------

    def test_backlog_precision_known_true(self):
        c = self.observe()
        self.assertIs(c["backlog_precise"], True)
        self.assertIs(c["partitions"][0]["backlog_precise"], True)
        self.assertIs(c["backlog_precision"]["broker-1"]["precise"], True)
        self.assertIs(self.lab.reading()["backlog_precise"], True)

    def test_backlog_estimate_and_unknown(self):
        self.precise = (False, None)
        self.assertIs(self.observe()["backlog_precise"], False)
        self.lab.precise_seen.clear()
        self.precise = (None, "its backlog setting could not be read (boom)")
        c = self.observe()
        self.assertIsNone(c["backlog_precise"])
        self.assertIn("boom", c["backlog_precision"]["broker-1"]["error"])

    def test_precision_is_read_once_per_process(self):
        calls = []
        self.lab.read_runtime.side_effect = lambda bid: calls.append(bid) or runtime((True, None))
        self.observe()
        self.observe()
        self.assertEqual(len(calls), 1)
        with mock.patch.object(self.lab, "broker_metrics", side_effect=lambda _id: {
                "parts": {}, "read_at": time.time(), "mono": time.monotonic(), "error": None, "process_start": 2000.0}):
            self.observe()  # a restarted broker: its setting is read again
        self.assertEqual(len(calls), 2)


def runtime(precise: tuple, session: dict | None = None) -> dict:
    """A Lab.read_runtime result: the (precise, error) pair and a session timeout reading."""
    return {"precise": precise[0], "error": precise[1], "read_at": time.time(),
            "session": session or {"seconds": 30, "key": "metadataStoreSessionTimeoutMillis", "err": None}}


class BacklogPreciseLogicTest(unittest.TestCase):
    def test_cases(self):
        parts = [{"backlog": 1, "stats_from": "broker-1"}, {"backlog": 2, "stats_from": "broker-2"}]
        self.assertIs(logic.backlog_precise(parts, {"broker-1": True, "broker-2": True}), True)
        self.assertIs(logic.backlog_precise(parts, {"broker-1": True, "broker-2": False}), False)
        self.assertIsNone(logic.backlog_precise(parts, {"broker-1": True}))
        kept = [{"backlog": 1, "stats_from": None}]  # a backlog kept from an earlier pass
        self.assertIsNone(logic.backlog_precise(kept, {"broker-1": True}))
        self.assertIsNone(logic.backlog_precise([{"backlog": None, "stats_from": "broker-1"}], {"broker-1": True}))


# ---- #13 (C20): Docker identity is aged by its inspection, inside the versions generation ----------


def ctr(inspect_age=1.0):
    return {"name": "pulsar-crashlab-broker-1", "status": "running", "ips": ["192.0.2.1"], "id": CID,
            **({} if inspect_age is None else {"inspect_age_s": inspect_age})}


class DockerAgeTest(LabCase):
    DNS = "pulsar-crashlab-broker-1.pulsar-crashlab_default"

    def test_an_old_inspection_in_a_new_reply_is_refused(self):  # the reproduction
        got = logic.docker_identity(self.DNS, "192.0.2.1", [ctr(500.0)], 0.0, 30.0, "broker")
        self.assertFalse(got["resolved"])
        self.assertIn("inspected 500s ago", got["why"])

    def test_missing_inspection_age_is_unknown_not_fresh(self):
        got = logic.docker_identity(self.DNS, "192.0.2.1", [ctr(None)], 0.0, 30.0, "broker")
        self.assertFalse(got["resolved"])
        self.assertIn("did not say how old", got["why"])

    def test_age_adds_the_time_since_the_reply(self):
        got = logic.docker_identity(self.DNS, "192.0.2.1", [ctr(20.0)], 11.0, 30.0, "broker")
        self.assertFalse(got["resolved"])
        self.assertEqual(got["inspect_age_s"], 31.0)

    def test_docker_identity_is_part_of_the_versions_generation(self):
        reply = {"containers": [{**ctr(2.0), "lib": None}], "engine": "27", "read_at": 5.0}
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod, "http_json", return_value=reply), \
                mock.patch.object(self.mod, "http_text", side_effect=OSError("no")), \
                mock.patch.object(self.mod, "zk_word", side_effect=OSError("no")):
            g = self.lab.sources["versions"].read_once()
        self.assertEqual(g.value["docker"]["containers"][0]["inspect_age_s"], 2.0)
        self.assertIs(self.lab.docker_seen, g.value["docker"])
        self.assertNotIn("docker", self.lab.meta()["versions"])
        # a failed ops read keeps the previous identities, with their own receipt time and the error
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod, "http_json", side_effect=OSError("ops down")), \
                mock.patch.object(self.mod, "http_text", side_effect=OSError("no")), \
                mock.patch.object(self.mod, "zk_word", side_effect=OSError("no")):
            g2 = self.lab.sources["versions"].read_once()
        self.assertEqual(g2.value["docker"]["mono"], g.value["docker"]["mono"])
        self.assertIn("ops down", g2.value["docker_err"])


# ---- C15 / C16 pass-through ------------------------------------------------------------------------


class PassThroughTest(LabCase):
    def test_expect_id_reaches_ops(self):
        sent = []

        class Resp(BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def opener(req, timeout=None):
            sent.append(json.loads(req.data))
            return Resp(b'{"message": "ok", "fault": {"label": "broker-1", "instance": "i1:3", "container_id": "x"}}')
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=opener):
            got = self.lab.ops_call({"what": "broker", "n": 1, "kind": "stop", "expect_id": CID, "junk": 1}, "/fault")
        self.assertEqual(sent, [{"what": "broker", "n": 1, "kind": "stop", "expect_id": CID}])
        self.assertEqual(got["fault"]["instance"], "i1:3")

    def test_instance_passes_through_faults_and_process_down(self):
        f = {"label": "zk1", "kind": "stop", "phase": "active", "verified_at": 99.0, "instance": "i1:7",
             "container_id": CID}
        reply = {"faults": [f], "history": [{"label": "zk2", "ended": "expired", "instance": "i1:6"}], "read_at": 100.0}
        src = self.lab.sources["faults"] = self.mod.Source("faults", 1, 4, self.lab.read_faults, "f", lock=self.lab.lock)
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod, "http_json", return_value=reply):
            src.read_once()
        r = self.lab.reading()
        self.assertEqual(r["faults"][0]["instance"], "i1:7")
        self.assertEqual(r["faults"][0]["container_id"], CID)
        self.assertEqual(self.lab.fault_history[0]["instance"], "i1:6")
        pd = logic.process_down([f], 100.0, 0.5)
        self.assertEqual(pd["zk1"]["instance"], "i1:7")


# ---- #18: the lab's HTTP boundary, and redirects ---------------------------------------------------


class HttpBoundaryTest(LabCase):
    def setUp(self):
        super().setUp()
        self.mod.LAB = self.lab
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), self.mod.Handler)
        self.srv.daemon_threads = True
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def request(self, method, path, body=b"", headers=None):
        c = http.client.HTTPConnection("127.0.0.1", self.srv.server_address[1], timeout=10)
        c.putrequest(method, path)
        h = {"Host": "127.0.0.1", **({"Content-Length": str(len(body))} if method == "POST" else {}), **(headers or {})}
        for k, v in h.items():
            c.putheader(k, v)
        c.endheaders()
        if body:
            c.send(body)
        r = c.getresponse()
        got = r.status, json.loads(r.read() or b"null")
        c.close()
        return got

    def test_deep_nesting_is_a_400_not_a_crash(self):  # the reproduction
        code, got = self.request("POST", "/api/trace", b"[" * 50000 + b"]" * 50000)
        self.assertEqual(code, 400)
        code, got = self.request("POST", "/api/trace", b'{"a":' * 20 + b"1" + b"}" * 20)
        self.assertEqual(code, 400)
        self.assertIn("nests deeper", got["error"])

    def test_bad_lengths_are_400(self):
        for length in ("-1", "abc", "1e3", str(10 ** 7), "9" * 30):
            code, got = self.request("POST", "/api/trace", headers={"Content-Length": length})
            self.assertEqual(code, 400, length)
            self.assertIn("Content-Length", got["error"])

    def test_non_objects_and_duplicates_are_refused(self):
        for body in (b"[1]", b'"x"', b"3", b'{"a": 1, "a": 2}', b'{"a": NaN}', b"\xff"):
            code, got = self.request("POST", "/api/trace", body)
            self.assertEqual(code, 400, body)

    def test_query_errors_are_400(self):
        for path in ("/api/state?after=x", "/api/state?after=--5", "/api/state?after=" + "9" * 5000,
                     "/api/records?limit=abc", "/api/records?limit=0"):
            code, got = self.request("GET", path)
            self.assertEqual(code, 400, path)
        self.assertEqual(self.request("GET", "/api/state?after=0")[0], 200)

    def test_a_stalled_body_is_dropped(self):
        with mock.patch.object(self.mod.Handler, "timeout", 0.5):
            c = http.client.HTTPConnection("127.0.0.1", self.srv.server_address[1], timeout=10)
            c.putrequest("POST", "/api/trace")
            c.putheader("Host", "127.0.0.1")
            c.putheader("Content-Length", "100")
            c.endheaders()
            c.send(b"{")
            t0 = time.monotonic()
            r = c.getresponse()
            self.assertEqual(r.status, 408)
            self.assertLess(time.monotonic() - t0, 5)
            c.close()

    def test_handler_bounds_are_set(self):
        self.assertEqual(self.mod.Handler.timeout, self.mod.REQUEST_TIMEOUT_S)
        self.assertEqual(self.mod.query_int("after=7", "after", 0, 0, 10), 7)
        with self.assertRaises(ValueError):
            self.mod.query_int("after=11", "after", 0, 0, 10)


class _Redirector(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        self.send_response(307)
        self.send_header("Location", "http://192.0.2.99:8080/lookup/v2/topic/persistent/x")
        self.send_header("Content-Length", "0")
        self.end_headers()

    do_PUT = do_POST = do_GET


class RedirectTest(LabCase):
    def setUp(self):
        super().setUp()
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), _Redirector)
        self.srv.daemon_threads = True
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"

    def test_observer_reads_never_follow_redirects(self):
        for fn in (self.mod.http_json, self.mod.http_text):
            with self.assertRaisesRegex(RuntimeError, "redirected to http://192.0.2.99"):
                fn(f"{self.url}/admin/v2/x", timeout=5)
        with self.assertRaisesRegex(RuntimeError, "redirected"):
            self.lab.broker_get(self.url.removeprefix("http://"), "metrics/", text=True)

    def test_admin_and_ops_calls_never_follow_redirects(self):
        from pulsarlab.admin import Admin
        with self.assertRaisesRegex(RuntimeError, "307"):
            Admin(self.url).call("GET", "persistent/lab/demo/orders/partitions")
        with mock.patch.object(self.mod, "OPS_URL", self.url):
            with self.assertRaises(RuntimeError):
                self.lab.ops_call({"op": "stop", "what": "broker", "n": 1})


if __name__ == "__main__":
    unittest.main()


class PartitionQuorumTest(LabCase):
    def test_reading_partitions_carry_their_ledgers_quorum(self):
        q = {"ledger": 7, "E": 3, "Qw": 2, "Qa": 2, "read_at": 5.0, "error": None}
        self.lab.cluster = {"partitions": [{"n": 0, "quorum": q}], "broker_names": {}}
        self.assertEqual(self.lab.reading()["partitions"][0]["quorum"], {**q, "read_age_s": None})  # C54: no read_mono
