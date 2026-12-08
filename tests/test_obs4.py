"""Regression tests for the observer fixes of audit round 3 (inventory, evidence times, names,
strict replies, ledger catalog fairness, client handles, monotonic timing)."""

import base64
import json
import sys
import threading
import time
import unittest
import urllib.error
from io import BytesIO
from pathlib import Path
from unittest import mock

from pulsarlab import logic
from pulsarlab.logic import Names, ZkReplyError
from tests.test_convo import FAKE, FakeClient, FakeConsumer, FakeMsg, load_lab

BROKER = "192.0.2.1:8080"
BOUNDS = {"boundaries": ["0x00000000", "0x80000000", "0xffffffff"], "numBundles": 2}
RANGES = ["0x00000000_0x80000000", "0x80000000_0xffffffff"]
REAL_PULSAR = "pulsar" in sys.modules and sys.modules["pulsar"] is not FAKE


def fixture_text(name):
    return (Path(__file__).parent / "fixtures" / name).read_text()


@unittest.skipIf(REAL_PULSAR, "a real pulsar client is loaded")
class LabCase(unittest.TestCase):
    def setUp(self):
        self.mod = load_lab()
        self.lab = self.mod.Lab()


# ---- 1. inventory (contract C5) ---------------------------------------------------------------


class InventoryTest(LabCase):
    """Audit 3 #1, #11: totals and empty-state claims need a complete partition inventory."""

    def setUp(self):
        super().setUp()
        self.count_error = None
        self.names = Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                           reverse=lambda ip: "pulsar-crashlab-broker-1.pulsar-crashlab_default")

        def adm(path, timeout=2.0):
            if path.startswith("brokers/"):
                return [BROKER]
            if path.endswith("/bundles"):
                return BOUNDS
            if path.endswith("/partitions"):
                if self.count_error:
                    raise OSError(self.count_error)
                return {"partitions": 2}
            raise AssertionError(path)

        def metrics(_id):
            parts = {n: {"rate_in": 1.0, "rate_out": 1.0, "publishers": 1, "backlog": 0, "consumers": 1,
                         "unacked": 0, "blocked": False, "missing": [], "invalid": []} for n in range(2)}
            return {"parts": parts, "read_at": time.time(), "mono": time.monotonic(), "error": None}

        def snapshot(_id):
            return {"consumers": {n: [{"name": "consumer-1"}] for n in range(2)}, "read_at": time.time(),
                    "mono": time.monotonic(), "generated_after": None, "error": None}

        def bundles(count, ranges):
            self.lab.part_bundle = {n: RANGES[n % 2] for n in range(count)}
            self.lab.part_bundle_at = dict.fromkeys(range(count), time.time())
        lab = self.lab
        self.patches = [mock.patch.object(self.mod, "name_of", self.names),
                        mock.patch.object(lab, "adm", side_effect=adm),
                        mock.patch.object(lab, "bookie_view", return_value=([], {})),
                        mock.patch.object(lab, "owned_by_read", return_value={
                            "owned": set(RANGES), "error": None, "read_at": time.time(), "mono": time.monotonic()}),
                        mock.patch.object(lab, "refresh_bundles", side_effect=bundles),
                        mock.patch.object(lab, "broker_metrics", side_effect=metrics),
                        mock.patch.object(lab, "broker_snapshot", side_effect=snapshot)]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def observe(self):
        self.lab.sources["admin"].read_once()
        return self.lab.cluster

    def consumer(self):
        c = self.mod.ConsumerApp(self.lab, 1)
        self.lab.apps.append(c)
        self.addCleanup(self.lab.apps.clear)
        return next(x for x in self.lab.clients_view() if x["name"] == "consumer-1")

    def test_startup_is_unread_not_empty(self):
        c = self.lab.cluster
        self.assertIsNone(c["bundles"])
        self.assertEqual(c["inventory"]["partitions_known"], False)
        self.assertIsNone(self.mod.total_backlog(c["partitions"], c["inventory"]))
        self.assertEqual(self.lab.reading()["inventory"]["partitions_known"], False)

    def test_complete_inventory_gives_a_total(self):
        c = self.observe()
        self.assertEqual(c["inventory"]["partitions_known"], True)
        self.assertEqual(c["inventory"]["count"], 2)
        self.assertIsNotNone(c["inventory"]["read_at"])
        self.assertEqual(self.mod.total_backlog(c["partitions"], c["inventory"]), 0)
        self.assertEqual(self.consumer()["assigned"], [0, 1])
        self.assertEqual(self.lab.reading()["inventory"]["count"], 2)

    def test_failed_count_keeps_the_list_but_no_total(self):  # the reproduction
        first = self.observe()
        self.count_error = "timed out"
        c = self.observe()
        self.assertEqual(len(c["partitions"]), 2)  # still drawn
        inv = c["inventory"]
        self.assertEqual((inv["partitions_known"], inv["count"]), (False, None))
        self.assertIn("timed out", inv["error"])
        self.assertEqual(inv["read_at"], first["inventory"]["read_at"])  # its last success
        self.assertIsNone(self.mod.total_backlog(c["partitions"], inv))
        self.assertIsNone(self.consumer()["assigned"])  # a partial list never says "none"

    def test_admin_failure_frame_has_no_inventory(self):
        self.observe()
        with mock.patch.object(self.lab, "snapshot_cluster", side_effect=ValueError("broker list")):
            g = self.lab.sources["admin"].read_once()
        self.assertIn("broker list", g.err)
        inv = self.lab.cluster["inventory"]
        self.assertEqual((inv["partitions_known"], inv["count"]), (False, None))
        self.assertIn("admin pass failed", inv["error"])

    def test_never_read_bundles_stay_null(self):
        with mock.patch.object(self.lab, "adm", side_effect=lambda p, timeout=2.0: (
                [BROKER] if p.startswith("brokers/") else (_ for _ in ()).throw(OSError("refused")))):
            c = self.observe()
        self.assertIsNone(c["bundles"])
        self.assertIn("refused", c["readings"]["bundle_ranges"]["error"])


# ---- 2. process_down evidence age (contract C6) -------------------------------------------------


class ProcessDownAgeTest(LabCase):
    """Audit 3 #2: repackaging old evidence in a new frame never makes it younger."""

    FAULT = {"label": "zk2", "kind": "stop", "phase": "active", "verified_at": 990.0, "check": None}

    def test_age_is_recomputed_at_every_frame(self):  # the reproduction
        mono = 5000.0
        down = logic.process_down([self.FAULT], 1000.0, 0.0, now_mono=mono)["zk2"]  # read back 10 s ago
        self.assertEqual((down["age_s"], down["read_back_mono"]), (10.0, 4990.0))
        member = {"name": "zk2", "reachable": False, "serving": None, "state": "unreachable", "process_down": down}
        self.lab.sources["zookeeper"].publish({"members": [member], "quorum": None}, ok=True)
        with mock.patch.object(self.mod.time, "monotonic", return_value=mono):
            now = self.lab.zk_view()["members"][0]["process_down"]
        self.assertEqual((now["read_back_mono_age_s"], now["current"]), (10.0, True))
        with mock.patch.object(self.mod.time, "monotonic", return_value=mono + 60):  # collector stalled 60 s
            later = self.lab.zk_view()["members"][0]["process_down"]
            frame_zk = self.lab.internals_view()["zk_members"][0]["process_down"]
            run_zk = self.lab.reading()["zk"]["members"][0]["process_down"]
        self.assertEqual((later["read_back_mono_age_s"], later["current"]), (70.0, False))
        self.assertEqual(frame_zk["read_back_mono_age_s"], 70.0)
        self.assertEqual(run_zk["read_back_mono_age_s"], 70.0)
        self.assertNotIn("read_back_mono_age_s", member["process_down"])  # the reading itself is untouched

    def test_unknown_monotonic_time_has_no_age(self):
        got = logic.evidence_age({"read_back_mono": None, "max_age_s": 25.0}, 10.0)
        self.assertEqual((got["read_back_mono_age_s"], got["current"]), (None, False))
        self.assertIsNone(logic.evidence_age(None, 1.0))

    def test_age_is_not_rounded(self):
        down = logic.process_down([self.FAULT], 990.04, 0.0)["zk2"]
        self.assertAlmostEqual(down["age_s"], 0.04)


# ---- 3. ledger evidence (contracts C1, C2, C3) --------------------------------------------------


def ledger_md(lid, state, ml="lab/demo/persistent/orders-partition-0"):
    base = json.loads((Path(__file__).parent / "fixtures" / "ledger_metadata.json").read_text())["15610"]
    cm = {"pulsar/managed-ledger": base64.b64encode(ml.encode()).decode()} if ml else {}
    return {**base, "ledgerId": lid, "state": state, "customMetadata": cm}


class LedgerEvidenceTest(LabCase):
    def setUp(self):
        super().setUp()
        self.lab.cluster = {"partitions": [{"n": 0}], "bookie_ids": []}
        self.mds = {3: ledger_md(3, "CLOSED"), 4: ledger_md(4, "OPEN")}
        self.fail = set()
        self.clock = [1000.0]

        def meta(lid):
            self.clock[0] += 1.0  # each read takes a second of wall time
            if lid in self.fail:
                return None, "TimeoutError: timed out"
            return self.mds[lid], None
        self.patches = [mock.patch.object(self.lab, "ledger_metadata", side_effect=meta),
                        mock.patch.object(self.mod, "http_json", side_effect=lambda *a, **k: {str(i): None for i in self.mds}),
                        mock.patch.object(self.mod.time, "time", side_effect=lambda: self.clock[0])]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def test_failed_reread_never_names_the_current_ledger(self):  # audit 3 #4: the reproduction
        got = self.lab.read_ledgers(None)
        self.assertEqual(got["detail"][0]["current_ledger"], 4)
        first = got["summary"][0]
        self.fail.add(4)
        got = self.lab.read_ledgers(None)
        d, s = got["detail"][0], got["summary"][0]
        self.assertIsNone(d["current_ledger"])
        self.assertEqual(d["current_ledger_why"], "metadata of ledger 4 not re-read: TimeoutError: timed out")
        # kept as history: the older reading with its own times and the error
        self.assertEqual((s["ledger"], s["ledger_state"], s["ledger_read_at"]), (4, "OPEN", first["ledger_read_at"]))
        self.assertIn("not re-read", s["ledger_error"])
        self.assertIsNone(s["current_ledger"])
        self.fail.clear()
        self.assertEqual(self.lab.read_ledgers(None)["detail"][0]["current_ledger"], 4)  # read again: current

    def test_read_times_are_start_and_completion(self):  # audit 3 #6
        got = self.lab.read_ledgers(None)
        s = got["summary"][0]
        self.assertLess(s["ledger_read_started"], s["ledger_read_at"])  # completion, not the request start
        newest = got["detail"][0]["ledgers"][-1]
        self.assertEqual((newest["read_started"], newest["read_at"]), (s["ledger_read_started"], s["ledger_read_at"]))

    def test_partition_ledgers_unit(self):
        v = {"id": 7, "state": "OPEN", "segments": [], "read_at": 5.0, "error": "metadata not re-read: x",
             "reread_error": "x"}
        c = logic.partition_ledgers([v], [])
        self.assertIsNone(c["current_ledger"])
        self.assertEqual(c["current_ledger_why"], "metadata of ledger 7 not re-read: x")
        self.assertEqual(logic.partition_ledgers([{**v, "error": None, "reread_error": None}], [])["current_ledger"], 7)


class SourceTimesTest(LabCase):
    """Contract C1 and audit 3 #6: exact completion times; ages are not rounded."""

    def test_read_at_is_the_exact_completion(self):
        src = self.mod.Source("x", 1, 3, lambda prev: 1, "x")
        self.assertIsNone(src.view(time.time())["read_at"])
        src.gen = src.gen._replace(read_at=99.98, ok_mono=time.monotonic() - 0.04)
        v = src.view(100.02)
        self.assertEqual(v["read_at"], 99.98)
        self.assertGreater(v["age"], 0.0)  # 0.04 s, never rounded to 0

    def test_freshness_is_exact(self):  # the reproduction: completion 99.98, sample 100.02
        self.assertAlmostEqual(logic.freshness(99.98, 100.02, 3)["age"], 0.04)

    def test_reading_has_claim_and_ledger_times(self):
        self.lab.cluster = {"partitions": [{"n": 0, "claim_read_at": 99.0, "ledger_read_at": 98.0,
                                            "ledger_read_started": 97.5}], "broker_ids": []}
        p = self.lab.reading()["partitions"][0]
        self.assertEqual((p["claim_read_at"], p["ledger_read_at"], p["ledger_read_started"]), (99.0, 98.0, 97.5))


# ---- 4. name provenance (contract C4) ------------------------------------------------------------


class BrokerResolvedTest(unittest.TestCase):
    """Audit 3 #10: only a current record naming a compose broker container identifies a broker."""

    def names(self, ptr, clock):
        def rev(ip):
            if ip not in ptr:
                raise OSError("no PTR")
            return ptr[ip]
        return Names(forward=lambda h: (_ for _ in ()).throw(OSError("NXDOMAIN")), reverse=rev,
                     clock=lambda: clock[0], ttl=15)

    def test_unresolved_ip_is_not_broker_3(self):  # the reproduction
        clock = [0.0]
        n = self.names({}, clock)
        got = n.resolved("192.0.2.3:8080", "broker")
        self.assertEqual(got["resolved"], False)
        self.assertIn("no PTR", got["why"])

    def test_current_record(self):
        clock = [0.0]
        ptr = {"192.0.2.9": "pulsar-crashlab-broker-3.pulsar-crashlab_default",
               "192.0.2.8": "pulsar-crashlab-broker-2-1.pulsar-crashlab_default",
               "192.0.2.7": "pulsar-crashlab-bookie-3.pulsar-crashlab_default",
               "192.0.2.6": "somehost-broker-3.example"}
        n = self.names(ptr, clock)
        n.refresh(["192.0.2.9:8080", "192.0.2.8:8080"])
        self.assertTrue(n.resolved("192.0.2.9:8080", "broker")["resolved"])
        self.assertTrue(n.resolved("192.0.2.8:8080", "broker")["resolved"])
        self.assertFalse(n.resolved("192.0.2.7:8080", "broker")["resolved"])  # a bookie
        self.assertFalse(n.resolved("192.0.2.6:8080", "broker")["resolved"])  # not this compose project

    def test_last_known_and_failed_latest_attempt_are_not_resolved(self):
        clock = [0.0]
        ptr = {"192.0.2.9": "pulsar-crashlab-broker-3.pulsar-crashlab_default"}
        n = self.names(ptr, clock)
        n.refresh(["192.0.2.9:8080"])
        del ptr["192.0.2.9"]
        clock[0] = 1.0
        n.refresh(["192.0.2.9:8080"])  # the latest attempt failed, within the ttl of the binding
        got = n.lookup("192.0.2.9:8080")
        self.assertEqual((got["name"], got["via"]), ("broker-3", "last known"))
        self.assertFalse(n.resolved("192.0.2.9:8080", "broker")["resolved"])

    def test_ambiguous_and_dns_ids(self):
        fwd = {"pulsar-crashlab-broker-1.pulsar-crashlab_default": "10.0.0.5",
               "pulsar-crashlab-broker-2.pulsar-crashlab_default": "10.0.0.5"}
        n = Names(forward=lambda h: fwd[h] if h in fwd else (_ for _ in ()).throw(OSError("NXDOMAIN")),
                  reverse=lambda ip: (_ for _ in ()).throw(OSError("no PTR")))
        n.refresh([f"{h}:8080" for h in fwd] + ["pulsar-crashlab-broker-9.pulsar-crashlab_default:8080"])
        self.assertFalse(n.resolved("10.0.0.5:8080", "broker")["resolved"])  # ambiguous
        self.assertTrue(n.resolved("pulsar-crashlab-broker-1.pulsar-crashlab_default:8080", "broker")["resolved"])
        self.assertFalse(n.resolved("pulsar-crashlab-broker-9.pulsar-crashlab_default:8080", "broker")["resolved"])
        self.assertFalse(n.resolved("pulsar-crashlab-broker-4.pulsar-crashlab_default:8080", "broker")["resolved"])


@unittest.skipIf(REAL_PULSAR, "a real pulsar client is loaded")
class ReadingResolvedTest(unittest.TestCase):
    def test_reading_carries_broker_resolved(self):
        mod = load_lab()
        lab = mod.Lab()
        def rev(ip):
            if ip != "192.0.2.1":
                raise OSError("no PTR")
            return "pulsar-crashlab-broker-1.pulsar-crashlab_default"
        n = Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")), reverse=rev)
        lab.cluster = {"partitions": [], "broker_ids": ["192.0.2.1:8080", "192.0.2.3:8080"],
                       "broker_names": {"broker-1": "192.0.2.1:8080", "192.0.2.3": "192.0.2.3:8080"}}
        lab.sources["versions"].publish({"docker": {"mono": time.monotonic(), "read_at": time.time(), "containers": [
            {"name": "pulsar-crashlab-broker-1", "status": "running", "ips": ["192.0.2.1"], "id": "c1" * 32,
             "inspect_age_s": 2.0}]}}, ok=True)
        with mock.patch.object(mod, "name_of", n):
            r = lab.reading()
        self.assertEqual(r["broker_resolved"], {"broker-1": True, "192.0.2.3": False})
        self.assertEqual(r["broker_identity"]["broker-1"], {"resolved": True, "container": "pulsar-crashlab-broker-1",
                                                            "container_id": "c1" * 32, "why": "",
                                                            "inspect_age_s": r["broker_identity"]["broker-1"]["inspect_age_s"]})
        self.assertGreaterEqual(r["broker_identity"]["broker-1"]["inspect_age_s"], 2.0)
        self.assertEqual(r["broker_ids"], {"broker-1": "192.0.2.1:8080", "192.0.2.3": "192.0.2.3:8080"})


# ---- 5. mismatched samples (contract C8) ----------------------------------------------------------


class MismatchedFieldsTest(LabCase):
    def test_meta_names_the_fields(self):  # audit 3 #13
        led = self.lab.ledger
        sid = self.lab.sampler.pick(time.time(), led.epoch, "c", 1)
        c = self.mod.ConsumerApp(self.lab, 1)
        c.consumer = FakeConsumer()
        c.handle(FakeMsg(json.dumps({"e": led.epoch, "k": "c", "s": 2, "t": time.time(), "sm": sid}).encode()))
        meta = self.lab.meta()
        self.assertEqual(meta["samples_mismatched"], 1)
        self.assertEqual(meta["samples_mismatched_fields"], {"epoch": 0, "key": 0, "seq": 1})


# ---- 6. strict inbound JSON ------------------------------------------------------------------------


class StrictJsonTest(LabCase):
    """Audit 3 #19."""

    def test_exponent_overflow_is_refused(self):
        for raw in ('{"x": 1e999}', '[-1e400]', '{"a": {"b": 2.5e308}}'):
            with self.assertRaisesRegex(ValueError, "out of range"):
                logic.loads_strict(raw)
        self.assertEqual(logic.loads_strict('{"x": 1e3, "y": 10}'), {"x": 1000.0, "y": 10})

    def test_message_timestamps(self):
        good = {"e": "e1", "k": "c", "s": 1, "t": 1000.5}
        self.assertEqual(self.mod.payload(json.dumps(good).encode()), good)
        for bad in (b'{"e": "e1", "k": "c", "s": 1, "t": NaN}', b'{"e": "e1", "k": "c", "s": 1, "t": Infinity}',
                    b'{"e": "e1", "k": "c", "s": 1, "t": 1e999}', b'{"e": "e1", "k": "c", "s": 1, "t": true}',
                    b'{"e": "e1", "k": "c", "s": 1, "t": "1000"}', b'{"e": "e1", "k": "c", "s": true, "t": 1}',
                    b'{"e": "e1", "k": "c", "s": 1, "t": 1, "m": false}', b'{"e": "e1", "k": "c", "s": 1, "t": 1, "sm": 5}',
                    b'\xff\xfe'):
            self.assertIsNone(self.mod.payload(bad), bad)

    def test_bad_timestamp_never_reaches_the_series(self):
        led = self.lab.ledger
        c = self.mod.ConsumerApp(self.lab, 1)
        c.consumer = FakeConsumer()
        c.handle(FakeMsg(b'{"e": "%s", "k": "c", "s": 1, "t": 1e999}' % led.epoch.encode()))
        # the bad timestamp never reaches e2e; the delivery itself was received and not checked
        # for anomalies (audit 9 sweep of C31): in recv and unclassified, never classified
        self.assertEqual((self.lab.e2e_lat, self.lab.life["recv"], self.lab.life["unclassified"]), ([], 1, 1))
        self.assertEqual((led.n["unclassified"], led.n["unreadable"], led.n["received"]), (1, 1, 0))
        point = self.mod.retainable({"t": 1.0, "e2e_p99": float("inf"), "x": [1.0, float("nan")]})
        self.assertEqual((point["e2e_p99"], point["x"], point["invalid"]), (None, [1.0, None], ["$.e2e_p99", "$.x[1]"]))
        self.mod.to_json(point)
        ok = {"t": 1.0, "e2e_p99": 3.0}
        self.assertIs(self.mod.retainable(ok), ok)

    def test_admin_reader_is_strict(self):
        from pulsarlab.admin import Admin

        class Resp(BytesIO):
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", return_value=Resp(b'{"partitions": 1e999}')):
            with self.assertRaises(ValueError):
                Admin("http://192.0.2.1:8080").call("GET", "x")
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", return_value=Resp(b'{"partitions": 4}')):
            self.assertEqual(Admin("http://192.0.2.1:8080").call("GET", "x"), {"partitions": 4})

    def test_ops_replies_are_strict(self):
        class Resp(BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False
        with mock.patch.object(self.mod, "OPS_URL", "http://192.0.2.5:9000"):
            for body in (b'{"message": "ok", "x": NaN}', b'[1]', b'{"msg": "ok"}', b'not json'):
                with mock.patch.object(self.mod.NO_REDIRECT, "open", return_value=Resp(body)):
                    with self.assertRaisesRegex(RuntimeError, "unknown"):
                        self.lab.ops_call({"op": "x"})
            err = urllib.error.HTTPError("http://192.0.2.5:9000/op", 502, "Bad Gateway", {}, BytesIO(b"<html>"))
            with mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=err):
                with self.assertRaisesRegex(RuntimeError, "not valid JSON"):
                    self.lab.ops_call({"op": "x"})
            with mock.patch.object(self.mod, "http_json", return_value={"entries": "x"}):
                code, got = self.lab.journal({})
            self.assertEqual((code, got["entries"]), (502, None))
            with mock.patch.object(self.mod, "http_json", return_value={"faults": [{"label": "x"}], "history": "x"}):
                with self.assertRaisesRegex(ValueError, "history"):
                    self.lab.read_faults(None)
            with mock.patch.object(self.mod, "http_json", return_value={"faults": None}):
                with self.assertRaises(ValueError):
                    self.lab.fault_commands(["x"], 0.0)
            with mock.patch.object(self.mod, "http_json", return_value={"containers": [{"name": "p-broker-1", "status": 5}]}):
                with self.assertRaises(ValueError):
                    self.lab.container_status("broker", 1)


# ---- 7, 8. semantic validation and numeric fields ---------------------------------------------------


class SemanticTest(LabCase):
    """Audit 3 #20, #21."""
    PREFIX = "persistent://lab/demo/orders-partition-"

    def stats(self, subs):
        return {"lab/demo": {"0x0_0x1": {"persistent": {f"{self.PREFIX}0": {"subscriptions": subs}}}}}

    def test_null_subscription_is_an_error(self):  # the reproduction
        with self.assertRaisesRegex(ValueError, "not an object"):
            logic.broker_stats_consumers(self.stats({"lab": None}), "lab/demo", self.PREFIX, "lab")
        self.assertEqual(logic.broker_stats_consumers(self.stats({}), "lab/demo", self.PREFIX, "lab"), {0: []})
        with self.assertRaises(ValueError):
            logic.broker_stats_consumers(self.stats({"lab": {"consumers": [None]}}), "lab/demo", self.PREFIX, "lab")

    def test_numeric_fields(self):
        cons = [{"consumerName": "consumer-1", "availablePermits": "<img src=x onerror=alert(1)>",
                 "unackedMessages": True, "blockedConsumerOnUnackedMsgs": "no"},
                {"consumerName": "consumer-2", "availablePermits": 5, "unackedMessages": 0,
                 "blockedConsumerOnUnackedMsgs": False}]
        bad, good = logic.broker_stats_consumers(self.stats({"lab": {"consumers": cons}}), "lab/demo", self.PREFIX,
                                                 "lab")[0]
        self.assertEqual((bad["permits"], bad["unacked"], bad["blocked"]), (None, None, None))
        self.assertIn("availablePermits", bad["error"])
        self.assertIn("unackedMessages", bad["error"])
        self.assertEqual((good["permits"], good["unacked"], good["blocked"], good["error"]), (5, 0, False, None))
        self.assertIsNone(logic.broker_stats_consumers(self.stats({"lab": {"consumers": [{"consumerName": 7}]}}),
                                                       "lab/demo", self.PREFIX, "lab")[0][0]["name"])

    def test_unknown_zookeeper_role_is_unreadable(self):  # the reproduction
        with self.assertRaisesRegex(ZkReplyError, "unrecognized"):
            logic.parse_mntr("zk_server_state\tconfused\n")
        with mock.patch.object(self.mod, "zk_word", return_value="zk_server_state\tconfused\n"):
            member, _ = self.lab.zk_member("zk1:2181", {})
        self.assertEqual((member["serving"], member["state"]), (None, "unreadable"))
        members = [member, dict(member), {"name": "zk3", "serving": True, "state": "follower"}]
        self.assertIsNone(logic.zk_quorum(members, 3))  # never "no quorum" from unreadable roles

    def test_dump_completeness(self):  # the reproduction: path lines removed, headers kept
        text = fixture_text("zk_dump.txt")
        sessions = logic.parse_zk_dump(text)
        n = sum(len(s["paths"]) for s in sessions.values())
        logic.dump_complete(sessions, float(n), float(n))
        gone = logic.parse_zk_dump(text.replace(next(line for line in text.splitlines()
                                                     if line.startswith("\t/loadbalance/brokers/")) + "\n", "", 1))
        with self.assertRaisesRegex(ZkReplyError, "cut or incomplete"):
            logic.dump_complete(gone, float(n), float(n))
        with self.assertRaisesRegex(ZkReplyError, "changed while"):
            logic.dump_complete(sessions, float(n), float(n + 1))
        with self.assertRaisesRegex(ZkReplyError, "not read"):
            logic.dump_complete(sessions, None, float(n))

    def test_path_under_no_session(self):
        lines = fixture_text("zk_dump.txt").splitlines()
        i = next(i for i, line in enumerate(lines) if line.startswith("Sessions with Ephemerals"))
        lines.insert(i + 1, "\t/orphan")
        with self.assertRaisesRegex(ZkReplyError, "under no session"):
            logic.parse_zk_dump("\n".join(lines) + "\n")

    def test_null_ledger_tag_is_unreadable_not_absent(self):
        ml = base64.b64encode(b"lab/demo/persistent/orders-partition-0").decode()
        tags = logic.ledger_tags({"customMetadata": {"pulsar/managed-ledger": ml, "pulsar/cursor": None}})
        self.assertEqual(logic.ledger_kind(tags), "unclassified")  # never a data ledger of the partition
        self.assertIn("pulsar/cursor", tags["error"])

    def test_srvr_numbers(self):
        with self.assertRaises(ZkReplyError):
            logic.parse_srvr_stats("Mode: leader\nConnections: many\n")

    def test_ledger_view_types(self):
        md = json.loads((Path(__file__).parent / "fixtures" / "ledger_metadata.json").read_text())["15610"]
        logic.ledger_view(md)
        for bad in ({"ensembleSize": True}, {"ackQuorumSize": 9}, {"allEnsembles": {"0": []}},
                    {"allEnsembles": {"x": ["bookie-1:3181"]}}):
            with self.assertRaises(ValueError, msg=bad):
                logic.ledger_view({**md, **bad})


# ---- 9. ledger catalog fairness ---------------------------------------------------------------------


class CatalogFairnessTest(LabCase):
    """Audit 3 #22: discovery, refresh and retry share the budget; failures are retried."""

    def setUp(self):
        super().setUp()
        self.lab.cluster = {"partitions": [{"n": 0}], "bookie_ids": []}
        self.mds = {i: ledger_md(i, "OPEN") for i in range(1, 9)}  # eight open ledgers to refresh
        self.reads, self.listed = [], list(self.mds)
        self.mono = [100.0]

        def meta(lid):
            self.reads.append(lid)
            return (self.mds[lid], None) if lid in self.mds else (None, "HTTPError: 404")
        self.patches = [mock.patch.object(self.lab, "ledger_metadata", side_effect=meta),
                        mock.patch.object(self.mod, "http_json", side_effect=lambda *a, **k: {str(i): None for i in self.listed}),
                        mock.patch.object(self.mod, "LEDGER_READS_PER_PASS", 4),
                        mock.patch.object(self.mod.time, "monotonic", side_effect=lambda: self.mono[0])]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def passes(self, n):
        for _ in range(n):
            self.reads.clear()
            got = self.lab.read_ledgers(None)
            self.mono[0] += 3.0
        return got

    def test_refresh_never_starves_discovery(self):  # the reproduction
        self.passes(3)  # all eight known and OPEN: refresh alone could fill the budget of 4
        self.listed.append(20)
        self.mds[20] = ledger_md(20, "OPEN")
        got = self.passes(1)
        self.assertIn(20, self.reads)
        self.assertEqual(got["detail"][0]["current_ledger"], 20)
        self.assertEqual(got["coverage"]["queues"]["discovery"]["read_this_pass"], 1)
        self.assertGreater(got["coverage"]["queues"]["refresh"]["waiting"], 0)
        self.assertIsNotNone(got["coverage"]["queues"]["refresh"]["oldest_wait_s"])

    def test_refresh_rotates(self):
        self.passes(3)  # all known
        seen = set()
        for _ in range(2):  # budget 4, eight to refresh
            self.passes(1)
            seen |= set(self.reads)
        self.assertEqual(seen, set(range(1, 9)))  # least recently read first: none is left behind

    def test_unclassified_and_failed_are_retried_with_backoff(self):
        self.mds = {1: ledger_md(1, "CLOSED", ml=None)}  # metadata that names no owner
        self.listed = [1, 2]  # 2: its read fails
        self.enterContext(mock.patch.object(self.mod, "LEDGER_RETRY_S", 5.0))
        got = self.passes(1)
        self.assertEqual(sorted(self.reads), [1, 2])
        self.assertEqual((got["coverage"]["unclassified"], got["coverage"]["unread"]), (1, 1))
        got = self.passes(1)
        self.assertEqual(self.reads, [])  # backing off
        self.assertEqual(got["coverage"]["queues"]["retry"]["backing_off"], 2)
        self.assertGreater(got["coverage"]["oldest_unresolved_s"], 0)
        self.mds = {1: ledger_md(1, "CLOSED"), 2: ledger_md(2, "OPEN")}  # both readable now
        got = self.passes(2)
        self.assertEqual((got["coverage"]["unresolved"], got["detail"][0]["current_ledger"]), (0, 2))


# ---- 10. client handles -----------------------------------------------------------------------------


@unittest.skipIf(REAL_PULSAR, "a real pulsar client is loaded")
class ClientHandleTest(unittest.TestCase):
    """Audit 3 #23."""

    def setUp(self):
        self.mod = load_lab()
        self.lab = self.mod.Lab()
        self.made = 0

        def client(*a, **kw):
            self.made += 1
            return FakeClient()
        self.patches = [mock.patch.object(FakeClient, "fail_close", RuntimeError("close refused")),
                        mock.patch.object(self.mod.pulsar, "Client", side_effect=client),
                        mock.patch.object(self.mod, "CLOSE_RETRY_S", 0.05)]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def test_creation_is_bounded_while_closes_fail(self):  # the reproduction
        app = self.mod.ProducerApp(self.lab, 1)

        def make(c):
            raise RuntimeError("topic not found")
        with mock.patch.object(app.stopped, "wait", side_effect=lambda s: time.sleep(0.01)):
            t = threading.Thread(target=app.connect, args=(make,), daemon=True)
            t.start()
            time.sleep(0.5)
            app.stopped.set()
            t.join(2)
        self.assertEqual(self.made, self.mod.UNCLOSED_MAX)  # no third client while two are unclosed
        self.assertEqual(len(app.unclosed), self.mod.UNCLOSED_MAX)
        self.assertIn("could not be closed", app.status)

    def test_running_apps_are_retried(self):
        app = self.mod.ProducerApp(self.lab, 1)
        stuck = FakeClient()
        app.unclosed.append(stuck)
        self.assertFalse(app.ended)  # still running
        with mock.patch.object(FakeClient, "fail_close", None):
            self.lab.retry_closes([app])
            for _ in range(100):
                if not app.unclosed:
                    break
                time.sleep(0.01)
        self.assertEqual((app.unclosed, app.close["ok"]), ([], True))


# ---- 11. monotonic timing ---------------------------------------------------------------------------


class MonotonicTimingTest(LabCase):
    """Audit 3 #24."""

    def test_ack_latency_ignores_wall_steps(self):
        led = self.lab.ledger
        t0_mono = time.monotonic()
        self.lab.on_ack("producer-1", time.time() + 3600, "Ok", led, "c", led.attempt("c"), 0, 1, t0_mono)
        (ms,) = self.lab.pub_lat
        self.assertTrue(0 <= ms < 1000, ms)  # a wall time an hour off changes nothing
        self.lab.on_ack("producer-1", time.time(), "Ok", led, "c", led.attempt("c"), 0, 1)
        self.assertEqual(len(self.lab.pub_lat), 1)  # no monotonic start: not timed

    def test_receive_latency_is_one_clock_or_none(self):
        led = self.lab.ledger
        mine = {"e": led.epoch, "k": "c", "s": 1, "t": time.time() - 3600, "m": time.monotonic() - 0.25}
        ms = self.lab.e2e_ms(mine)
        self.assertTrue(250 <= ms < 1250, ms)  # the wall "t" an hour off is not used
        other = {**mine, "e": "0123456789ab.1-epoch"}  # another lab process's message: another clock
        self.assertIsNone(self.lab.e2e_ms(other))
        self.assertIsNone(self.lab.e2e_ms({**mine, "m": None}))
        c = self.mod.ConsumerApp(self.lab, 1)
        c.consumer = FakeConsumer()
        c.handle(FakeMsg(json.dumps(other).encode()))
        want = {"foreign_process": 1, "no_monotonic_stamp": 0, "clock_went_backwards": 0}
        self.assertEqual((self.lab.e2e_lat, self.lab.e2e_unmeasured), ([], want))
        self.assertEqual(self.lab.meta()["delivery"]["e2e_unmeasured"], want)

    def test_trace_durations_are_monotonic(self):
        led = self.lab.ledger
        self.lab.trace = {"id": "t1", "epoch": led.epoch, "key": "c", "seq": 1}
        c = self.mod.ConsumerApp(self.lab, 1)
        c.consumer = FakeConsumer()
        body = {"e": led.epoch, "k": "c", "s": 1, "t": time.time() + 3600, "m": time.monotonic() - 0.2, "tr": "t1"}
        c.handle(FakeMsg(json.dumps(body).encode()))
        tr = self.lab.trace
        self.assertTrue(200 <= tr["recv_ms"] < 1200, tr)
        self.assertTrue(tr["recv_ms"] <= tr["cack_ms"] < 1200, tr)

    def test_freshness_of_subscriptions_is_monotonic(self):
        parts = [{"n": 0, "subs": [{"name": "consumer-1"}], "subs_error": None, "subs_read_at": time.time() - 3600,
                  "subs_read_mono": time.monotonic()}]
        self.lab.cluster = {"partitions": parts, "inventory": {"partitions_known": True, "count": 1}}
        self.lab.apps.append(self.mod.ConsumerApp(self.lab, 1))
        self.addCleanup(self.lab.apps.clear)
        (c,) = self.lab.clients_view()
        self.assertEqual(c["assigned"], [0])  # read now by the monotonic clock, whatever the wall says


if __name__ == "__main__":
    unittest.main()
