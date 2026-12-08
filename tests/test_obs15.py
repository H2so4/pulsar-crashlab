"""Round 15, obs side (audit round 14): reading ages on the lab's monotonic clock (C51: partition
stats and consumer snapshots, ownership, claims, locks, bundle mapping, ledgers, ZooKeeper
members, clients' connections in guided-run readings) (#2, #5); process-down evidence the ops
helper does not hold as current is refused, and an explicitly unknown age is never rebuilt from
wall stamps (#3); a drain needs every consumer's connection observed fresh and after it began
(#4); no DNS under the workload lock, and callbacks stamped before any lock (#7); a known HTTP
status survives a failed body read (#8); partial client-log lines do not depend on read chunking
(#13); saturation marks are forwarded (#14); a failed client-log reader stops offering its FIFO
(suspected)."""

import http.client
import io
import json
import os
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

from pulsarlab import logic
from tests import test_convo, test_obs8
from tests.test_obs4 import BOUNDS, BROKER, RANGES, LabCase
from tests.test_obs5 import MNTR, SRVR
from tests.test_obs8 import NO_BOOKIES
from tests.test_obs13 import StepClock
from tests.test_obs14 import Records, wait
from tests.test_ops import ops


# ---- #2 / C51: partition reading ages from their monotonic completions -----------------------------


class PartitionAgesTest(LabCase):
    """The real observer pass (snapshot_cluster through the admin source), a wall-clock step back,
    then a frame and a guided-run reading: every partition reading is aged on the monotonic clock."""

    def setUp(self):
        super().setUp()
        self.clock = c = StepClock()
        self.fail_stats = False
        lab = self.lab

        def adm(path, timeout=2.0):
            if path.startswith("brokers/"):
                return [BROKER]
            if path.endswith("/bundles"):
                return BOUNDS
            if path.endswith("/partitions"):
                return {"partitions": 2}
            raise AssertionError(path)

        def metrics(_id):
            if self.fail_stats:
                return {"parts": None, "read_at": None, "mono": None, "error": "/metrics: timed out"}
            parts = {n: {"rate_in": 1.0, "rate_out": 1.0, "publishers": 1, "backlog": 0, "consumers": 1,
                         "unacked": 0, "blocked": False, "missing": [], "invalid": []} for n in range(2)}
            return {"parts": parts, "read_at": c.time(), "mono": c.mono, "error": None}

        def snapshot(_id):
            if self.fail_stats:
                return {"consumers": None, "read_at": None, "mono": None, "generated_after": None,
                        "generated_after_mono": None, "error": "broker-stats/topics: timed out"}
            return {"consumers": {n: [{"name": "consumer-1"}] for n in range(2)}, "read_at": c.time(),
                    "mono": c.mono, "generated_after": None, "generated_after_mono": None, "error": None}

        def bundles(count, ranges):
            lab.part_bundle = {n: RANGES[n % 2] for n in range(count)}
            lab.part_bundle_at = dict.fromkeys(range(count), c.time())
            lab.part_bundle_mono = dict.fromkeys(range(count), c.mono)
        names = logic.Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                            reverse=lambda ip: "pulsar-crashlab-broker-1.pulsar-crashlab_default")
        for p in (mock.patch.object(self.mod, "time", c), mock.patch.object(self.mod, "name_of", names),
                  mock.patch.object(lab, "adm", side_effect=adm),
                  mock.patch.object(lab, "bookie_view", return_value=([], {})),
                  mock.patch.object(lab, "owned_by_read", side_effect=lambda _b: {
                      "owned": set(RANGES), "error": None, "read_at": c.time(), "mono": c.mono}),
                  mock.patch.object(lab, "refresh_bundles", side_effect=bundles),
                  mock.patch.object(lab, "broker_metrics", side_effect=metrics),
                  mock.patch.object(lab, "broker_snapshot", side_effect=snapshot)):
            p.start()
            self.addCleanup(p.stop)

    def observe(self):
        self.lab.sources["admin"].read_once()
        return self.lab.cluster

    def test_kept_stats_and_subs_are_aged_by_their_own_reads_after_a_wall_step(self):  # the audit's fixture
        c = self.clock
        first = self.observe()  # mono 100: stats and the consumer snapshot read
        self.assertEqual(first["partitions"][0]["stats_read_mono"], 100.0)
        c.mono += 30   # 130: the next pass cannot read them; the readings kept are 30 s old
        c.step = -29   # and the wall clock stepped back 29 s: their wall stamps look 1 s old
        self.fail_stats = True
        cl = self.observe()
        p = cl["partitions"][0]
        self.assertEqual((p["stats_read_mono"], p["subs_read_mono"]), (100.0, 100.0))  # kept with the reading
        self.assertAlmostEqual(c.time() - p["stats_read_at"], 1.0)  # what a wall difference would say
        view = self.mod.admin_view(cl, c.mono)["partitions"][0]
        self.assertEqual((view["stats_read_age_s"], view["subs_read_age_s"]), (30.0, 30.0))
        self.assertEqual((view["ownership_read_age_s"], view["bundle_lookup_age_s"]), (0.0, 30.0))
        self.assertEqual(view["bundle_read_age_s"], 0.0)  # this pass's ranges read lists the bundle
        self.assertIsNone(view["lock_read_age_s"])  # no ZooKeeper dump: the lock is not known
        self.assertIn("ledger_read_age_s", view)
        # the frame and the guided-run reading carry the same ages
        st = {"last": dict(self.lab.life), "last_parts": {}, "last_mono": c.mono - 1, "last_wall": c.time() - 1,
              "last_epoch": None}
        with mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            self.lab.tick_once(st)
        fp = self.lab.frames[-1]["cluster"]["partitions"][0]
        self.assertEqual((fp["stats_read_age_s"], fp["subs_read_age_s"]), (30.0, 30.0))
        c.mono += 2
        rp = self.lab.reading()["partitions"][0]
        self.assertEqual((rp["stats_read_age_s"], rp["subs_read_age_s"], rp["ownership_read_age_s"]),
                         (32.0, 32.0, 2.0))

    def test_claim_and_lock_carry_monotonic_twins(self):
        states = {"r": {"state": logic.OWNED, "owner": "broker-1"}}
        out = logic.lock_check(states, [{"range": "r", "owner_id": BROKER}], {"at": 5.0, "mono": 50.0},
                               {"broker-1": {"at": 6.0, "mono": 51.0}}, {"broker-1": BROKER}, 52.0, 6.0)["r"]
        self.assertEqual((out["claim_read_mono"], out["lock_read_mono"]), (51.0, 50.0))
        stale = logic.lock_check(states, [], {"at": 5.0, "mono": 10.0}, {"broker-1": {"at": 6.0, "mono": 51.0}},
                                 {"broker-1": BROKER}, 52.0, 6.0)["r"]
        self.assertIsNone(stale["lock_read_mono"])  # not lock_known: no lock time, no lock age
        view = self.mod.admin_view({"bundles": [{"range": "r", **out}], "bundle_states": {"r": out}}, 60.0)
        self.assertEqual((view["bundles"][0]["claim_read_age_s"], view["bundle_states"]["r"]["lock_read_age_s"]),
                         (9.0, 10.0))
        self.assertIn("claim_read_mono", self.mod.LOCK_FIELDS)  # nulled with the rest after a failed pass


class ZkMemberAgesTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = StepClock()
        p = mock.patch.object(self.mod, "time", self.clock)
        p.start()
        self.addCleanup(p.stop)

    def test_member_reads_are_aged_on_the_monotonic_clock(self):
        def word(cmd, hp, timeout=1.0):
            if cmd == "mntr":
                return MNTR.format("leader" if hp.startswith("zk1") else "follower")
            if cmd == "srvr":
                return SRVR.format("leader" if hp.startswith("zk1") else "follower")
            raise OSError("dump not answered")
        with mock.patch.object(self.mod, "zk_word", word), \
                mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181", "zk2:2181", "zk3:2181"]):
            zk = self.lab.read_zk(None)
        self.clock.mono += 12
        self.clock.step = -60  # a wall step back: every wall difference would be negative
        v = self.lab.zk_view(zk, self.clock.mono)
        m = v["members"][0]
        for k in ("read_age_s", "mntr_read_age_s", "srvr_read_age_s", "stats_read_age_s", "ephemerals_read_age_s"):
            self.assertEqual(m[k], 12.0, k)
        self.assertEqual(v["leader_stats_read_age_s"], 12.0)
        self.lab.sources["zookeeper"].publish(zk, ok=True)
        rm = self.lab.reading()["zk"]["members"][1]
        self.assertEqual(rm["read_age_s"], 12.0)


# ---- #5 / C51: guided-run readings carry the connection's monotonic age ----------------------------


class ReadingConnectionAgeTest(LabCase):
    def test_conn_read_age_s_is_the_observations_monotonic_age(self):  # the audit's fixture, producer side
        clock = StepClock()
        with mock.patch.object(self.mod, "time", clock):
            app = self.mod.ConsumerApp(self.lab, 1)
            app.connected, app.conn_at, app.conn_mono, app.conn_err = True, clock.time(), clock.mono, ""
            self.lab.apps.append(app)
            self.addCleanup(self.lab.apps.clear)
            clock.mono += 100
            clock.step = -99  # the wall stamp looks 1 s old
            r = self.lab.reading()
        cli = r["clients"][0]
        self.assertEqual(cli["conn_read_age_s"], 100.0)
        self.assertAlmostEqual(r["t"] - cli["conn_read_at"], 1.0)

    def test_bookie_facts_keep_their_ages(self):
        clock = StepClock()
        b = "192.0.2.11:3181"
        names = logic.Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                            reverse=lambda ip: (_ for _ in ()).throw(OSError("no")))
        with mock.patch.object(self.mod, "time", clock), mock.patch.object(self.mod, "name_of", names):
            self.lab.sources["bookie registry"].publish([b], ok=True)
            self.lab.sources["bookie ports"].publish(
                {b: {"open": True, "err": None, "read_at": clock.time(), "mono": clock.mono}}, ok=True)
            clock.mono += 2
            clock.step = -50
            r = self.lab.reading()
        (f,) = r["bookies"].values()
        self.assertEqual((f["rw_age_s"], f["port_age_s"]), (2.0, 2.0))


# ---- #3: process-down evidence ops does not hold as current ----------------------------------------


def restarted_ops_fault():
    """A stop fault as ops' own fault_view gives it after a restart: read_state dropped its *_m
    monotonic stamps, so check.age_s is null and effective says not read back since ops started."""
    f = {"label": "zk2", "kind": "stop", "phase": "active", "instance": "i:1", "verified_at": 990.0,
         "check": {"ok": True, "at": 999.0}, "checks": [{"by": "injection", "ok": True, "at": 990.0},
                                                         {"by": "check", "ok": True, "at": 999.0}]}
    return {"label": "zk2", "kind": "stop", "phase": "active", "instance": "i:1", "verified_at": 990.0,
            "check": ops.check_view(f["check"], 5000.0, False),
            "checks": [ops.check_view(x, 5000.0, False) for x in f["checks"]],
            "effective": ops.effective(f, 5000.0)}


class ProcessDownUnknownAgeTest(unittest.TestCase):
    def test_the_audits_restart_fixture_is_not_evidence(self):
        f = restarted_ops_fault()
        self.assertIsNone(f["check"]["age_s"])  # the shape ops really publishes
        self.assertEqual((f["effective"]["ok"], f["effective"]["why"]), (None, "not read back since ops started"))
        self.assertEqual(logic.process_down([f], 1000.0, 0.0), {})

    def test_effective_not_true_is_refused_even_with_a_good_age(self):
        base = {"label": "zk2", "kind": "stop", "phase": "active", "check": {"ok": True, "at": 999.0, "age_s": 1.0}}
        self.assertIn("zk2", logic.process_down([{**base, "effective": {"ok": True}}], 1000.0, 0.0))
        for eff in ({"ok": None}, {"ok": False}, None, "yes"):
            self.assertEqual(logic.process_down([{**base, "effective": eff}], 1000.0, 0.0), {}, eff)
        self.assertIn("zk2", logic.process_down([base], 1000.0, 0.0))  # an older helper: no effective at all

    def test_explicitly_unknown_ages_are_never_rebuilt_from_wall_stamps(self):
        for age in (None, -3.0, float("inf"), "2"):
            f = {"label": "zk2", "kind": "stop", "phase": "active", "check": {"ok": True, "at": 999.0, "age_s": age}}
            self.assertEqual(logic.readback_age(f, f["check"], 999.0), ("unknown", None))
            self.assertEqual(logic.process_down([f], 1000.0, 0.0), {}, age)
        inj = {"label": "zk2", "kind": "stop", "phase": "active", "verified_at": 990.0, "check": None,
               "checks": [{"by": "injection", "at": 990.0, "age_s": None}]}
        self.assertEqual(logic.process_down([inj], 1000.0, 0.0), {})
        no_entry = {**inj, "checks": []}  # the helper lists checks, but not this read-back's
        self.assertEqual(logic.readback_age(no_entry, None, 990.0), ("unknown", None))

    def test_a_helper_that_predates_the_field_keeps_the_wall_rule(self):
        legacy = {"label": "zk2", "kind": "stop", "phase": "active", "verified_at": 990.0, "check": None}
        got = logic.process_down([legacy], 1000.0, 0.0)["zk2"]
        self.assertEqual((got["age_s"], got["age_from"]), (10.0, "wall"))
        self.assertEqual(logic.readback_age(legacy, None, 990.0), ("legacy", None))


class ProcessDownRestartThroughReadZkTest(LabCase):
    def read(self, fault):
        clock = StepClock()
        with mock.patch.object(self.mod, "time", clock):
            if "faults" not in self.lab.sources:
                self.lab.sources["faults"] = self.mod.Source("faults", 1, 4, lambda prev: prev, "faults", self.lab.lock)
            fault["check"]["at"] = clock.time() - 1  # wall says one second old
            self.lab.sources["faults"].publish({"faults": [fault], "history": [], "at": clock.time(),
                                                "mono": clock.mono, "options": {}}, ok=True)

            def word(cmd, hp, timeout=1.0):
                if hp.startswith("zk2"):
                    raise OSError("unreachable")
                return MNTR.format("follower") if cmd == "mntr" else logic.ZK_NOT_SERVING
            with mock.patch.object(self.mod, "zk_word", word), \
                    mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181", "zk2:2181", "zk3:2181"]):
                zk = self.lab.read_zk(None)
        return next(m for m in zk["members"] if m["name"] == "zk2")["process_down"]

    def test_read_zk_does_not_count_the_restarted_helpers_read_back(self):
        self.assertIsNone(self.read(restarted_ops_fault()))
        # the control: the same fault read back by the running helper one second ago is evidence
        live = restarted_ops_fault()
        live["check"]["age_s"], live["effective"] = 1.0, {"ok": True, "at": 999.0, "age_s": 1.0, "why": ""}
        got = self.read(live)
        self.assertEqual((got["age_from"], got["age_s"]), ("monotonic", 1.0))


# ---- #4: drain admission needs fresh connection observations taken after it began --------------------


@unittest.skipIf(test_convo.sys.modules.get("pulsar") not in (None, test_convo.FAKE), "a real pulsar client is loaded")
class DrainConnectionFreshnessTest(unittest.TestCase):
    """Uses test_convo.LabTest's lab, stand-ins and publisher (not its tests)."""
    _L = test_convo.LabTest
    setUp, tearDown, publish, acked_not_received = _L.setUp, _L.tearDown, _L.publish, _L.acked_not_received

    def cached_consumer(self, age_s):
        c = self.mod.ConsumerApp(self.lab, 1)
        c.is_alive = lambda: True
        c.connected, c.conn_err = True, ""
        c.conn_at, c.conn_mono = time.time() - age_s, time.monotonic() - age_s
        self.lab.apps.append(c)
        return c

    def test_drain_gap_refuses_a_cached_connection(self):  # the audit's fixture: 100 s old, drained=""
        from tests.test_convo import part
        self.acked_not_received()
        self.cached_consumer(100)
        self.publish([part(0), part(1)])
        barrier = {"unacknowledged": []}
        began = time.monotonic() - 1
        why = self.lab.drain_gap(barrier, 0, 1, began)
        self.assertIn("before the drain began", why)
        self.assertIn("consumer-1", why)
        self.assertNotEqual(self.lab.drain_gap(barrier, 0, 1), "")  # no start: nothing dated after it

    def test_after_the_start_but_stale_is_refused(self):
        self.cached_consumer(10)
        self.acked_not_received()
        why = self.lab.drain_gap({"unacknowledged": []}, 0, 1, time.monotonic() - 60)
        self.assertIn("last observed 10.0s ago", why)

    def test_through_the_reconciliation_it_stays_inconclusive(self):
        from tests.test_convo import part
        self.acked_not_received()
        self.cached_consumer(100)
        self.publish([part(0), part(1)])
        r = self.lab.drain_and_reconcile()
        self.assertEqual((r["drained"], r["verdict"]), (False, "inconclusive"))
        self.assertIn("before the drain began", r["why_not"])
        self.assertNotIn("loss", [f["kind"] for f in r["findings"]])

    def test_an_observation_after_the_start_establishes_it(self):
        from tests.test_convo import part
        self.acked_not_received()
        c = self.cached_consumer(100)
        real = self.lab.hold_producers

        def hold(reason):  # the drain has begun: the tick observes the consumer again
            got = real(reason)
            c.conn_at, c.conn_mono = time.time(), time.monotonic()
            return got
        self.publish([part(0), part(1)])
        with mock.patch.object(self.lab, "hold_producers", side_effect=hold):
            r = self.lab.drain_and_reconcile()
        self.assertEqual((r["drained"], r["verdict"]), (True, "violated"))


# ---- #7: no DNS under the workload lock; callbacks stamped before any lock ----------------------------


class AckLatencyTest(LabCase):
    def test_lock_wait_is_not_latency(self):  # the audit's fixture: 1 s after send, 10 s behind the lock
        clock = StepClock()
        led = self.lab.ledger
        with mock.patch.object(self.mod, "time", clock):
            seq = led.attempt("conv-000001")
            t0, t0_mono = clock.time(), clock.mono
            clock.mono += 1.0  # the answer arrives one second after the send
            at, at_mono = clock.time(), clock.mono
            clock.mono += 10.0  # then waits ten seconds for the workload lock
            self.lab.on_ack("producer-1", t0, "Ok", led, "conv-000001", seq, 0, 7, t0_mono, at=at, at_mono=at_mono)
        self.assertEqual(self.lab.pub_lat, [1000.0])

    def test_the_producer_callback_stamps_before_the_lock(self):
        """ProducerApp.send's callback, driven with a lock that takes 10 s to get."""
        clock = StepClock()
        lab = self.lab
        sent = {}

        class Producer:
            def send_async(self, data, cb, partition_key=None):
                sent["cb"] = cb

        class SlowLock:
            def __init__(self, inner):
                self.inner, self.slow = inner, False

            def __enter__(self):
                if self.slow:
                    clock.mono += 10.0
                return self.inner.__enter__()

            def __exit__(self, *a):
                return self.inner.__exit__(*a)

        with mock.patch.object(self.mod, "time", clock):
            p = self.mod.ProducerApp(lab, 1)
            p.producer = Producer()
            p.send()
            lock = SlowLock(lab.lock)
            lab.lock = lock
            self.addCleanup(setattr, lab, "lock", lock.inner)
            clock.mono += 1.0
            lock.slow = True
            msg_id = SimpleNamespace(partition=lambda: 0, ledger_id=lambda: 7, entry_id=lambda: 1)
            sent["cb"](self.mod.pulsar.Result.Ok, msg_id)
        self.assertEqual(len(lab.pub_lat), 1)
        self.assertAlmostEqual(lab.pub_lat[0], 1000.0)  # ~1000 ms, never 11 000

    def test_consumer_receipt_is_stamped_before_the_lock(self):
        clock = StepClock()
        lab = self.lab
        with mock.patch.object(self.mod, "time", clock):
            data = {"e": lab.ledger.epoch, "k": "conv-000001", "s": 1, "t": clock.time(), "m": clock.mono}
            clock.mono += 0.5
            at, at_mono = clock.time(), clock.mono
            clock.mono += 10.0
            lab.on_message("consumer-1", lab.ledger.epoch, data, "persistent://lab/demo/orders-partition-0", 0,
                           at, at_mono)
        self.assertEqual(lab.e2e_lat, [500.0])


class NamesOutsideTheLockTest(LabCase):
    def test_resolve_samples_names_without_holding_the_lock(self):
        lab = self.lab
        held = []

        def name(addr):
            held.append(lab.lock._is_owned() if hasattr(lab.lock, "_is_owned") else None)
            return f"n-{addr}"
        md = {"allEnsembles": {"0": ["b1:3181", "b2:3181"]}, "writeQuorumSize": 2}
        lab.remember_md(7, md, time.time(), time.monotonic() + 100)
        calls = []
        lab.sampler = SimpleNamespace(need_ensemble=lambda: {7: (time.monotonic(), [("s1", 0)])}, sweep=lambda: None,
                                      set_ensemble=lambda *a: calls.append(a),
                                      ensemble_failed=lambda *a: calls.append(("failed",) + a))
        stop = {"n": 0}

        def sleep(_s):
            stop["n"] += 1
            if stop["n"] > 1:
                raise StopIteration
        clock = SimpleNamespace(sleep=sleep, time=time.time, monotonic=time.monotonic)
        with mock.patch.object(self.mod, "name_of", name), mock.patch.object(self.mod, "time", clock):
            with self.assertRaises(StopIteration):
                lab.resolve_samples()
        self.assertEqual(calls[0][1:3], (["n-b1:3181", "n-b2:3181"], ["n-b1:3181", "n-b2:3181"]))
        self.assertTrue(held)
        self.assertNotIn(True, held)  # no lookup ran while the workload lock was held


# ---- #8 / C46: a known status survives a failed body read --------------------------------------------


def truncated_response(status: int, length: int = 100, body: bytes = b"{\"mess"):
    """A real http.client response whose body ends before its Content-Length: read() raises
    http.client.IncompleteRead after the status line and headers arrived."""
    raw = f"HTTP/1.1 {status} X\r\nContent-Length: {length}\r\nContent-Type: application/json\r\n\r\n".encode() + body
    sock = SimpleNamespace(makefile=lambda *a, **k: io.BytesIO(raw))
    resp = http.client.HTTPResponse(sock)
    resp.begin()
    return resp


class BodyReadFailureTest(test_obs8.ChangeOutcomeTest):
    def test_admin_keeps_the_status_and_logs_accepted(self):  # the audit's admin.py:36
        # (a 204 has no body by definition: http.client never reads one, so 200 with a short body)
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", return_value=truncated_response(200)):
            self.post("/api/action", {"action": "unload_namespace"})
        ev = self.lab.events[-1]
        self.assertEqual((ev["action"]["accepted"], ev["action"]["status"]), (True, 200))
        self.assertIn("IncompleteRead", ev["action"]["error"])
        self.assertIn("accepted by the admin API (HTTP 200)", ev["msg"])

    def test_admin_status_reaches_reply_before_the_body(self):
        from pulsarlab.admin import Admin
        got, acc = {}, []
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", return_value=truncated_response(200)):
            with self.assertRaises(http.client.IncompleteRead):
                Admin("http://a").call("PUT", "x", accepted=lambda: acc.append(1), reply=got)
        self.assertEqual((got, acc), ({"status": 200}, [1]))

    def test_admin_refusal_with_an_unreadable_body_is_refused(self):
        import urllib.error

        class Broken(io.BytesIO):
            def read(self, *a):
                raise http.client.IncompleteRead(b"")
        err = urllib.error.HTTPError("http://a", 500, "err", {}, Broken())
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", side_effect=err):
            self.post("/api/action", {"action": "unload_partition", "partition": 1})
        ev = self.lab.events[-1]
        self.assertEqual((ev["action"]["accepted"], ev["action"]["status"]), (False, 500))


class OpsBodyReadFailureTest(LabCase):
    def send(self, opener):
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=opener):
            return self.lab.ops_call({"what": "broker", "n": 1, "kind": "stop", "seconds": 30}, "/fault")

    def test_incomplete_read_after_200_is_a_structured_event(self):  # the audit's lab.py:1519
        with self.assertRaises(RuntimeError) as cm:
            self.send(lambda req, timeout=None: truncated_response(200))
        self.assertIsNone(cm.exception.reply["mutated"])
        ev = self.lab.events[-1]
        act = ev["action"]
        self.assertEqual((act["kind"], act["accepted"], act["status"], act["mutated"]), ("fault", True, 200, None))
        self.assertIn("IncompleteRead", act["error"])
        self.assertIn("HTTP 200", ev["msg"])

    def test_a_failed_error_body_read_keeps_the_refusal(self):
        import urllib.error

        class Broken(io.BytesIO):
            def read(self, *a):
                raise http.client.IncompleteRead(b"")

        def opener(req, timeout=None):
            raise urllib.error.HTTPError("http://ops/fault", 409, "err", {}, Broken())
        with self.assertRaises(self.mod.Busy):
            self.send(opener)
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["accepted"], act["status"]), (False, 409))
        self.assertIn("could not be read", act["error"])

    def test_a_protocol_error_before_the_status_is_no_answer(self):
        def opener(req, timeout=None):
            raise http.client.BadStatusLine("garbage")
        with self.assertRaises(RuntimeError):
            self.send(opener)
        act = self.lab.events[-1]["action"]
        self.assertEqual((act["accepted"], act["status"]), (None, None))


# ---- #13: partial lines do not depend on read chunking ---------------------------------------------------


class PartialLineChunkingTest(LabCase):
    def records(self, chunks: list) -> list:
        h = Records()
        r = self.mod.ClientLogReader("unused", h)
        feed = iter(chunks)

        def read(fd, n):
            try:
                return next(feed)
            except StopIteration:
                raise OSError("done") from None
        with mock.patch.object(self.mod.os, "read", read):
            with self.assertRaises(OSError):
                r._read_loop(0)
        out = []
        while not r.q.empty():
            text, partial = r.q.get_nowait()
            out.append((len(text), text[-4:], partial))
        return out, r.partial_lines

    def test_identical_bytes_give_identical_marks(self):  # the audit's fixture
        line = b"a" * 69996 + b"tail"
        one = self.records([line[:65536], line[65536:] + b"\n"])  # the newline lands with the rest
        two = self.records([line, b"\n"])  # the newline comes later
        three = self.records([line + b"\n"])
        four = self.records([line[i:i + 1000] for i in range(0, len(line), 1000)] + [b"\nok\n"])
        expected = [(65536, "aaaa", "partial line, cut"), (4464, "tail", "partial line, continuation")]
        self.assertEqual(one, (expected, 2))
        self.assertEqual(two, one)
        self.assertEqual(three, one)
        self.assertEqual(four, (expected + [(2, "ok", None)], 2))

    def test_a_line_of_exactly_max_is_whole(self):
        self.assertEqual(self.records([b"b" * 65536, b"\n"]), ([(65536, "bbbb", None)], 0))
        got, n = self.records([b"c" * (3 * 65536 + 1) + b"\n"])
        self.assertEqual([p for _, _, p in got], ["partial line, cut", "partial line, continuation",
                                                  "partial line, continuation", "partial line, continuation"])
        self.assertEqual(got[-1][0], 1)


# ---- suspected: a failed reader stops offering its FIFO ----------------------------------------------------


class FailedReaderFifoTest(LabCase):
    def test_new_clients_get_the_console_logger_after_reader_failure(self):
        saved = self.mod._client_log_path
        self.addCleanup(setattr, self.mod, "_client_log_path", saved)
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        go = threading.Event()
        real_read = os.read

        def failing(fd, n):
            if threading.current_thread().name == "client-log-read":
                go.wait(5)
                raise OSError(5, "input/output error")
            return real_read(fd, n)
        with mock.patch.object(self.mod, "CLIENT_LOG_FIFO", os.path.join(d.name, "c.fifo")), \
                mock.patch.object(self.mod.os, "read", failing):
            self.mod.start_client_log(self.lab)
            self.assertEqual(self.lab.state(0)["client_log"]["new_clients_log_to"], "fifo")
            made = []
            with mock.patch.object(self.mod.pulsar, "FileLogger", lambda *a: made.append(("file", a)) or "file",
                                   create=True), \
                    mock.patch.object(self.mod.pulsar, "LoggerLevel", SimpleNamespace(Info=1), create=True), \
                    mock.patch.object(self.mod.pulsar, "ConsoleLogger", lambda *a: made.append(("console", a))
                                      or "console", create=True):
                self.assertEqual(self.mod.native_logger(), "file")
                go.set()
                self.assertTrue(wait(lambda: not self.lab.client_log.reader_alive))
                self.assertEqual(self.mod.native_logger(), "console")  # never a FileLogger on a FIFO nobody reads
        cl = self.lab.state(0)["client_log"]
        self.assertEqual((cl["reader_alive"], cl["new_clients_log_to"]), (False, "container log"))
        self.assertIn("input/output error", cl["error"])
        self.assertIsNone(self.mod._client_log_path)


# ---- #14: saturation marks are forwarded ----------------------------------------------------------------


class SaturationForwardTest(LabCase):
    def test_options_and_history_view_carry_every_mark(self):
        if "faults" not in self.lab.sources:
            self.lab.sources["faults"] = self.mod.Source("faults", 1, 4, self.lab.read_faults, "faults", self.lab.lock)
        fault = {"label": "broker-1", "kind": "stop", "fails": 100000, "fails_saturated": True,
                 "commands_dropped_saturated": True}
        hist = [{"label": "bookie-1", "kind": "pause", "errors_dropped": 5, "errors_dropped_saturated": True}]
        reply = {"faults": [fault], "history": hist, "read_at": 100.0, "history_dropped": 10 ** 9,
                 "history_dropped_saturated": True, "journal_dropped": 7, "journal_dropped_saturated": True,
                 "store": {"unresolved_resolved_dropped": 3, "unresolved_resolved_dropped_saturated": True}}
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod, "http_json", return_value=json.loads(json.dumps(reply))):
            self.lab.sources["faults"].read_once()
        opt = self.lab.fault_options
        self.assertEqual((opt["history_dropped_saturated"], opt["journal_dropped_saturated"]), (True, True))
        self.assertIs(opt["store"]["unresolved_resolved_dropped_saturated"], True)
        self.assertIs(self.lab.state(0)["fault_options"]["history_dropped_saturated"], True)
        hv = self.lab.fault_history_view()
        self.assertEqual((hv["history_dropped"], hv["history_dropped_saturated"], hv["journal_dropped"],
                          hv["journal_dropped_saturated"]), (10 ** 9, True, 7, True))
        self.assertIs(hv["history"][0]["errors_dropped_saturated"], True)
        f = self.lab.reading()["faults"][0]
        self.assertEqual((f["fails_saturated"], f["commands_dropped_saturated"]), (True, True))


if __name__ == "__main__":
    unittest.main()
