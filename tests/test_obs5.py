"""Regression tests for the observer fixes of audit round 4 (ZooKeeper reply pairs, member and
client freshness, consumer identities, atomic generations, ledger events, Docker identity and
label provenance, backoff, numeric totality, end-to-end reasons, ledger metadata schema)."""

import json
import threading
import time
import unittest
from unittest import mock

from pulsarlab import logic
from pulsarlab.logic import Names
from tests.test_convo import FakeConsumer, FakeMsg
from tests.test_obs4 import REAL_PULSAR, LabCase

MNTR = "zk_version\t3.9\nzk_server_state\t{}\nzk_ephemerals_count\t4\nzk_znode_count\t10\n"
SRVR = "Zookeeper version: 3.9\nMode: {}\nZxid: 0x100000002\nConnections: 3\nNode count: 10\n"


def zk_replies(mntr_state, srvr):
    """A zk_word stand-in: mntr says mntr_state; srvr answers srvr ('not serving', a Mode, or an exception)."""
    def word(cmd, hp, timeout=1.0):
        if cmd == "mntr":
            return MNTR.format(mntr_state)
        if isinstance(srvr, Exception):
            raise srvr
        return logic.ZK_NOT_SERVING if srvr == "not serving" else SRVR.format(srvr)
    return word


# ---- #3: srvr "not serving" after mntr "serving" -------------------------------------------------


class ZkReplyPairTest(LabCase):
    def member(self, mntr_state, srvr, was=None):
        with mock.patch.object(self.mod, "zk_word", zk_replies(mntr_state, srvr)):
            return self.mod.Lab.zk_member("zk1:2181", was or {})

    def test_not_serving_srvr_after_leader_mntr_is_not_a_fresh_leader(self):  # the reproduction
        t0 = time.time()
        m, stats = self.member("leader", "not serving")
        self.assertEqual((m["serving"], m["state"]), (False, "not serving"))
        self.assertEqual(stats, {})  # nothing of the pair is the leader's statistics
        self.assertIsNone(m["error"])  # the later reply is an answer, not a failed read
        self.assertIn("disagree", m["note"])
        self.assertEqual(m["inconsistent"]["mntr"], "leader")
        self.assertEqual(m["inconsistent"]["srvr"], "not serving")
        self.assertGreaterEqual(m["srvr_read_at"], m["mntr_read_at"])
        self.assertEqual(m["read_at"], m["srvr_read_at"])  # dated by the reply that said it
        self.assertGreaterEqual(m["mntr_read_at"], t0)
        self.assertFalse(logic.zk_quorum([m], 1) is True)

    def test_read_zk_never_takes_it_as_leader(self):
        with mock.patch.object(self.mod, "zk_word", zk_replies("leader", "not serving")), \
                mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181"]):
            zk = self.lab.read_zk(None)
        self.assertIsNone(zk["leader"])
        self.assertIsNot(zk["quorum"], True)

    def test_roles_that_disagree_take_the_later_and_say_so(self):
        m, _ = self.member("leader", "follower")
        self.assertEqual((m["serving"], m["state"]), (True, "follower"))
        self.assertEqual(m["inconsistent"], {"mntr": "leader", "mntr_read_at": m["mntr_read_at"], "srvr": "follower",
                                             "srvr_read_at": m["srvr_read_at"]})
        m, _ = self.member("leader", "read-only")
        self.assertIsNone(m["serving"])
        self.assertEqual(m["state"], "unreadable")

    def test_agreeing_pair_is_dated_by_its_later_reply(self):
        m, stats = self.member("leader", "leader")
        self.assertEqual((m["serving"], m["state"], m["error"], m["inconsistent"]), (True, "leader", None, None))
        self.assertEqual(m["read_at"], m["srvr_read_at"])
        self.assertEqual(m["stats_read_at"], m["srvr_read_at"])
        self.assertEqual(stats["server_state"], "leader")

    def test_failed_srvr_dates_the_answer_by_mntr_and_keeps_old_stats(self):
        was = {"zxid": "0x1", "stats_read_at": 5.0, "srvr_read_at": 5.0}
        m, _ = self.member("leader", OSError("reset"), was)
        self.assertEqual((m["serving"], m["read_at"]), (True, m["mntr_read_at"]))
        self.assertEqual((m["zxid"], m["stats_read_at"], m["srvr_read_at"]), ("0x1", 5.0, 5.0))
        self.assertIn("srvr", m["error"])

    def test_unreachable_keeps_its_last_times(self):
        def word(cmd, hp, timeout=1.0):
            raise OSError("refused")
        with mock.patch.object(self.mod, "zk_word", word):
            m, _ = self.mod.Lab.zk_member("zk1:2181", {"read_at": 7.0, "mntr_read_at": 7.0})
        self.assertEqual((m["serving"], m["read_at"], m["mntr_read_at"]), (None, 7.0, 7.0))


# ---- #4 (C12): member and client freshness in the reading ---------------------------------------


class ReadingFreshnessTest(LabCase):
    def test_members_and_clients_carry_their_own_times(self):
        member = {"name": "zk1", "reachable": True, "serving": True, "state": "leader", "read_at": 1.0, "error": None,
                  "process_down": None}
        self.lab.sources["zookeeper"].publish({"members": [member], "quorum": True, "up": True}, ok=True)
        c = self.mod.ConsumerApp(self.lab, 1)
        c.connected, c.conn_at, c.conn_err = True, 123.5, ""
        self.lab.apps.append(c)
        self.addCleanup(self.lab.apps.clear)
        r = self.lab.reading()
        m = r["zk"]["members"][0]
        self.assertEqual((m["read_at"], m["error"], m["serving"]), (1.0, None, True))
        self.assertIn("process_down", m)
        self.assertEqual(r["clients"], [{"name": "consumer-1", "role": "consumer", "connected": True,
                                         "conn_read_at": 123.5, "conn_read_age_s": None,
                                         "conn_err": None}])
        c.connected, c.conn_err = None, "TypeError: boom"
        self.assertEqual(self.lab.reading()["clients"][0]["conn_err"], "TypeError: boom")


    def test_faults_and_their_incarnation_come_from_one_reply(self):
        self.lab.sources["faults"] = self.mod.Source("faults", 1, 4, self.lab.read_faults, "faults", lock=self.lab.lock)
        self.addCleanup(self.lab.sources.pop, "faults")
        self.lab.sources["faults"].publish({"faults": [{"label": "kill"}], "history": [], "at": 5.0, "mono": 1.0,
                                            "options": {"incarnation": "inc-a"}}, ok=True)
        r = self.lab.reading()
        self.assertEqual((r["faults"], r["faults_incarnation"]), ([{"label": "kill"}], "inc-a"))


# ---- #8: unidentified consumers make every assignment unknown ----------------------------------


class ConsumerIdentityTest(LabCase):
    def part(self, n, subs):
        return {"n": n, "subs": subs, "subs_error": None, "subs_read_mono": time.monotonic(),
                "subs_generated_after": 1.0}

    def view(self, subs0):
        self.lab.cluster = {"partitions": [self.part(0, subs0), self.part(1, [{"name": "consumer-2"}])],
                            "inventory": {"partitions_known": True, "count": 2}}
        for i in (1, 2):
            self.lab.apps.append(self.mod.ConsumerApp(self.lab, i))
        self.addCleanup(self.lab.apps.clear)
        return {c["name"]: c for c in self.lab.clients_view()}

    def test_unreadable_name_is_unknown_not_none(self):  # the reproduction: consumerName 123
        sub = logic._consumer({"consumerName": 123})
        self.assertIsNone(sub["name"])
        self.assertIn("consumerName", sub["error"])
        got = self.view([sub])
        for c in got.values():  # consumer-1 is not "none", and consumer-2 is not complete either
            self.assertIsNone(c["assigned"])
            self.assertIn("not identified", c["assigned_error"])

    def test_missing_name_is_unknown_with_its_error(self):
        sub = logic._consumer({})
        self.assertEqual(sub["error"], "consumerName missing")
        got = self.view([sub])
        self.assertIsNone(got["consumer-1"]["assigned"])
        self.assertIn("consumerName missing", got["consumer-1"]["assigned_error"])

    def test_identified_consumers_give_assignments(self):
        got = self.view([{"name": "consumer-1"}])
        self.assertEqual((got["consumer-1"]["assigned"], got["consumer-2"]["assigned"]), ([0], [1]))
        self.assertEqual(got["consumer-1"]["assigned_error"], "")


# ---- #9 (C11): atomic generations -----------------------------------------------------------------


class GenerationTest(LabCase):
    def test_a_generation_is_one_object(self):
        src = self.mod.Source("x", 1, 3, lambda prev: {"v": 1}, "x")
        g0 = src.gen
        g1 = src.read_once()
        self.assertEqual((g1.n, g1.value, g1.err), (g0.n + 1, {"v": 1}, ""))
        self.assertLessEqual(g1.started_at, g1.read_at)
        self.assertLessEqual(g1.started_mono, g1.ok_mono)
        src.fn = lambda prev: (_ for _ in ()).throw(OSError("down"))
        g2 = src.read_once()
        self.assertEqual((g2.n, g2.value, g2.read_at), (g1.n + 1, {"v": 1}, g1.read_at))  # last success kept
        self.assertIn("down", g2.err)
        self.assertIs(src.read_once(), g2)  # the same failure again publishes nothing new
        v = src.view(time.time())
        self.assertEqual((v["generation"], v["read_at"], v["read_started"], v["err"]),
                         (g2.n, g1.read_at, g1.started_at, g2.err))

    def test_admin_publication_and_its_time_are_one_generation(self):
        src = self.lab.sources["admin"]
        cur = {"partitions": [], "broker_ids": [], "error": ""}
        with mock.patch.object(self.lab, "snapshot_cluster", return_value=cur):
            g = src.read_once()
        self.assertIs(self.lab.cluster, cur)
        self.assertIs(g.value, cur)
        self.assertEqual(self.lab.sources_view()["admin"]["read_at"], g.read_at)

    def test_reading_never_pairs_data_with_a_newer_generation(self):  # the reproduction
        old = {"partitions": [{"n": 0, "claim_read_at": 1.0}], "broker_ids": ["192.0.2.1:8080"],
               "broker_names": {"broker-1": "192.0.2.1:8080"}, "brokers": ["broker-1"]}
        self.lab.cluster = old
        src = self.lab.sources["admin"]
        g_old = src.gen
        names = Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                      reverse=lambda ip: "pulsar-crashlab-broker-1.pulsar-crashlab_default")

        def resolved(addr, role):  # an admin pass publishes while the reading does its DNS checks
            time.sleep(0.01)
            self.lab.cluster = {"partitions": [{"n": 0, "claim_read_at": 2.0}], "broker_ids": [],
                                "broker_names": {}, "brokers": []}
            return Names.resolved(names, addr, role)
        names.resolved = resolved
        with mock.patch.object(self.mod, "name_of", names):
            r = self.lab.reading()
        self.assertGreater(src.gen.n, g_old.n)  # a newer generation exists now
        self.assertEqual(r["generation"]["admin"], g_old.n)
        self.assertEqual(r["sources"]["admin"]["read_at"], g_old.read_at)
        self.assertEqual(r["sources"]["admin"]["generation"], g_old.n)
        self.assertEqual(r["partitions"][0]["claim_read_at"], 1.0)
        self.assertEqual(r["broker_ids"], {"broker-1": "192.0.2.1:8080"})

    def test_sources_view_takes_the_lock_once(self):
        got = {}

        def publisher():
            for _ in range(200):
                self.lab.sources["zookeeper"].publish({"members": []}, ok=True)
        t = threading.Thread(target=publisher)
        with self.lab.lock:
            n = self.lab.sources["zookeeper"].gen.n
            t.start()
            time.sleep(0.05)  # the publisher waits for the lock
            got = self.lab.sources_view()
        t.join()
        self.assertEqual(got["zookeeper"]["generation"], n)

    def test_frames_and_reading_name_generations(self):
        r = self.lab.reading()
        self.assertEqual(set(r["generation"]), set(self.lab.sources))
        self.assertEqual(r["generation"], self.lab.generations())

    def test_faults_history_and_options_are_one_generation(self):
        src = self.lab.sources["faults"] = self.mod.Source("faults", 1, 4, self.lab.read_faults, "faults",
                                                           lock=self.lab.lock)
        reply = {"faults": [{"label": "broker-1", "kind": "stop"}], "history": [{"label": "zk1", "ended": "expired"}],
                 "read_at": 50.0, "history_dropped": 2}
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod, "http_json", return_value=reply):
            g = src.read_once()
        self.assertEqual(self.lab.faults(), reply["faults"])
        v = self.lab.fault_history_view()
        self.assertEqual((v["history"], v["read_at"], v["history_dropped"]), (reply["history"], g.read_at, 2))
        self.assertEqual(self.lab.faults_current()["at"], 50.0)


# ---- #10: ledger events never block publication, and say only what was observed ----------------


class LedgerEventTest(LabCase):
    def test_unknown_ensemble_does_not_raise(self):  # the reproduction
        msgs = logic.ledger_events(0, {"ledger": 7}, {"ledger": 8, "ensemble": None})
        self.assertEqual(msgs, ["partition 0: newest ledger seen changed from 7 to 8"])
        for words in ("rolled", "replaced"):
            self.assertNotIn(words, msgs[0])

    def test_ensemble_count_change_is_described_as_observed(self):
        msgs = logic.ledger_events(1, {"ledger": 8, "ensemble_changes": 0},
                                   {"ledger": 8, "ensemble_changes": 1, "ensemble": ["bookie-1", "bookie-3"]})
        self.assertEqual(msgs, ["partition 1: ledger 8's metadata now lists 2 ensembles (was 1); the latest: "
                                "bookie-1, bookie-3"])
        self.assertEqual(logic.ledger_events(1, {"ledger": 8, "ensemble_changes": None},
                                             {"ledger": 8, "ensemble_changes": "x"}), [])
        self.assertEqual(logic.ledger_events(1, {"ledger": True}, {"ledger": 9}), [])

    def test_diff_with_a_bad_field_still_publishes(self):
        prev = {"partitions": [{"n": 0, "state": "owned", "owner": "broker-1", "ledger": 7}]}
        cur = {"partitions": [{"n": 0, "state": "owned", "owner": "broker-1", "ledger": 8, "ensemble": None}],
               "error": ""}
        self.lab.obs_prev = prev
        with mock.patch.object(self.lab, "snapshot_cluster", return_value=cur):
            g = self.lab.sources["admin"].read_once()
        self.assertIs(self.lab.cluster, cur)
        self.assertEqual(g.err, "")
        self.assertIn("newest ledger seen changed from 7 to 8", [e["msg"] for e in self.lab.events][-1])

    def test_a_failing_event_generator_never_blocks_publication(self):
        cur = {"partitions": [], "error": ""}
        self.lab.obs_prev = {"partitions": []}
        with mock.patch.object(self.lab, "snapshot_cluster", return_value=cur), \
                mock.patch.object(self.lab, "diff", side_effect=TypeError("bad field")):
            g = self.lab.sources["admin"].read_once()
        self.assertIs(g.value, cur)
        self.assertIn("events not generated", self.lab.events[-1]["msg"])


# ---- #11 (C9): Docker identity and label provenance ---------------------------------------------


CID = "ab" * 32


def container(name="pulsar-crashlab-broker-1", status="running", ips=("192.0.2.1",), cid=CID, inspect_age=1.0):
    return {"name": name, "status": status, "ips": list(ips) if ips is not None else None, "id": cid,
            "inspect_age_s": inspect_age}


class DockerIdentityTest(unittest.TestCase):
    DNS = "pulsar-crashlab-broker-1.pulsar-crashlab_default"

    def ident(self, containers, ip="192.0.2.1", age=1.0, dns=DNS):
        return logic.docker_identity(dns, ip, containers, age, 30.0, "broker")

    def test_bound(self):
        self.assertEqual(self.ident([container()]), {"resolved": True, "container": "pulsar-crashlab-broker-1",
                                                     "container_id": CID, "why": "", "inspect_age_s": 2.0})
        self.assertTrue(self.ident([container("pulsar-crashlab-broker-1-1")])["resolved"])

    def test_every_missing_binding_is_refused(self):
        cases = {
            "no successful read": self.ident(None),
            "inspected 31s ago": self.ident([container()], age=30.0),
            "unknown time": self.ident([container()], age=None),
            "no container": self.ident([container("pulsar-crashlab-broker-2")]),
            "2 containers": self.ident([container(), container("pulsar-crashlab-broker-1-1")]),
            "not running": self.ident([container(status="exited")]),
            "no list of its IP": self.ident([container(ips=None)]),
            "not one of": self.ident([container(ips=("192.0.2.9",))]),
            "no container id": self.ident([container(cid=None)]),
            "did not resolve": self.ident([container()], dns=None),
        }
        for words, got in cases.items():
            self.assertFalse(got["resolved"], words)
            self.assertIn(words, got["why"])

    def test_reused_dns_name_with_another_address_is_refused(self):  # the audit's concern
        got = self.ident([container(ips=("192.0.2.2",))], ip="192.0.2.1")
        self.assertFalse(got["resolved"])
        self.assertEqual(got["container_id"], CID)


@unittest.skipIf(REAL_PULSAR, "a real pulsar client is loaded")
class BrokerIdentityTest(LabCase):
    def reading(self, ptr, label="broker-1", docker=True):
        n = Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                  reverse=lambda ip: ptr if ptr else (_ for _ in ()).throw(OSError("no PTR")))
        self.lab.cluster = {"partitions": [], "broker_ids": ["192.0.2.1:8080"], "brokers": [label],
                            "broker_names": {label: "192.0.2.1:8080"}}
        self.lab.sources["versions"].publish({"docker": {"mono": time.monotonic(), "read_at": time.time(),
                                                         "containers": [container()]} if docker else None}, ok=True)
        with mock.patch.object(self.mod, "name_of", n):
            return self.lab.reading()

    def test_resolved_needs_dns_and_docker(self):
        r = self.reading("pulsar-crashlab-broker-1.pulsar-crashlab_default")
        self.assertEqual((r["broker_resolved"], r["broker_identity"]["broker-1"]["container_id"]),
                         ({"broker-1": True}, CID))
        r = self.reading("pulsar-crashlab-broker-1.pulsar-crashlab_default", docker=False)
        self.assertEqual(r["broker_resolved"], {"broker-1": False})
        self.assertIn("containers", r["broker_identity"]["broker-1"]["why"])

    def test_dns_naming_another_broker_is_refused(self):
        r = self.reading("pulsar-crashlab-broker-2.pulsar-crashlab_default")
        self.assertFalse(r["broker_resolved"]["broker-1"])
        self.assertIn("now resolves to broker-2", r["broker_identity"]["broker-1"]["why"])

    def test_last_known_label_is_never_resolved(self):
        r = self.reading(None, label="broker-1 (last known)")
        self.assertEqual(r["broker_resolved"], {"broker-1 (last known)": False})


class LabelProvenanceTest(LabCase):
    def test_owner_relabel_is_not_a_move(self):
        prev = [{"n": 0, "state": "owned", "owner": "broker-1", "last_owner": "broker-1"}]
        cur = [{"n": 0, "state": "owned", "owner": "broker-1 (last known)", "last_owner": "broker-1 (last known)"}]
        self.assertEqual(logic.owner_events(prev, cur), [])
        cur[0]["owner"] = "broker-2"
        self.assertEqual(len(logic.owner_events(prev, cur)), 1)

    def test_silent_owner_keeps_silent_across_a_relabel(self):
        states = logic.bundle_states(["a"], ["broker-1 (last known)"], {"broker-1 (last known)": None},
                                     {"a": {"last_owner": "broker-1"}})
        self.assertEqual((states["a"]["state"], states["a"]["owner"]), ("silent", "broker-1 (last known)"))

    def test_relabelled_broker_did_not_leave(self):
        bid = "192.0.2.1:8080"
        self.lab.track_brokers({"broker-1": bid}, {"broker-1": None}, {})
        prev = {"broker_ids": [bid], "broker_names": {"broker-1": bid}}
        down = self.lab.track_brokers({"broker-1 (last known)": bid}, {"broker-1 (last known)": None}, prev)
        self.assertEqual(list(down), ["broker-1 (last known)"])
        self.assertFalse([e for e in self.lab.events if "left" in e["msg"]])
        self.assertEqual(list(self.lab.orphan_view()), ["broker-1 (last known)"])
        self.lab.track_brokers({}, {}, {"broker_ids": [bid], "broker_names": {"broker-1 (last known)": bid}})
        self.assertIn("broker-1 (last known) left", self.lab.events[-1]["msg"])

    def test_joins_by_id(self):
        prev = {"broker_ids": ["192.0.2.1:8080"], "broker_names": {"broker-1": "192.0.2.1:8080"}, "partitions": []}
        cur = {"broker_ids": ["192.0.2.1:8080"], "broker_names": {"broker-1 (last known)": "192.0.2.1:8080"},
               "partitions": []}
        self.lab.diff(prev, cur)
        self.assertFalse([e for e in self.lab.events if "joined" in e["msg"]])


# ---- #16: backoff ----------------------------------------------------------------------------------


class BackoffTest(LabCase):
    def test_persistent_failure_never_overflows(self):  # the reproduction
        e = self.mod.Lab._backoff({"tries": 1024}, 0.0)
        self.assertEqual((e["tries"], e["retry_mono"]), (1025, self.mod.LEDGER_RETRY_MAX_S))
        e = self.mod.Lab._backoff({"tries": 10 ** 6}, 5.0)
        self.assertEqual(e["retry_mono"], 5.0 + self.mod.LEDGER_RETRY_MAX_S)
        self.assertEqual(self.mod.Lab._backoff({}, 0.0)["retry_mono"], self.mod.LEDGER_RETRY_S)
        self.assertEqual(self.mod.Lab._backoff({"tries": 1}, 0.0)["retry_mono"], 2 * self.mod.LEDGER_RETRY_S)


# ---- #17: a total finite predicate -----------------------------------------------------------------


class FiniteTest(LabCase):
    def test_huge_ints_are_not_finite_and_never_raise(self):  # the reproduction
        for v in (10 ** 400, -(10 ** 400)):
            self.assertFalse(logic.finite(v))
        self.assertTrue(logic.finite(10 ** 300))
        for v in (True, None, "1", float("nan"), float("inf")):
            self.assertFalse(logic.finite(v))
        self.assertEqual(logic.finite_or_none(10 ** 400, "x", errs := []), None)
        self.assertEqual(len(errs), 1)

    def test_payload_refuses_them(self):
        good = {"e": "x.1-epoch", "k": "c", "s": 1, "t": 1.0}
        self.assertIsNotNone(self.mod.payload(json.dumps(good).encode()))
        for bad in ({**good, "t": 10 ** 400}, {**good, "m": 10 ** 400}):
            self.assertIsNone(self.mod.payload(json.dumps(bad).encode()))
        self.assertIsNone(self.mod.payload(b"[" * 100000 + b"]" * 100000))  # too deep: refused, not raised

    def test_event_clock_of_a_huge_int(self):
        self.assertEqual(self.mod._clock(10 ** 400), "at an unknown time")


# ---- #18: why end-to-end latency was not measured ---------------------------------------------------


class E2eReasonTest(LabCase):
    def test_reasons_are_counted_apart(self):
        led = self.lab.ledger
        mine = {"e": led.epoch, "k": "c", "s": 1, "t": time.time()}
        c = self.mod.ConsumerApp(self.lab, 1)
        c.consumer = FakeConsumer()
        for data in ({**mine, "e": "0123456789ab.1-epoch", "m": time.monotonic()},  # another process
                     mine,  # this process, no monotonic stamp
                     {**mine, "s": 2, "m": time.monotonic() + 3600}):  # a stamp later than now
            c.handle(FakeMsg(json.dumps(data).encode()))
        self.assertEqual(self.lab.meta()["delivery"]["e2e_unmeasured"],
                         {"foreign_process": 1, "no_monotonic_stamp": 1, "clock_went_backwards": 1})
        self.assertEqual(self.lab.e2e(mine), (None, "no_monotonic_stamp"))


# ---- #19: ledger metadata schema -----------------------------------------------------------------


def md(lid=7, e=2, ens=None):
    return {"ledgerId": lid, "ensembleSize": e, "writeQuorumSize": 2, "ackQuorumSize": 2, "state": "OPEN",
            "allEnsembles": ens if ens is not None else {"0": [{"id": "b1:3181"}, {"id": "b2:3181"}]}}


class LedgerSchemaTest(LabCase):
    def test_valid(self):
        self.assertEqual(len(logic.ledger_view(md(), ledger_id=7)["segments"]), 1)

    def test_contradictions_are_schema_errors(self):
        cases = {
            "ensemble size": md(ens={"0": [{"id": "b1:3181"}]}),  # the reproduction: E=2, one member
            "distinct": md(ens={"0": ["b1:3181", "b1:3181"]}),
            "entry 0": md(ens={"5": ["b1:3181", "b2:3181"]}),
            "once each": md(ens={"0": ["b1:3181", "b2:3181"], "00": ["b1:3181", "b3:3181"]}),
            "too many": md(ens={"0": ["b1:3181", "b2:3181", "b3:3181"]}),
        }
        for words, bad in cases.items():
            with self.assertRaises(ValueError, msg=words):
                logic.ledger_view(bad)
        with self.assertRaisesRegex(ValueError, "asked for ledger 8"):
            logic.ledger_view(md(lid=7), ledger_id=8)

    def test_a_reply_for_another_ledger_is_not_this_ones(self):
        reply = {"8": md(lid=7)}
        with mock.patch.object(self.mod, "http_json", return_value=reply):
            got, err = self.lab.ledger_metadata(8)
        self.assertIsNone(got)
        self.assertIn("ledgerId is 7", err)
        with mock.patch.object(self.mod, "http_json", return_value={"7": md(lid=7)}):
            self.assertEqual(self.lab.ledger_metadata(7)[1], None)

    def test_catalog_refuses_an_impossible_ensemble(self):
        e = self.lab.catalog_entry(7, {**md(ens={"0": [{"id": "b1:3181"}]}), "customMetadata": {
            "pulsar/managed-ledger": "bGFiL2RlbW8vcGVyc2lzdGVudC9vcmRlcnMtcGFydGl0aW9uLTA="}}, time.time())
        self.assertEqual(e["kind"], "data")
        self.assertIsNone(e["view"])
        self.assertIn("ensemble size", e["error"])


if __name__ == "__main__":
    unittest.main()
