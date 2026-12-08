"""Round 9, obs side (audit round 8): classification coverage per interval (#1, C31), the frame's
age at send (#2, C32), interval clock steps (#3, C33), invalid and conflicting metrics (#4), and
connection absence over a span of sequential reads (#5, C34)."""

import json
import time
import unittest
from io import BytesIO
from unittest import mock

from pulsarlab import logic
from pulsarlab.convo import Ledger, classified
from tests.test_obs4 import LabCase
from tests.test_obs8 import NO_BOOKIES, W, FakeClock

PREFIX = "persistent://lab/demo/orders-partition-"


class StepClock(FakeClock):
    """FakeClock whose wall clock can be stepped apart from the monotonic one."""

    def __init__(self, mono=100.0):
        super().__init__(mono)
        self.step = 0.0

    def time(self):
        return W + self.mono + self.step


class TickCase(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = StepClock()
        p = mock.patch.object(self.mod, "time", self.clock)
        p.start()
        self.addCleanup(p.stop)
        self.st = {"last": dict(self.lab.life), "last_parts": {}, "last_mono": self.clock.mono,
                   "last_wall": self.clock.time(), "last_epoch": None}

    def tick(self, dns_s=0.0):
        def dns(gens, now_wall=None, now_mono=None):
            self.clock.mono += dns_s
            return dict(NO_BOOKIES)
        with mock.patch.object(self.lab, "frame_bookies", side_effect=dns):
            self.lab.tick_once(self.st)
        return self.lab.series[-1]


# ---- #1 (C31): deliveries the classifier did not check ---------------------------------------------


class ClassificationCoverageTest(TickCase):
    def deliver(self, s, epoch=None, key="k1"):
        self.lab.on_message("consumer-1", self.lab.ledger.epoch,
                            {"e": epoch or self.lab.ledger.epoch, "k": key, "s": s, "t": 0.0}, f"{PREFIX}0", 0)

    def test_untracked_deliveries_make_anomaly_counts_lower_bounds(self):  # the audit's reproduction
        self.lab.ledger = Ledger(self.lab.ledger.epoch, max_runs=0)  # the accounting limit at the first range
        for _ in range(3):
            self.lab.ledger.attempt("k1")
        self.clock.mono += 1
        for s in (1, 2, 3):
            self.deliver(s)
        cov = self.lab.ledger.coverage()
        self.assertFalse(cov["complete"])
        self.assertEqual(self.lab.ledger.n["untracked"], 2)
        p = self.tick()
        self.assertEqual((p["counts"]["recv"], p["counts"]["dups"], p["counts"]["reordered"]), (3, 0, 0))
        self.assertEqual(p["counts"]["unclassified"], 2)
        self.assertIs(p["anomalies_lower_bound"], True)
        self.assertNotIn("unclassified", {k for k in p if k != "counts"})  # a count, no rate
        self.assertEqual(self.lab.counters("consumer-1")["unclassified"], 2)

    def test_foreign_epoch_deliveries_are_unclassified(self):  # the sweep: the foreign-epoch seam
        self.lab.ledger.attempt("k1")
        self.clock.mono += 1
        self.deliver(1, epoch="an-earlier-epoch")
        self.deliver(1, key="never-attempted")  # this epoch, a conversation it never sent: foreign too
        p = self.tick()
        self.assertEqual((p["counts"]["recv"], p["counts"]["unclassified"]), (2, 2))
        self.assertIs(p["anomalies_lower_bound"], True)

    def test_fully_classified_interval_is_exact(self):
        for _ in range(2):
            self.lab.ledger.attempt("k1")
        self.clock.mono += 1
        self.deliver(2)
        self.deliver(1)  # first delivered after a later message
        self.deliver(1)  # and again: a late duplicate
        p = self.tick()
        self.assertEqual((p["counts"]["recv"], p["counts"]["reordered"], p["counts"]["dups"],
                          p["counts"]["unclassified"]), (3, 1, 1, 0))
        self.assertIs(p["anomalies_lower_bound"], False)

    def test_unknown_coverage_is_null(self):
        point, _ = self.lab.rates({**self.lab.life, "recv": 5}, 1.0)
        self.assertIsNone(point["counts"]["unclassified"])
        self.assertIsNone(point["anomalies_lower_bound"])

    def test_classified_is_positive(self):
        self.assertTrue(classified(frozenset()))
        self.assertTrue(classified(frozenset({"dup", "dup_reorder"})))
        for flags in ({"foreign"}, {"untracked"}, {"something-new"}):
            self.assertFalse(classified(frozenset(flags)))


# ---- #3 (C33): a wall-clock step inside an interval is stated at its point -------------------------------


class ClockStepTest(TickCase):
    def test_steady_clocks_step_zero(self):
        self.clock.mono += 1
        p = self.tick()
        self.assertEqual((p["t_from"], p["t_to"], p["dt"], p["clock_step_s"]), (W + 100, W + 101, 1.0, 0.0))

    def test_a_step_within_the_interval_is_measured(self):  # the audit's t_from=100, t_to=110, dt=1 shape
        self.clock.mono += 1
        self.tick()
        self.clock.mono += 1
        self.clock.step = 9.0  # the wall clock jumps 9 s forward inside the second interval
        p = self.tick()
        self.assertEqual(p["dt"], 1.0)
        self.assertEqual(p["t_to"] - p["t_from"], 10.0)
        self.assertEqual(p["clock_step_s"], 9.0)
        self.clock.mono += 1
        self.clock.step = 0.0  # and back
        self.assertEqual(self.tick()["clock_step_s"], -9.0)

    def test_dns_delay_is_not_a_clock_step(self):  # slow publication moves published_at, not the interval
        self.clock.mono += 1
        self.tick(dns_s=4)
        self.clock.mono += 1
        p = self.tick()
        self.assertEqual((p["dt"], p["clock_step_s"]), (5.0, 0.0))


# ---- #2 (C32): every message states its frame's age when built ------------------------------------------


class FrameAgeTest(TickCase):
    def test_publication_delay_is_in_the_age(self):  # the audit's frame.t=1000, published 4 s later
        self.assertIsNone(self.lab.stream(True, 0)["age_s"])  # no frame yet
        self.clock.mono += 1
        self.tick(dns_s=4)
        msg = self.lab.stream(False, 0)
        self.assertEqual(msg["frames"][-1]["t"], W + 101)
        self.assertEqual(msg["series"][-1]["published_at"], W + 105)
        self.assertEqual(msg["age_s"], 4.0)

    def test_a_retained_frame_on_reconnect_carries_its_true_age(self):
        self.clock.mono += 1
        self.tick()
        self.clock.mono += 30  # the tick stalls; a page reconnects
        msg = self.lab.stream(True, 0)
        self.assertEqual((msg["frames"][-1]["t"], msg["age_s"]), (W + 101, 30.0))

    def test_state_reply_has_its_own_age(self):
        def dns(gens, now_wall=None, now_mono=None):
            self.clock.mono += 2
            return dict(NO_BOOKIES)
        with mock.patch.object(self.lab, "frame_bookies", side_effect=dns):
            got = self.lab.state(0)
        self.assertEqual((got["t"], got["age_s"]), (W + 100, 2.0))

    def test_the_written_stream_message_is_aged_after_serializing(self):
        self.clock.mono += 1
        self.tick()
        self.clock.mono += 1
        self.mod.LAB = self.lab
        real = self.mod.to_json

        def slow_json(obj):  # serializing the message takes 2 s
            self.clock.mono += 2
            return real(obj)
        out = []

        class Out(BytesIO):
            def write(self, b):
                out.append(bytes(b))
                if b.startswith(b"data: "):
                    raise OSError("tab closed")
                return len(b)
        h = mock.Mock(wfile=Out())
        with mock.patch.object(self.mod, "to_json", side_effect=slow_json):
            self.mod.Handler.stream(h)
        body = json.loads(out[-1][len(b"data: "):])
        self.assertEqual(body["age_s"], 3.0)  # 1 s before the message was built, 2 s serializing it
        self.assertEqual(json.loads(self.mod.with_age(b"{}", None)), {"age_s": None})


# ---- #4: an invalid or conflicting metric never survives as a valid one -----------------------------------


SUB_LABEL = ',subscription="lab"'


def metrics(*lines):
    return "\n".join(f'{m}{{topic="{PREFIX}0"{SUB_LABEL if sub else ""}}} {v}' for m, sub, v in lines)


OK = (("pulsar_rate_in", False, "1.5"), ("pulsar_rate_out", False, "1.5"), ("pulsar_producers_count", False, "1"),
      ("pulsar_subscription_consumers_count", True, "2"))


class MetricValidityTest(unittest.TestCase):
    def stats(self, *extra):
        got = logic.topic_metrics(metrics(*OK, *extra), PREFIX, "lab")
        p = {"n": 0, "state": "owned", "owner": "broker-1"}
        logic.partition_stats(p, {"broker-1": {"parts": got, "read_at": 200.0, "mono": 50.0, "error": None}}, {})
        return got[0], p

    def assert_unadmitted(self, p):
        inv = {"partitions_known": True, "count": 1, "error": None, "read_at": 1.0}
        self.assertFalse(p["fresh"])
        self.assertTrue(p["stats_error"])
        self.assertIsNone(logic.total_backlog([p], inv, now_mono=51.0, max_age=4))

    def test_a_non_finite_duplicate_invalidates_the_earlier_value(self):  # the audit's reproduction
        v, p = self.stats(("pulsar_subscription_back_log", True, "7"), ("pulsar_subscription_back_log", True, "NaN"))
        self.assertIsNone(v["backlog"])
        self.assertEqual(v["invalid"], ["pulsar_subscription_back_log"])
        self.assertIn("non-finite", p["stats_error"])
        self.assert_unadmitted(p)

    def test_a_zero_with_an_invalid_duplicate_is_not_a_fresh_zero(self):
        v, p = self.stats(("pulsar_subscription_back_log", True, "0"), ("pulsar_subscription_back_log", True, "+Inf"))
        self.assertIsNone(p["backlog"])
        self.assert_unadmitted(p)

    def test_conflicting_duplicates_are_invalid(self):
        v, p = self.stats(("pulsar_subscription_back_log", True, "7"), ("pulsar_subscription_back_log", True, "0"))
        self.assertIsNone(v["backlog"])
        self.assertIn("conflicting", v["invalid_why"]["pulsar_subscription_back_log"])
        self.assert_unadmitted(p)

    def test_identical_duplicates_are_one_value(self):
        v, p = self.stats(("pulsar_subscription_back_log", True, "7"), ("pulsar_subscription_back_log", True, "7.0"))
        self.assertEqual((v["backlog"], v["invalid"], p["fresh"], p["stats_error"]), (7, [], True, None))
        inv = {"partitions_known": True, "count": 1, "error": None, "read_at": 1.0}
        self.assertEqual(logic.total_backlog([p], inv, now_mono=51.0, max_age=4), 7)

    def test_a_fractional_count_is_not_truncated(self):  # int(0.4) == 0
        v, p = self.stats(("pulsar_subscription_back_log", True, "0.4"))
        self.assertIsNone(v["backlog"])
        self.assertIn("not a non-negative integer", v["invalid_why"]["pulsar_subscription_back_log"])
        self.assert_unadmitted(p)
        for bad in ("-1", "2.5"):
            v, _ = self.stats(("pulsar_subscription_back_log", True, "0"), ("pulsar_producers_count", False, bad))
            self.assertIsNone(v["publishers"])

    def test_blocked_must_be_zero_or_one(self):
        v, p = self.stats(("pulsar_subscription_back_log", True, "0"),
                          ("pulsar_subscription_blocked_on_unacked_messages", True, "0.5"))
        self.assertIsNone(v["blocked"])
        self.assert_unadmitted(p)  # an invalid optional field fails the whole reading
        v, p = self.stats(("pulsar_subscription_back_log", True, "0"),
                          ("pulsar_subscription_blocked_on_unacked_messages", True, "1"))
        self.assertIs(v["blocked"], True)
        self.assertTrue(p["fresh"])

    def test_a_negative_rate_is_invalid(self):
        v, _ = self.stats(("pulsar_subscription_back_log", True, "0"), ("pulsar_rate_in", False, "-3"))
        self.assertIsNone(v["rate_in"])

    def test_drain_admission_sees_the_error(self):
        mod = __import__("tests.test_convo", fromlist=["load_lab"]).load_lab()
        _, p = self.stats(("pulsar_subscription_back_log", True, "7"), ("pulsar_subscription_back_log", True, "NaN"))
        cluster = {"readings": {"partition_count": {"read_at": 1.0, "error": None}}, "partitions": [p]}
        backlog, why, _ = mod.drain_inventory(cluster, set())
        self.assertIsNone(backlog)
        self.assertTrue(why)

    def test_zookeeper_and_bookie_counts(self):  # the sweep: the same class elsewhere
        z = logic.zk_stats({"znode_count": 10.4, "global_sessions": 3.0, "outstanding_requests": -1.0,
                            "avg_latency": 0.5})
        self.assertEqual((z["znodes"], z["sessions"], z["outstanding"]), (None, 3, None))
        self.assertIn("znode_count", z["stats_error"])
        m = logic.parse_mntr("zk_server_state\tleader\nzk_ephemerals_count\t4\nzk_ephemerals_count\t5\n")
        self.assertIsNone(logic.count_of(m["ephemerals_count"]))
        self.assertEqual(logic.count_of(4.0), 4)
        line = 'bookkeeper_server_ADD_ENTRY_count{{success="true",thread="{}"}} {}'
        self.assertIsNone(logic.bookie_adds("\n".join([line.format(0, "3"), line.format(1, "0.4")])))
        self.assertEqual(logic.bookie_adds("\n".join([line.format(0, "3"), line.format(1, "4")])), 7)


# ---- #5 (C34): sequential connection lists show non-listing over a span, not disconnection ------------------


class ConnsSpanTest(LabCase):
    def read(self, replies):
        hosts = [f"zk{i}:2181" for i in range(len(replies))]

        def word(cmd, hp, timeout=1.0):
            time.sleep(0.01)
            return replies[hosts.index(hp)]
        with mock.patch.object(self.mod, "ZK_HOSTS", hosts), mock.patch.object(self.mod, "zk_word", side_effect=word), \
                mock.patch.object(self.mod, "cons_sessions", side_effect=lambda r: r):
            return self.mod.Lab.read_conns([{"name": f"zookeeper-{i + 1}", "serving": True}
                                            for i in range(len(replies))])

    def test_absence_is_dated_by_the_span(self):  # the audit's moving session: listed by none of three reads
        before = time.time()
        got = self.read([set(), {"0x1"}, set()])
        after = time.time()
        c = got["connected"]
        moved = c("0x9")
        self.assertIs(moved["connected"], False)  # the rule is unchanged: every list read, none listed it
        self.assertTrue(before <= got["conns_from"] < got["conns_read_at"] < got["conns_to"] <= after)
        self.assertEqual((moved["conns_from"], moved["conns_to"]), (got["conns_from"], got["conns_to"]))
        listed = c("0x1")  # affirmative: its own member and read
        self.assertEqual((listed["connected"], listed["connected_by"]), (True, "zookeeper-2"))
        self.assertLess(listed["connected_at"], got["conns_to"])
        self.assertEqual((listed["conns_from"], listed["conns_to"]), (got["conns_from"], got["conns_to"]))
        self.assertIn("conns_from", self.mod.CONNS_KEYS)
        self.assertIn("conns_to", self.mod.CONNS_KEYS)

    def test_no_list_read_has_no_span(self):
        hosts = ["zk0:2181"]
        with mock.patch.object(self.mod, "ZK_HOSTS", hosts), \
                mock.patch.object(self.mod, "zk_word", side_effect=OSError("refused")):
            got = self.mod.Lab.read_conns([{"name": "zookeeper-1", "serving": True}])
        self.assertEqual((got["conns_from"], got["conns_to"]), (None, None))
        self.assertIsNone(got["connected"]("0x1")["connected"])

    def test_vanished_registration_event_claims_no_disconnection(self):
        member = {"name": "zookeeper-1", "reachable": True, "serving": True, "state": "leader", "mntr_read_at": W}
        prev = {"members": [member], "quorum": True, "regs": {"broker-1": {"id": "b1", "connected": False,
                                                                            "conns_from": W, "conns_to": W + 1}}}
        tree = {"brokers": [], "bookies": [], "bookies_readonly": [], "bundles": []}
        conns = {"conns_read_at": W, "conns_started_at": W, "conns_member": ["zookeeper-1"], "conns_err": None,
                 "conns_from": W, "conns_to": W, "connected": lambda sid: {}}
        with mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181"]), \
                mock.patch.object(self.lab, "zk_member", return_value=(dict(member), {"ephemerals_count": 0.0})), \
                mock.patch.object(self.mod, "zk_word", return_value=""), \
                mock.patch.object(self.mod, "parse_zk_dump", return_value={}), \
                mock.patch.object(self.mod, "parse_mntr", return_value={"ephemerals_count": 0.0}), \
                mock.patch.object(self.mod.logic, "dump_complete"), \
                mock.patch.object(self.lab, "read_conns", return_value=conns), \
                mock.patch.object(self.mod, "zk_tree", return_value=tree):
            zk = self.lab.read_zk(prev)
        self.assertEqual((zk["conns_from"], zk["conns_to"]), (W, W))
        msg = next(e["msg"] for e in self.lab.events if "no longer in ZooKeeper's dump" in e["msg"])
        self.assertNotIn("with no connection", msg)
        self.assertIn("does not establish it was disconnected", msg)
        self.assertIn("connection lists read between", msg)


if __name__ == "__main__":
    unittest.main()
