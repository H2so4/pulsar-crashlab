"""Round 8, obs side (audit round 7): the counter snapshot and its interval taken together before
DNS (#1), bundle lookups dated inside their worker (#2), backlog observation provenance (#3, C28),
frames built from their captured generations only (#4), explicit mutation outcome (#5, C29), failed
registry and port reads leave bookie membership unknown (#6), a failed dump read is never erased
from lock evidence (#7), unread connection lists leave absence unknown (#8), ephemerals dated by
their own mntr (#13)."""

import http.client
import inspect
import json
import threading
import time
import unittest
import urllib.error
from http.server import ThreadingHTTPServer
from io import BytesIO
from types import SimpleNamespace
from unittest import mock

from pulsarlab import logic
from pulsarlab.logic import Names
from tests import test_obs4
from tests.test_obs4 import LabCase
from tests.test_obs5 import MNTR, SRVR

B = "192.0.2.11:3181"
W = 1_700_000_000.0  # the fake clock's wall offset


def no_dns():
    return Names(forward=lambda h: (_ for _ in ()).throw(OSError("no")),
                 reverse=lambda ip: (_ for _ in ()).throw(OSError("no PTR")))


class FakeClock:
    """Stands in for the time module inside lab.py: monotonic and wall move together, by hand."""

    def __init__(self, mono=100.0):
        self.mono = mono

    def monotonic(self):
        return self.mono

    def time(self):
        return W + self.mono

    def sleep(self, s):
        self.mono += s


NO_BOOKIES = {"bookies": [], "bookie_ids": [], "bookie_facts": {}, "bookie_names": {}}


# ---- #1: the counters and both clocks are one measurement, taken before DNS ------------------------


class TickMeasurementTest(LabCase):
    def setUp(self):
        super().setUp()
        self.clock = FakeClock()
        p = mock.patch.object(self.mod, "time", self.clock)
        p.start()
        self.addCleanup(p.stop)
        self.st = {"last": dict(self.lab.life), "last_parts": {}, "last_mono": self.clock.mono,
                   "last_wall": self.clock.time(), "last_epoch": None}

    def second(self, acks=1):
        self.clock.mono += 1
        self.lab.life["acked"] += acks

    def test_slow_dns_never_moves_counts_into_the_wrong_interval(self):  # the audit's 4 s reproduction
        def slow_dns(gens, now_wall=None, now_mono=None):
            for _ in range(4):  # one acknowledgement a second while DNS takes 4 s
                self.second()
            return dict(NO_BOOKIES)
        with mock.patch.object(self.lab, "frame_bookies", side_effect=slow_dns):
            self.second()
            self.lab.tick_once(self.st)
        with mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
            self.second()
            self.lab.tick_once(self.st)
        p1, p2 = list(self.lab.series)
        self.assertEqual((p1["t"], p1["dt"], p1["counts"]["acked"], p1["acked"]), (W + 101, 1.0, 1, 1.0))
        self.assertEqual((p2["t"], p2["dt"], p2["counts"]["acked"], p2["acked"]), (W + 106, 5.0, 5, 1.0))
        # explicit, touching, non-overlapping intervals; publication lagged the measurement
        self.assertEqual((p1["t_from"], p1["t_to"]), (W + 100, W + 101))
        self.assertEqual((p2["t_from"], p2["t_to"]), (W + 101, W + 106))
        self.assertEqual(p1["published_at"], W + 105)
        # the frame is dated by the same measurement, and its bookies were added after labelling
        f1 = self.lab.frames[0]
        self.assertEqual(f1["t"], W + 101)
        self.assertEqual(f1["cluster"]["bookie_ids"], [])

    def test_frame_bookie_ages_are_at_the_measurement(self):
        seen = {}

        def dns(gens, now_wall=None, now_mono=None):
            seen.update(wall=now_wall, mono=now_mono)
            self.clock.mono += 3
            return dict(NO_BOOKIES)
        with mock.patch.object(self.lab, "frame_bookies", side_effect=dns):
            self.second()
            self.lab.tick_once(self.st)
        self.assertEqual(seen, {"wall": W + 101, "mono": 101.0})


# ---- #2: a bundle lookup is dated inside its worker ---------------------------------------------------


class BundleStampTest(LabCase):
    def test_a_fast_lookup_is_not_dated_by_a_slow_one(self):  # the reproduction
        def get(path, text=False, timeout=2.0):
            if "partition-0/" in path:
                time.sleep(0.4)  # partition 0 is slow, partition 1 answers at once
            return "a_b"
        with mock.patch.object(self.lab, "get", side_effect=get):
            t0, m0 = time.time(), time.monotonic()
            self.lab.refresh_bundles(2, {"a_b"})
        at, mono = self.lab.part_bundle_at, self.lab.part_bundle_mono
        self.assertLess(at[1] - t0, 0.3)
        self.assertGreaterEqual(at[0] - t0, 0.4)
        self.assertLess(mono[1] - m0, 0.3)
        self.assertGreaterEqual(mono[0] - m0, 0.4)
        # the aggregate sub-reading is dated separately, when the last lookup is in
        self.assertGreaterEqual(self.lab.readings["part_bundle"]["read_at"], at[0])
        self.assertEqual(self.lab.bundle_of(1, {"a_b"}, t0 - 5, None)["bundle_lookup_at"], at[1])

    def test_a_failed_lookup_keeps_its_old_stamp(self):
        self.lab.part_bundle, self.lab.part_bundle_at, self.lab.part_bundle_mono = {0: "a_b"}, {0: 5.0}, {0: 1.0}
        with mock.patch.object(self.lab, "get", side_effect=OSError("down")):
            self.lab.refresh_bundles(1, {"a_b"})
        self.assertEqual((self.lab.part_bundle_at[0], self.lab.part_bundle_mono[0]), (5.0, 1.0))
        self.assertIn("down", self.lab.part_bundle_err[0])


# ---- #3 (C28): a backlog point says when its backlog was read, and from which generation -------------


def admin_value(stats_at: list, mono: float):
    parts = [{"n": n, "fresh": True, "backlog": 10 * (n + 1), "stats_read_at": at, "stats_read_mono": mono,
              "stats_from": "broker-1"} for n, at in enumerate(stats_at)]
    return {"partitions": parts, "backlog_precise": True,
            "inventory": {"partitions_known": True, "count": len(parts), "error": None, "read_at": 1.0}}


class BacklogProvenanceTest(LabCase):
    def test_point_carries_the_read_span_and_generation(self):
        now = time.monotonic()
        g = self.lab.sources["admin"].publish(admin_value([50.0, 48.5], now), ok=True)
        got = self.lab.backlog_point(g, time.time(), now)
        self.assertEqual((got["backlog"], got["backlog_from"], got["backlog_to"], got["backlog_gen"]),
                         (30, 48.5, 50.0, g.n))
        self.assertIs(got["backlog_precise"], True)

    def test_a_repeated_generation_is_the_same_reading(self):
        now = time.monotonic()
        g = self.lab.sources["admin"].publish(admin_value([50.0, 50.0], now), ok=True)
        a = self.lab.backlog_point(g, time.time(), now)
        b = self.lab.backlog_point(g, time.time() + 1, now + 1)  # the next second, same generation
        self.assertEqual((a["backlog_gen"], a["backlog_to"]), (b["backlog_gen"], b["backlog_to"]))

    def test_all_null_without_a_backlog(self):
        now = time.monotonic()
        v = admin_value([50.0, 50.0], now)
        v["partitions"][1]["backlog"] = None
        g = self.lab.sources["admin"].publish(v, ok=True)
        got = self.lab.backlog_point(g, time.time(), now)
        self.assertEqual(got, dict.fromkeys(("backlog", "backlog_precise", "backlog_from", "backlog_to",
                                             "backlog_gen")))

    def test_series_points_carry_c28(self):
        clock = FakeClock(time.monotonic())
        with mock.patch.object(self.mod, "time", clock):
            g = self.lab.sources["admin"].publish(admin_value([clock.time() - 1, clock.time() - 2], clock.mono),
                                                  ok=True)
            st = {"last": dict(self.lab.life), "last_parts": {}, "last_mono": clock.mono,
                  "last_wall": clock.time(), "last_epoch": None}
            with mock.patch.object(self.lab, "frame_bookies", return_value=dict(NO_BOOKIES)):
                clock.mono += 1
                self.lab.tick_once(st)
                clock.mono += 1
                self.lab.tick_once(st)
        p1, p2 = list(self.lab.series)
        for p in (p1, p2):
            self.assertEqual((p["backlog"], p["backlog_gen"]), (30, g.n))
            self.assertEqual((p["backlog_from"], p["backlog_to"]), (W + clock.mono - 2 - 2, W + clock.mono - 2 - 1))
        self.assertGreater(p2["t"], p2["backlog_to"])  # published later than it was read


# ---- #4: every frame field from the frame's captured generations ---------------------------------------


class CapturedFrameTest(LabCase):
    def test_internals_and_assignment_come_from_the_capture(self):  # the reproduction
        now = time.monotonic()
        part = {"n": 0, "subs": [{"name": "consumer-1"}], "subs_read_mono": now, "subs_error": None}
        inv = {"partitions_known": True, "count": 1, "error": None, "read_at": 1.0}
        self.lab.sources["admin"].publish({"partitions": [part], "inventory": inv}, ok=True)
        self.lab.sources["ledger metadata"].publish({"detail": ["old"], "coverage": {"listed": 1}}, ok=True)
        self.lab.sources["zookeeper"].publish({"registry": {"read_at": 1.0}, "members": []}, ok=True)
        self.lab.sources["bookie nodes"].publish([{"id": "old"}], ok=True)
        with self.lab.lock:
            gens = {name: s.gen for name, s in self.lab.sources.items()}
        # newer generations arrive while the frame is built (the DNS interval)
        self.lab.sources["admin"].publish({"partitions": [{**part, "subs": []}], "inventory": inv}, ok=True)
        self.lab.sources["ledger metadata"].publish({"detail": ["new"], "coverage": {"listed": 2}}, ok=True)
        self.lab.sources["zookeeper"].publish({"registry": {"read_at": 2.0}, "members": []}, ok=True)
        self.lab.sources["bookie nodes"].publish([{"id": "new"}], ok=True)
        self.lab.apps.append(SimpleNamespace(name="consumer-1", role="consumer", connected=True, status="ok",
                                             conn_at=1.0, conn_err="", reconnects=0, inflight=0,
                                             down_secs=lambda: 0, lifecycle_view=lambda: {}))
        self.lab.c["consumer-1"] = {"by_part": {}}
        with self.lab.lock:
            f = self.lab.frame_view(gens, None, time.time(), now)
        i = f["cluster"]["internals"]
        self.assertEqual((i["ledgers"], i["ledger_coverage"], i["zk_registry"], i["bookies"]),
                         (["old"], {"listed": 1, "listed_age_s": None, "listing_failed_age_s": None,
                                    "source_error": None},
                          {"read_at": 1.0, "read_age_s": None, "conns_read_age_s": None, "conns_started_age_s": None,
                           "conns_from_age_s": None, "conns_to_age_s": None},
                          [{"id": "old"}]))
        self.assertEqual(f["clients"][0]["assigned"], [0])  # the captured admin generation's consumer list
        self.assertEqual(f["generation"]["admin"], gens["admin"].n)


# ---- #5 (C29): every change error says whether anything changed ---------------------------------------


class Resp(BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class ChangeOutcomeTest(LabCase):
    def setUp(self):
        super().setUp()
        self.mod.LAB = self.lab
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), self.mod.Handler)
        self.srv.daemon_threads = True
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)
        self.ends = []
        orig = self.lab.runs.intervention_end

        def end(x, outcome, reply=None, error=""):
            self.ends.append((outcome, (reply or {}).get("mutated")))
            return orig(x, outcome, reply, error)
        p = mock.patch.object(self.lab.runs, "intervention_end", side_effect=end)
        p.start()
        self.addCleanup(p.stop)

    def post(self, path, body: dict):
        c = http.client.HTTPConnection("127.0.0.1", self.srv.server_address[1], timeout=10)
        c.request("POST", path, json.dumps(body), {"Host": "127.0.0.1", "Content-Type": "application/json"})
        r = c.getresponse()
        got = r.status, json.loads(r.read() or b"null")
        c.close()
        return got

    @staticmethod
    def admin_reply(status, raw: bytes):
        resp = Resp(raw)
        resp.status = status
        return mock.patch("pulsarlab.admin.NO_REDIRECT.open", return_value=resp)

    def test_accepted_unload_with_an_unreadable_reply_is_mutated(self):  # the audit's verified path
        with self.admin_reply(204, b"{not json"):
            code, got = self.post("/api/action", {"action": "unload_namespace"})
        self.assertIs(got["mutated"], True)
        self.assertEqual(self.ends, [("failed", True)])  # never "refused"
        self.assertNotEqual(code, 200)

    def test_an_admin_refusal_status_is_not_known_to_be_harmless(self):
        err = urllib.error.HTTPError("http://a", 500, "err", {}, BytesIO(b"boom"))
        with mock.patch("pulsarlab.admin.NO_REDIRECT.open", side_effect=err):
            code, got = self.post("/api/action", {"action": "unload_partition", "partition": 1})
        self.assertEqual(code, 502)
        self.assertIsNone(got["mutated"])
        self.assertEqual(self.ends, [("failed", None)])

    def test_validation_before_the_mark_is_a_refusal(self):
        code, got = self.post("/api/action", {"action": "explode"})
        self.assertEqual((code, got["mutated"]), (400, False))
        code, got = self.post("/api/action", {"action": "unload_partition", "partition": "x"})
        self.assertEqual((code, got["mutated"]), (400, False))
        code, got = self.post("/api/workload", {"rate": 0})
        self.assertEqual((code, got["mutated"]), (400, False))
        with mock.patch.object(self.mod, "OPS_URL", ""):
            code, got = self.post("/api/fault", {"what": "broker", "n": 1, "kind": "stop"})
        self.assertEqual((code, got["mutated"]), (400, False))
        self.assertEqual(self.ends, [("refused", False)] * 4)

    def test_busy_before_any_change_is_a_refusal_and_after_a_pause_is_mutated(self):
        with self.lab.lock:
            self.lab.draining = True
        code, got = self.post("/api/workload", {"rate": 5})
        self.assertEqual((code, got["mutated"]), (409, False))
        with self.lab.lock:
            self.lab.draining = False
        # a producer count change pauses the producers, then one does not acknowledge
        self.lab.apps.append(self.mod.ProducerApp.__new__(self.mod.ProducerApp))
        with mock.patch.object(self.lab, "hold_producers",
                               side_effect=lambda why: (self.mod.change_made(),
                                                        {"unacknowledged": ["producer-1"]})[1]), \
                mock.patch.object(self.lab, "release_producers"):
            code, got = self.post("/api/workload", {"producers": 3})
        self.assertEqual((code, got["mutated"]), (409, True))  # "another change in progress" would be false
        self.assertEqual(self.ends, [("refused", False), ("failed", True)])

    def test_ops_unreachable_after_the_mark_is_unknown_and_restore_is_unmarked(self):
        with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=OSError("refused")):
            code, got = self.post("/api/restore", {"what": "broker", "n": 1})
        self.assertEqual((code, got["mutated"]), (502, None))
        self.assertNotIn("broker-1", self.lab.restored)  # the bookkeeping of a failed restore is undone
        self.assertEqual(self.ends, [("failed", None)])

    def test_ops_mutated_passes_through(self):
        for said, outcome in ((False, "refused"), (True, "failed"), (None, "failed")):
            body = {"error": "no", **({} if said is None else {"mutated": said})}
            err = urllib.error.HTTPError("http://ops/fault", 409, "err", {}, BytesIO(json.dumps(body).encode()))
            with mock.patch.object(self.mod, "OPS_URL", "http://ops"), \
                    mock.patch.object(self.mod.NO_REDIRECT, "open", side_effect=err):
                code, got = self.post("/api/fault", {"what": "broker", "n": 1, "kind": "stop"})
            self.assertEqual((code, got["mutated"]), (409, said))
            self.assertEqual(self.ends[-1], (outcome, said))

    def test_no_mark_outside_a_request(self):
        self.assertIsNone(self.mod.Mutation.current())
        self.mod.change_made()  # a guided run's own change: nothing to mark, no error

    def test_outcome_table(self):
        m = self.mod.Mutation()
        self.assertIs(m.outcome(), False)
        m.begun = True
        self.assertIsNone(m.outcome())
        m.helper = False
        self.assertIs(m.outcome(), False)
        m.changed = True
        self.assertIs(m.outcome(), True)


# ---- #6: a failed registry or port read never makes a bookie gone --------------------------------------


class BookieMembershipTest(LabCase):
    def setUp(self):
        super().setUp()
        p = mock.patch.object(self.mod, "name_of", no_dns())
        p.start()
        self.addCleanup(p.stop)

    def test_a_failed_registry_read_keeps_the_bookie(self):  # the reproduction
        src = self.lab.sources["bookie registry"]
        src.publish([], ok=True)  # an earlier read without it
        src.fn = lambda prev: (_ for _ in ()).throw(OSError("registry failed"))
        src.read_once()  # the latest read failed, within the source's age limit
        self.lab.sources["bookie ports"].publish(
            {B: {"open": False, "err": None, "read_at": time.time(), "mono": time.monotonic()}}, ok=True)
        with self.lab.lock:
            gens = {name: s.gen for name, s in self.lab.sources.items()}
        got = self.lab.frame_bookies(gens)
        f = got["bookie_facts"]["192.0.2.11"]
        self.assertEqual((f["registered"], f["reachable"]), (None, False))
        self.assertIn("registry failed", f["rw_err"])
        self.assertEqual(got["bookie_ids"], [B])  # drawn, as unknown
        shown, _ = self.lab.bookie_view()
        self.assertEqual(shown, [B])

    def test_a_failed_port_read_keeps_the_bookie(self):
        self.lab.sources["bookie registry"].publish([], ok=True)  # current: not registered
        src = self.lab.sources["bookie ports"]
        src.publish({B: {"open": False, "err": None, "read_at": time.time(), "mono": time.monotonic()}}, ok=True)
        src.fn = lambda prev: (_ for _ in ()).throw(OSError("probe pool broken"))
        src.read_once()
        shown, facts = self.lab.bookie_view()
        self.assertEqual(shown, [B])
        self.assertIsNone(facts["192.0.2.11"]["reachable"])

    def test_two_current_negatives_still_drop_it(self):
        self.lab.sources["bookie registry"].publish([], ok=True)
        self.lab.sources["bookie ports"].publish(
            {B: {"open": False, "err": None, "read_at": time.time(), "mono": time.monotonic()}}, ok=True)
        self.assertEqual(self.lab.bookie_view()[0], [])


class LedgerKeptTest(unittest.TestCase):
    """The same class as #6 in the admin pass: ledger metadata kept after a failed read is not current."""

    def setUp(self):
        self.h = test_obs4.InventoryTest("test_startup_is_unread_not_empty")  # its admin-pass harness
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.lab, self.observe = self.h.lab, self.h.observe

    def test_a_failed_ledger_read_marks_the_kept_reading(self):
        src = self.lab.sources["ledger metadata"]
        src.publish({"summary": {0: {"ledger": 7, "ledger_read_at": time.time(), "ledger_error": None}}}, ok=True)
        src.fn = lambda prev: (_ for _ in ()).throw(OSError("bookie http down"))
        src.read_once()
        p0, p1 = self.observe()["partitions"]
        self.assertEqual(p0["ledger"], 7)
        self.assertIn("bookie http down", p0["ledger_error"])
        self.assertNotIn("bookie http down", p1["ledger_error"] or "")


# ---- #7: the latest dump failure stays on the lock evidence ---------------------------------------------


class LockErrTest(unittest.TestCase):
    def test_a_young_retained_dump_after_a_failure_is_history(self):  # the reproduction
        st = {"r": {"state": logic.OWNED, "owner": "broker-1", "last_owner": "broker-1", "holders": ["broker-1"]}}
        claims = {"broker-1": {"at": 100.0, "mono": 100.0}}
        got = logic.lock_check(st, [{"range": "r", "owner_id": "b2"}], {"at": 99.0, "mono": 99.0}, claims,
                               {"broker-1": "b1", "broker-2": "b2"}, 100.0, 6.0, "latest dump failed")["r"]
        self.assertIs(got["lock_known"], False)
        self.assertIn("latest dump failed", got["lock_err"])
        self.assertEqual(got["state"], logic.OWNED)  # a lock that is not current decides nothing
        self.assertIsNone(got["lock_read_at"])
        self.assertEqual(got["lock_last"], {"listed": True, "owner_id": "b2", "owner": "broker-2", "read_at": 99.0})

    def test_an_error_free_young_dump_is_current(self):
        st = {"r": {"state": logic.OWNED, "owner": "broker-1", "last_owner": "broker-1", "holders": ["broker-1"]}}
        got = logic.lock_check(st, [{"range": "r", "owner_id": "b1"}], {"at": 99.0, "mono": 99.0},
                               {"broker-1": {"at": 100.0, "mono": 100.0}}, {"broker-1": "b1"}, 100.0, 6.0)["r"]
        self.assertEqual((got["lock_known"], got["lock_err"], got["lock_read_at"]), (True, None, 99.0))
        self.assertEqual(got["lock_last"]["read_at"], 99.0)


class LockRouteTest(LabCase):
    def test_where_keeps_the_failure_and_the_history(self):
        last = {"listed": True, "owner_id": "b1", "owner": "broker-1", "read_at": 99.0}
        self.lab.cluster = {"partitions": [{"n": 0, "state": "owned", "owner": "broker-1", "lock_known": False,
                                            "lock_err": "the latest ZooKeeper dump read failed (x)",
                                            "lock_last": last}]}
        w = self.lab.where(0)
        self.assertIn("dump read failed", w["lock_err"])
        self.assertEqual(w["lock_last"], last)
        self.assertEqual(self.lab.reading()["partitions"][0]["lock_last"], last)


# ---- #8: an unread connection list leaves absence unknown ------------------------------------------------


class ConnsUnreadTest(LabCase):
    def read(self, serving, replies):
        hosts = [f"zk{i}:2181" for i in range(len(serving))]

        def word(cmd, hp, timeout=1.0):
            time.sleep(0.01)
            return replies[hosts.index(hp)]
        with mock.patch.object(self.mod, "ZK_HOSTS", hosts), mock.patch.object(self.mod, "zk_word", side_effect=word), \
                mock.patch.object(self.mod, "cons_sessions", side_effect=lambda r: r):
            return self.mod.Lab.read_conns([{"name": f"zookeeper-{i + 1}", "serving": s}
                                            for i, s in enumerate(serving)])

    def test_a_not_serving_member_leaves_absence_unknown(self):  # the reproduction
        got = self.read([True, False], [{"0x1"}, {"0x2"}])
        c = got["connected"]
        self.assertIsNone(c("0x9")["connected"])  # zookeeper-2 said it is not serving: its list was not read
        self.assertIn("zookeeper-2", got["conns_err"])
        self.assertIs(c("0x1")["connected"], True)

    def test_each_registration_keeps_its_own_read(self):
        got = self.read([True, True], [{"0x1"}, {"0x2"}])
        c = got["connected"]
        self.assertEqual((c("0x1")["connected_by"], c("0x2")["connected_by"]), ("zookeeper-1", "zookeeper-2"))
        self.assertLess(c("0x1")["connected_at"], c("0x2")["connected_at"])
        self.assertEqual(c("0x1")["connected_at"], got["conns_read_at"])
        self.assertIs(c("0x9")["connected"], False)


# ---- #13: ephemerals are dated by their own mntr -----------------------------------------------------------


class EphemeralsTimeTest(LabCase):
    def test_ephemerals_read_at_is_mntrs(self):  # the reproduction
        def word(cmd, hp, timeout=1.0):
            time.sleep(0.02)  # srvr completes after mntr
            return MNTR.format("leader") if cmd == "mntr" else SRVR.format("leader")
        with mock.patch.object(self.mod, "zk_word", side_effect=word):
            m, _ = self.mod.Lab.zk_member("zk1:2181", {})
        self.assertEqual(m["ephemerals"], 4)
        self.assertEqual(m["ephemerals_read_at"], m["mntr_read_at"])
        self.assertEqual(m["stats_read_at"], m["srvr_read_at"])
        self.assertLess(m["ephemerals_read_at"], m["stats_read_at"])

    def test_a_failed_read_keeps_the_time_with_the_value(self):
        with mock.patch.object(self.mod, "zk_word", side_effect=OSError("down")):
            m, _ = self.mod.Lab.zk_member("zk1:2181", {"ephemerals": 4, "ephemerals_read_at": 5.0})
        self.assertEqual((m["ephemerals"], m["ephemerals_read_at"]), (4, 5.0))

    def test_leader_stats_are_dated_by_its_mntr(self):
        def word(cmd, hp, timeout=1.0):
            if cmd == "dump":
                raise OSError("no dump")
            return MNTR.format("leader") if cmd == "mntr" else SRVR.format("leader")
        with mock.patch.object(self.mod, "zk_word", side_effect=word), \
                mock.patch.object(self.mod, "ZK_HOSTS", ["zk1:2181"]):
            zk = self.lab.read_zk(None)
        self.assertEqual(zk["leader_stats_read_at"], zk["members"][0]["mntr_read_at"])


# ---- stale text ---------------------------------------------------------------------------------------------


class StaleTextTest(LabCase):
    def test_read_zk_reads_a_recorded_deadline(self):
        doc = inspect.getdoc(self.mod.Lab.read_zk)
        self.assertNotIn("when it expires", doc)
        self.assertIn("renewed", doc)


if __name__ == "__main__":
    unittest.main()
