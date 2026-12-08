"""The ops helper and the crashlab wrapper, audit round 4: read-backs carry their start and
completion times, a slow or hung read-back never delays a restore and never holds up another
target's, the wrapper inventories stopped and helper containers, every request is decoded
strictly, and /versions gives each container's id, addresses and inspect time (contract C9)."""

import http.client
import json
import os
import tempfile
import threading
import time
import unittest

from tests import test_ops_round4 as r4
from tests.test_ops import Lab, P, Server, ops
from tests.test_ops_round4 import INVENTORY, OPS_STATE, UNREADABLE

TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class FakeClock:
    """ops.time with both clocks under the test's control; commands advance them."""

    def __init__(self, wall=1000.0, mono=10.0):
        self.wall, self.m = wall, mono

    def time(self):
        return self.wall

    def monotonic(self):
        return self.m

    def sleep(self, s):
        pass

    def advance(self, s):
        self.wall += s
        self.m += s


class ReadbackTimesTest(Lab):
    """Finding 13: a read-back is timed from its start to its completion; at is the completion."""

    def setUp(self):
        super().setUp()
        self.clock, self.real_time = FakeClock(), ops.time
        ops.time = self.clock
        self.slow = None  # (substring of the command line, seconds it takes)

        def run(args, **kw):
            if self.slow and self.slow[0] in " ".join(args):
                self.clock.advance(self.slow[1])
            return self.d(args, **kw)
        ops.subprocess.run = run

    def tearDown(self):
        ops.time = self.real_time  # before Lab puts the real sleep back on ops.time
        super().tearDown()

    def test_periodic_check_starting_at_10_and_completing_at_20(self):
        self.inject(kind="pause", seconds=60)
        f = ops.FAULTS[f"{P}-bookie-3"]
        start_wall, start_m = self.clock.wall, self.clock.m
        self.slow = ("inspect", 10)  # the audit's reproduction: the inspection takes 10 s
        chk = ops.check(f)
        self.assertEqual((chk["started_at"], chk["started_m"]), (start_wall, start_m))
        self.assertEqual((chk["at"], chk["at_m"]), (start_wall + 10, start_m + 10))  # was start_wall
        self.assertEqual(chk["dur_s"], 10)
        self.assertTrue(chk["ok"])
        with ops.STATE:
            ops.record_check(f, chk)
        view = ops.fault_view(f, self.clock.m)
        self.assertEqual((view["check"]["started_at"], view["check"]["at"]), (start_wall, start_wall + 10))
        self.assertNotIn("started_m", view["check"])  # monotonic times stay in this process
        self.assertEqual(view["check"]["age_s"], 0)  # age from the completion

    def test_injection_readback_is_timed_from_after_the_change(self):
        self.slow = ("qdisc show", 4)
        t_before = self.clock.wall
        self.inject(kind="delay", delay_ms=100)
        first = ops.FAULTS[f"{P}-bookie-3"]["checks"][0]
        self.assertEqual(first["by"], "injection")
        self.assertGreaterEqual(first["started_at"], t_before)
        self.assertEqual(first["at"] - first["started_at"], 4)  # the read-back took 4 s
        self.assertEqual(first["dur_s"], 4)
        self.assertNotIn("verify_started_m", self.saved()["faults"][f"{P}-bookie-3"])
        self.assertNotIn("started_m", self.saved()["faults"][f"{P}-bookie-3"]["checks"][0])

    def test_restore_readback_is_timed_and_kept_in_the_history(self):
        self.inject(kind="kill", seconds=30)
        self.slow = ("inspect", 3)
        t0 = self.clock.wall
        ops.revert(f"{P}-bookie-3", "restored")
        h = ops.HISTORY[-1]
        rb = h["restore_readback"]
        self.assertEqual(rb["detail"], "docker inspect: running")
        self.assertEqual(rb["at"] - rb["started_at"], 3)
        self.assertGreater(rb["started_at"], t0)  # the read-back after the start, not the first inspect
        self.assertLessEqual(rb["at"], h["ended_at"])
        self.assertNotIn("at_m", rb)

    def test_restore_readback_of_a_removed_target(self):
        self.inject(kind="isolate")
        del self.d.c[f"{P}-bookie-3"]
        ops.revert(f"{P}-bookie-3", "expired")
        self.assertEqual(ops.HISTORY[-1]["restore_readback"]["detail"], "docker inspect: no such container")


class Hang:
    """subprocess.run that blocks the read-back thread of chosen targets until released, and
    can make read-back threads of several targets meet (so serial checks fail)."""

    def __init__(self, d, hung=(), meet=0):
        self.d, self.hung, self.go = d, set(hung), threading.Event()
        self.meet = threading.Barrier(meet, timeout=5) if meet else None
        self.met, self.timeouts = set(), []

    def __call__(self, args, **kw):
        me = threading.current_thread().name
        if me.startswith("read-back "):
            self.timeouts.append(kw.get("timeout"))
            name = me.removeprefix("read-back ")
            if name in self.hung:
                self.go.wait(10)
            elif self.meet and name not in self.met:
                self.met.add(name)
                self.meet.wait()  # every target's read-back is under way at once, or this breaks
        return self.d(args, **kw)


class ReadbackIndependenceTest(Lab):
    """Finding 14: read-backs run apart from restores and from each other."""

    def setUp(self):
        super().setUp()
        ops.CHECKING.clear()
        ops.inject({"what": "bookie", "n": 3, "kind": "delay", "delay_ms": 100, "seconds": 60}, [])
        ops.inject({"what": "broker", "n": 1, "kind": "delay", "delay_ms": 100, "seconds": 60}, [])
        ops.inject({"what": "broker", "n": 2, "kind": "pause", "seconds": 60}, [])
        self.names = [f"{P}-bookie-3", f"{P}-broker-1", f"{P}-broker-2"]
        for n in self.names:
            ops.FAULTS[n]["verified_at_m"] = ops.mono() - ops.CHECK_EVERY  # due
            ops.FAULTS[n]["check"] = None

    def tearDown(self):
        for t in threading.enumerate():
            if t.name.startswith("read-back "):
                t.join(10)
        ops.CHECKING.clear()
        super().tearDown()

    def wait(self, cond, secs=5):
        end = time.monotonic() + secs
        while not cond():
            if time.monotonic() > end:
                self.fail("timed out waiting")
            threading.Event().wait(0.01)

    def periodic(self, name):
        f = ops.FAULTS.get(name)
        return [c for c in (f or {}).get("checks", []) if c["by"] == "periodic"]

    def test_hung_readback_does_not_delay_the_restore_at_expiry_or_other_targets(self):
        hang = Hang(self.d, hung=[self.names[0]])
        ops.subprocess.run = hang
        self.assertEqual(sorted(ops.check_tick(ops.mono())), self.names)
        self.wait(lambda: all(self.periodic(n) for n in self.names[1:]))  # not serialised behind bookie-3
        self.assertTrue(all(self.periodic(n)[0]["ok"] for n in self.names[1:]))
        self.assertIn(self.names[0], ops.CHECKING)
        view = ops.faults_view()["faults"]
        self.assertIsNotNone(next(v for v in view if v["label"] == "bookie-3")["checking"])

        f = ops.FAULTS[self.names[0]]
        f["deadline_m"] = ops.mono() - 1  # its time is up while its read-back hangs
        t0 = time.monotonic()
        ops.expire(self.names[0])  # was: the read-back held the target's lock, so this returned undone
        self.assertLess(time.monotonic() - t0, 3)
        self.assertNotIn(self.names[0], ops.FAULTS)
        h = ops.HISTORY[-1]
        self.assertEqual((h["label"], h["ended"]), ("bookie-3", "expired"))
        last = h["checks"][-1]
        self.assertEqual((last["ok"], last["abandoned"]), (None, True))
        self.assertIn("revert (expired) began while it ran", last["error"])
        self.assertLessEqual(last["started_at"], last["at"])
        n_checks = len(h["checks"])

        hang.go.set()  # the hung read-back completes after the restore: its result is not used
        self.wait(lambda: self.names[0] not in ops.CHECKING)
        self.assertEqual(len(ops.HISTORY[-1]["checks"]), n_checks)
        self.assertNotIn(self.names[0], ops.FAULTS)

    def test_readbacks_of_different_targets_run_at_once(self):
        hang = Hang(self.d, meet=3)
        ops.subprocess.run = hang
        ops.check_tick(ops.mono())
        self.wait(lambda: all(self.periodic(n) for n in self.names))
        for n in self.names:
            self.assertTrue(self.periodic(n)[0]["ok"], self.periodic(n)[0])  # a serial checker breaks the barrier

    def test_a_readback_past_its_bound_is_abandoned_and_its_late_result_dropped(self):
        hang = Hang(self.d, hung=[self.names[0]])
        ops.subprocess.run = hang
        ops.check_tick(ops.mono())
        self.wait(lambda: all(self.periodic(n) for n in self.names[1:]))
        f = ops.FAULTS[self.names[0]]
        later = ops.mono() + ops.CHECK_BOUND + 1
        self.assertNotIn(self.names[0], ops.check_tick(later))  # abandoned, and not started again while it runs
        last = self.periodic(self.names[0])[-1]
        self.assertEqual((last["ok"], last["abandoned"]), (None, True))
        self.assertIn(f"within {ops.CHECK_BOUND}s", last["error"])
        self.assertIn("read-back abandoned", ops.effective(f, ops.mono())["why"])
        self.assertTrue(ops.CHECKING[self.names[0]]["abandoned"])  # one at a time per target: no pile-up
        self.assertNotIn(self.names[0], ops.check_tick(later + ops.CHECK_EVERY))
        hang.go.set()
        self.wait(lambda: self.names[0] not in ops.CHECKING)
        self.assertEqual(len(self.periodic(self.names[0])), 1)  # the late result was not recorded
        self.assertIn(self.names[0], ops.check_tick(ops.mono() + ops.CHECK_EVERY))  # due again, started

    def test_each_command_of_a_readback_is_capped(self):
        hang = Hang(self.d)
        ops.subprocess.run = hang
        ops.check_tick(ops.mono())
        self.wait(lambda: all(self.periodic(n) for n in self.names))
        self.assertTrue(hang.timeouts)
        self.assertTrue(all(t <= ops.CHECK_CMD_TIMEOUT for t in hang.timeouts), hang.timeouts)
        self.assertIsNone(getattr(ops.CTX, "cap", None))  # not this (request) thread's

    def test_overdue_restore_is_explicit(self):
        name = self.names[2]
        f = ops.FAULTS[name]
        self.assertEqual(ops.fault_view(f, ops.mono())["restore"]["state"], "not_due")
        f["deadline_m"] = ops.mono() - 5
        ops.CTX.by = "POST /op"
        lk = ops.target_lock(name)
        with lk:  # a request holds the target
            r = ops.fault_view(f, ops.mono())["restore"]
            self.assertEqual((r["state"], r["target_held_by"]), ("overdue", "POST /op"))
            self.assertGreaterEqual(r["overdue_s"], 5)
            self.assertIsNotNone(r["target_held_s"])
            t = threading.Thread(target=ops.expire, args=(name,))
            t.start()
            t.join(5)
            self.assertIn(name, ops.FAULTS)  # waits, and says what for
        r = ops.fault_view(f, ops.mono())["restore"]
        self.assertEqual((r["state"], r["target_held_by"]), ("overdue", None))
        f["next_try_m"] = ops.mono() + 10
        self.assertEqual(ops.fault_view(f, ops.mono())["restore"]["state"], "retry_wait")
        f["phase"] = "reverting"
        self.assertEqual(ops.fault_view(f, ops.mono())["restore"]["state"], "reverting")


def post_raw(url: str, path: str, body: bytes, headers: dict | None = None):
    host, port = url.removeprefix("http://").split(":")
    c = http.client.HTTPConnection(host, int(port), timeout=10)
    try:
        c.request("POST", path, body=body, headers={"Content-Type": "application/json",
                                                     "Content-Length": str(len(body)), **(headers or {})})
        r = c.getresponse()
        return r.status, json.loads(r.read())
    finally:
        c.close()


class StrictDecodeTest(Lab):
    """Finding 17 (ops side): every request is decoded strictly and every number is checked for
    type and range before it is converted; overflow is a structured 400."""

    FAULT = '{"what": "bookie", "n": 3, "kind": "pause", "seconds": %s}'

    def test_non_finite_and_overflowing_numbers_are_400(self):
        with Server() as srv:
            for bad in ("1e999", "-1e999", "NaN", "Infinity", "-Infinity", "1" + "0" * 400, "1" + "0" * 5000):
                code, r = post_raw(srv.url, "/fault", (self.FAULT % bad).encode())
                self.assertEqual(code, 400, (bad[:20], r))  # 1e999 was int(inf): OverflowError, no reply
                self.assertIn("error", r)
        self.assertFalse([a for a in self.d.ran if a[1] in ("pause", "stop", "kill", "run")])

    def test_types_are_checked_before_conversion(self):
        cases = [("/fault", {"what": "bookie", "n": 3.5, "kind": "pause", "seconds": 10}),  # was n 3
                 ("/fault", {"what": "bookie", "n": True, "kind": "pause", "seconds": 10}),
                 ("/fault", {"what": "bookie", "n": "3", "kind": "pause", "seconds": 10}),
                 ("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": None}),
                 ("/fault", {"what": ["bookie"], "n": 3, "kind": "pause", "seconds": 10}),
                 ("/fault", {"what": "bookie", "n": 3, "kind": "delay", "delay_ms": 1e308, "seconds": 10}),
                 ("/fault", {"what": "bookie", "n": 3, "kind": "delay", "delay_ms": 100, "jitter_ms": "5",
                             "seconds": 10}),
                 ("/op", {"op": "outage", "what": "zookeeper", "members": "123", "seconds": 10}),  # was 1, 2, 3
                 ("/op", {"op": "outage", "what": "zookeeper", "members": [1, 2, 3, 1], "seconds": 10}),
                 ("/op", {"op": "scale", "what": "broker", "count": 10 ** 30}),
                 ("/op", {"op": ["stop"], "what": "broker", "n": 1}),
                 ("/restore", {"all": "no"}),  # was truthy: restored everything
                 ("/barrier", {"hold": 1e308})]
        with Server() as srv:
            for path, body in cases:
                code, r = srv.post(path, body)
                self.assertEqual(code, 400, (path, body, r))
                self.assertIsInstance(r["error"], str)
        self.assertEqual(ops.FAULTS, {})
        self.assertEqual(ops.HOLDS, {})

    def test_integral_floats_still_count(self):
        with Server() as srv:
            code, r = srv.post("/fault", {"what": "bookie", "n": 3.0, "kind": "pause", "seconds": 10.0})
        self.assertEqual(code, 200, r)
        self.assertEqual(ops.FAULTS[f"{P}-bookie-3"]["seconds"], 10)

    def test_duplicate_keys_and_bad_lengths_are_400(self):
        with Server() as srv:
            code, r = post_raw(srv.url, "/fault", b'{"what": "bookie", "n": 1, "n": 3, "kind": "pause", "seconds": 10}')
            self.assertEqual(code, 400, r)
            self.assertIn("duplicate", r["error"])
            for length in ("-1", "1e3", str(ops.MAX_BODY + 1), "9" * 40):
                code, r = post_raw(srv.url, "/barrier", b"{}", {"Content-Length": length})
                self.assertEqual(code, 400, (length, r))
                self.assertIn("Content-Length", r["error"])

    def test_an_overflow_no_check_caught_is_still_answered(self):
        real = ops.op

        def op(body, log):
            raise OverflowError("int too large to convert to float")
        ops.MUTATING["/op"] = op
        try:
            with Server() as srv:
                code, r = srv.post("/op", {"op": "stop", "what": "broker", "n": 1})
        finally:
            ops.MUTATING["/op"] = real
        self.assertEqual(code, 400, r)
        self.assertIn("out of range", r["error"])

    def test_replies_are_strict_json(self):
        real = ops.faults_view
        ops.faults_view = lambda commands=False: {"x": float("nan")}
        try:
            with Server() as srv:
                import urllib.error
                import urllib.request
                with self.assertRaises(urllib.error.HTTPError) as cm:
                    urllib.request.urlopen(srv.url + "/faults", timeout=10)
                with cm.exception as e:
                    self.assertEqual(e.code, 500)
                    self.assertIn("strict JSON", json.loads(e.read())["error"])
        finally:
            ops.faults_view = real

    def test_integer(self):
        self.assertEqual(ops.integer({"n": 1e3}, "n", 1, 5000), 1000)
        for v in (float("inf"), float("nan"), 2 ** 2000, -1, "1", None, True, 1.5):
            with self.assertRaises(ValueError):
                ops.integer({"n": v}, "n", 0, 10)
        for raw in ("NaN", "[Infinity]", "1e999", '{"a": 1, "a": 2}', "1" * 5000):
            with self.assertRaises(ValueError):
                ops.loads_strict(raw)

    def test_files_with_bad_numbers_do_not_stop_a_start(self):
        with open(ops.STATE_FILE, "w") as fh:
            fh.write('{"version": 3, "faults": {}, "history": [], "journal_seq": 1e999}')
        ops.load()
        self.assertIn("ValueError", ops.STORE["load_error"])  # moved aside and said; was OverflowError
        ops.STORE["load_error"] = None
        with open(ops.journal_path(), "w") as fh:
            fh.write('{"ev": "reserve", "through": 1e999}\n{"ev": "entry", "entry": {"seq": "x"}}\n'
                     '{"ev": "entry", "entry": {"seq": 4, "rev": 5, "state": "done", "rc": 0}}\n')
        ops.JOURNAL.clear()
        ops.load()
        self.assertIn("2 line(s)", ops.JSTORE["load_error"])
        self.assertEqual([e["seq"] for e in ops.JOURNAL], [4])


class VersionsIdentityTest(Lab):
    """Contract C9: each /versions container entry has its full id, its IPv4 addresses ([] when
    not running) and when its inspect completed."""

    def test_id_ips_and_inspected_at(self):
        self.c("bookie-1")["state"] = "exited"
        v = ops.versions_view()
        rows = {r["name"]: r for r in v["containers"]}
        b3, b1 = rows[f"{P}-bookie-3"], rows[f"{P}-bookie-1"]
        self.assertEqual(b3["id"], self.c("bookie-3")["id"])
        self.assertEqual((b3["ips"], b3["ips_error"]), ([self.c("bookie-3")["ip"]], None))
        self.assertEqual(b1["ips"], [])  # not running
        self.assertTrue(v["started_at"] <= b3["inspected_at"] <= v["read_at"])
        self.assertEqual(len({r["inspected_at"] for r in rows.values()}), 1)  # one inspect for all
        # a stopped container carries the last lines of its log (why it stopped); a running one none
        self.assertEqual(b1["log_tail"], {"exceptions": [], "last": []})  # the fake's lines are not log records
        got = ops.log_summary(
            "2026-12-08T23:42:18,226+0000 [t] ERROR a.B - Could not read metadata for ledger: 1468\n"
            "org.apache.zookeeper.KeeperException$SessionExpiredException: KeeperErrorCode = Session expired\n"
            "\tat org.apache.Foo.bar(Foo.java:1)\n\t... 4 more\n"
            "2026-12-08T23:42:18,227+0000 [t] INFO  c.D - Closed component bookie-server. Exiting.\n"
            "java.util.concurrent.RejectedExecutionException: event executor terminated\n")
        self.assertEqual(got["exceptions"], [("RejectedExecutionException", 1), ("SessionExpiredException", 1)])
        self.assertEqual(got["last"], ["ERROR Could not read metadata for ledger: 1468", "INFO Closed component bookie-server. Exiting."])
        self.assertIsNone(b3["log_tail"])
        self.assertIn("exit_code", b1)

    def test_an_address_that_is_not_ipv4_is_null_with_its_error(self):
        self.c("bookie-3")["ip"] = "2001:db8::1"
        row = next(r for r in ops.versions_view()["containers"] if r["name"] == f"{P}-bookie-3")
        self.assertIsNone(row["ips"])
        self.assertIn("addresses not read", row["ips_error"])


HELPERS = "--filter label=crashlab.ops-helper"  # any project's: a superset
RUNNING = "--profile spare ps -q"


class WrapperCleanupTest(r4.WrapperHarness):
    """Finding 15: with ops absent, down inventories every container, stopped ones included, and
    every ops helper container; any of them is a cleanup obligation it cannot check."""

    def test_stopped_containers_with_ops_absent_exit_3(self):
        rules = [{"match": INVENTORY, "out": "aaa\nbbb\n"}, {"match": RUNNING, "out": ""}]
        rc, out = self.crashlab(rules, "down")  # the audit's case: nothing running, so it used to stop
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("2 container(s) of the lab exist (0 running, 2 not running", out)
        self.assertTrue(any("ps -a -q" in c for c in self.calls()))

    def test_a_helper_container_alone_exits_3(self):
        rc, out = self.crashlab([{"match": HELPERS, "out": "hhh\n"}], "down")
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("1 ops helper container(s)", out)

    def test_unlistable_helpers_or_running_containers_exit_3(self):
        for rules, why in (([{"match": HELPERS, **UNREADABLE}], "helper containers could not be listed"),
                           ([{"match": RUNNING, **UNREADABLE}], "running containers could not be listed")):
            self.log.unlink(missing_ok=True)
            rc, out = self.crashlab(rules, "down")
            self.assertEqual(rc, 3, out)
            self.assertFalse(self.stopped())
            self.assertIn(why, out)

    def test_force_stops_anyway_and_says_so(self):
        rules = [{"match": INVENTORY, "out": "aaa\n"}]
        rc, out = self.crashlab(rules, "down", "--force")
        self.assertEqual(rc, 0, out)
        self.assertTrue(self.stopped())
        self.assertIn("stopping anyway (--force)", out)

    def test_ops_running_is_not_asked_for_the_inventory(self):
        rc, out = self.crashlab([{"match": OPS_STATE, "out": "opsid\n"}], "down",
                                url="http://127.0.0.1:9")  # ops not reachable: refused at once
        self.assertEqual(rc, 3, out)
        self.assertFalse(any("ps -a -q" in c for c in self.calls()))


if __name__ == "__main__":
    unittest.main()
