"""The ops helper, audit round 8, ops findings:

10. A watchdog job is bound to the fault instance it was scheduled for: a job queued behind a
    manual restore never reverts the replacement injected since, and the deadline and backoff
    are rechecked under the target's lock.
11. Scaling reads back the distinct broker containers, their count and their running state; when
    it cannot, the error says what the compose command did and what was not verified.
12. Each saved fault and history record is validated before the loaded state is installed. A
    malformed file is kept, its error shown, the service, watchdog and HTTP stay available, and
    the faults not carried on with are reported as unresolved cleanup obligations."""

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.request

from tests.test_ops import P, Lab, Server, ops, wrapper_script

TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


B3 = f"{P}-bookie-3"


class WatchdogInstanceTest(Lab):
    """Finding 10."""

    def test_queued_job_does_not_revert_the_replacement(self):
        # the audit's race: A is due and its job queued; A is restored by hand; B is injected
        # on the same label; A's job then runs
        self.inject(kind="pause", seconds=10)
        a = ops.FAULTS[B3]
        a["deadline_m"] = ops.mono() - 1
        started = []
        real = ops.threading.Thread
        ops.threading.Thread = lambda target, args, **kw: started.append(args) or real(target=lambda: None)
        try:
            jobs = ops.watchdog_tick(ops.mono())
        finally:
            ops.threading.Thread = real
        self.assertEqual(jobs, [(B3, a)])
        self.assertIs(started[0][1], a)  # the job carries the fault object it was scheduled for
        ops.restore({"what": "bookie", "n": 3}, [])
        self.assertEqual(ops.HISTORY[-1]["ended"], "restored")
        self.inject(kind="pause", seconds=300)
        b = ops.FAULTS[B3]
        self.assertNotEqual(a["instance"], b["instance"])
        ops.expire(*started[0])  # was: revert(name, "expired") on B
        self.assertIs(ops.FAULTS.get(B3), b)
        self.assertEqual(self.c("bookie-3")["state"], "paused")
        self.assertEqual([h["ended"] for h in ops.HISTORY], ["restored"])
        with ops.STATE:
            self.assertNotIn(B3, ops.REVERTING)  # the stale job does not keep B from its own job

    def test_same_object_other_instance_is_refused(self):
        self.inject(kind="pause", seconds=10)
        f = ops.FAULTS[B3]
        f["deadline_m"] = 0
        stale = dict(f, instance="other:1")
        ops.expire(B3, stale)
        self.assertIn(B3, ops.FAULTS)

    def test_deadline_rechecked_under_the_lock(self):
        self.inject(kind="pause", seconds=10)
        f = ops.FAULTS[B3]
        ops.expire(B3, f)  # scheduled for it, but its time is not up (re-timed since, say)
        self.assertIs(ops.FAULTS.get(B3), f)
        self.assertEqual(self.c("bookie-3")["state"], "paused")
        f["deadline_m"] = 0
        f["next_try_m"] = ops.mono() + 30  # waiting out a failed revert's backoff
        ops.expire(B3, f)
        self.assertIn(B3, ops.FAULTS)
        f["next_try_m"] = 0
        ops.expire(B3, f)
        self.assertEqual(ops.FAULTS, {})
        self.assertEqual(ops.HISTORY[-1]["ended"], "expired")
        self.assertEqual(self.c("bookie-3")["state"], "running")

    def test_still_due_is_checked_with_the_target_lock_held(self):
        self.inject(kind="pause", seconds=10)
        f = ops.FAULTS[B3]
        f["deadline_m"] = 0
        seen = []
        real = ops.still_due

        def still_due(name, fault, now_m):
            seen.append(ops.target_lock(name).locked())
            return real(name, fault, now_m)
        ops.still_due = still_due
        try:
            ops.expire(B3, f)
        finally:
            ops.still_due = real
        self.assertEqual(seen, [True])
        self.assertEqual(ops.FAULTS, {})


class ScaleReadBackTest(Lab):
    """Finding 11."""

    def setUp(self):
        super().setUp()
        self.scale_state = "running"
        self.scale_short = 0
        real = self.d.compose

        def compose(args, env):
            if "up" in args and "--scale" in args:
                want = int(args[args.index("--scale") + 1].split("=")[1]) - self.scale_short
                have = sorted(n for n in self.d.c if n.startswith(f"{P}-broker-"))
                for i in range(len(have) + 1, want + 1):
                    self.d.add(f"{P}-broker-{i}", f"192.0.2.{60 + i}", state=self.scale_state)
                for n in have[want:]:
                    del self.d.c[n]
                return self.d.done()
            return real(args, env)
        self.d.compose = compose

    def scale(self, n):
        return ops.op({"op": "scale", "what": "broker", "count": n}, log := []), log

    def test_success_reads_back_count_ids_and_states(self):
        got, log = self.scale(3)
        self.assertIn("read back 3 distinct broker containers", got["message"])
        self.assertIn("each running", got["message"])
        self.assertEqual(sorted(b["name"] for b in got["brokers"]), [f"{P}-broker-{i}" for i in (1, 2, 3)])
        self.assertEqual(len({b["id"] for b in got["brokers"]}), 3)
        self.assertTrue(any(ops.CREATED_FMT in e["cmd"] for e in log))

    def test_stopped_broker_is_not_scaled_success(self):
        self.c("broker-2")["state"] = "exited"  # listed by docker ps -a, correctly imaged
        with self.assertRaises(RuntimeError) as cm:
            self.scale(2)
        msg = str(cm.exception)
        self.assertIn("docker compose scaled broker to 2 (exit 0)", msg)
        self.assertIn(f"{P}-broker-2 exited", msg)

    def test_new_broker_not_running_is_said(self):
        self.scale_state = "restarting"
        with self.assertRaises(RuntimeError) as cm:
            self.scale(3)
        self.assertIn("not running", str(cm.exception))

    def test_count_short_is_said(self):
        self.scale_short = 1
        with self.assertRaises(RuntimeError) as cm:
            self.scale(3)
        self.assertIn("read back 2 distinct broker containers, not 3", str(cm.exception))

    def test_unreadable_read_back_says_what_is_not_verified(self):
        real = self.d.inspect

        def inspect(rest):
            if rest[:2] == ["-f", ops.CREATED_FMT]:
                return self.d.done(1, "", "Cannot connect to the Docker daemon")
            return real(rest)
        self.d.inspect = inspect
        with self.assertRaises(RuntimeError) as cm:
            self.scale(2)
        msg = str(cm.exception)
        self.assertIn("docker compose scaled broker to 2 (exit 0)", msg)
        self.assertIn("count are not verified", msg)

    def test_http_error_reply_says_it_mutated(self):
        self.c("broker-1")["state"] = "exited"
        with Server() as srv:
            code, got = srv.post("/op", {"op": "scale", "what": "broker", "count": 2})
        self.assertGreaterEqual(code, 400)
        self.assertIs(got["mutated"], True)  # the compose command ran to completion
        self.assertIn("exited", got["error"])

    def test_spare_bookie_read_back_includes_its_state(self):
        real = self.d.compose

        def compose(args, env):
            r = real(args, env)
            if "up" in args:
                self.d.c[f"{P}-{args[-1]}"]["state"] = "exited"
            return r
        self.d.compose = compose
        with self.assertRaises(RuntimeError) as cm:
            ops.op({"op": "start", "what": "bookie", "n": 4}, [])
        self.assertIn("not running", str(cm.exception))


def fault_record(name=B3, **kw):
    """A fault as this ops saves it (persistable), shaped by the real injection path."""
    label = ops.peer_label(name)
    return {"name": name, "label": label, "kind": "pause", "seconds": 30, "netem": None, "partition": None,
            "what": "paused", "params": {}, "instance": "abc:1", "target": {"id": "id13" + "0" * 8, "started": "t0"},
            "commands": [], "commands_dropped": 0, "errors": [], "errors_dropped": 0, "phase": "active",
            "check": None, "checks": [], "checks_dropped": 0, "verified": "paused", "verified_at": 1.0,
            "since": 1.0, "until": 31.0, **kw}


class MalformedStateTest(Lab):
    """Finding 12."""

    def write(self, data):
        with open(ops.STATE_FILE, "w") as fh:
            fh.write(data if isinstance(data, str) else json.dumps(data))

    def restart(self):
        ops.FAULTS.clear()
        ops.HISTORY.clear()
        ops.startup()

    def kept(self, tag):
        return [n for n in os.listdir(TMP.name) if f".{tag}-" in n]

    def tearDown(self):
        for n in os.listdir(TMP.name):
            if ".malformed-" in n or ".unreadable-" in n:
                os.remove(os.path.join(TMP.name, n))
        super().tearDown()

    def test_audit_reproduction_null_fault(self):
        raw = json.dumps({"version": 3, "faults": {f"{P}-broker-1": None}, "history": []})
        self.write(raw)
        self.c("broker-1")["state"] = "exited"  # so no read-back resolves the obligation (round 10)
        self.restart()  # was: AttributeError in recover(), before the watchdog or HTTP started
        self.assertEqual(ops.FAULTS, {})
        self.assertIn("malformed", ops.STORE["load_error"])
        self.assertIn("NoneType", ops.STORE["load_error"])
        [u] = ops.STORE["unresolved"]
        self.assertEqual((u["name"], u["label"]), (f"{P}-broker-1", "broker-1"))
        self.assertIn("not started", u["cleanup"])
        self.assertTrue(any("unresolved cleanup: broker-1" in e for e in ops.STARTUP["errors"]))
        [copy] = self.kept("malformed")
        with open(os.path.join(TMP.name, copy)) as fh:
            self.assertEqual(fh.read(), raw)  # the file as it was, kept
        view = ops.faults_view()
        self.assertEqual(view["store"]["unresolved"], [u])
        self.assertEqual(ops.watchdog_tick(ops.mono()), [])
        with Server() as srv:
            with urllib.request.urlopen(srv.url + "/faults", timeout=10) as r:
                got = json.loads(r.read())
            self.assertEqual(got["store"]["unresolved"][0]["label"], "broker-1")
            code, _ = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
            self.assertEqual(code, 200)

    def test_well_formed_faults_are_carried_on_malformed_ones_reported(self):
        good = fault_record(target={"id": self.c("bookie-3")["id"], "started": "t0"})
        bad = fault_record(f"{P}-broker-1", seconds="30")
        hist_ok = {"label": "bookie-1", "kind": "pause", "ended": "restored", "instance": "x:1", "commands": [],
                   "checks": [], "since": 1.0, "until": 2.0, "ended_at": 2.0}
        self.write({"version": 3, "faults": {B3: good, f"{P}-broker-1": bad},
                    "history": [hist_ok, None, dict(hist_ok, commands=5), dict(hist_ok, checks=[{"at": "x"}])]})
        self.c("bookie-3")["state"] = "paused"
        self.c("broker-1")["state"] = "exited"
        self.restart()
        self.assertEqual(list(ops.FAULTS), [B3])
        self.assertEqual(list(ops.HISTORY), [hist_ok])
        self.assertIn("1 fault and 3 history record(s) malformed", ops.STORE["load_error"])
        self.assertEqual([u["label"] for u in ops.STORE["unresolved"]], ["broker-1"])
        self.assertIn("seconds is not a count", ops.STORE["unresolved"][0]["problem"])
        self.assertEqual(len(self.kept("malformed")), 1)
        ops.FAULTS[B3]["deadline_m"] = 0
        ops.expire(B3, ops.FAULTS[B3])
        self.assertEqual(self.c("bookie-3")["state"], "running")  # the good one is still cleaned up
        self.assertEqual(self.saved()["faults"], {})

    def test_shapes_refused(self):
        cases = {
            "name": fault_record(name=B3) | {"name": f"{P}-bookie-1"},
            "kind": fault_record(kind="reboot"),
            "phase": fault_record(phase="gone"),
            "since": fault_record(since="yesterday"),
            "commands": fault_record(commands=None),
            "target": fault_record(target={"id": "--privileged"}),
            "partition": fault_record(kind="partition", partition={"names": {"zk1": "--format"}, "cut": {}}),
            "cut": fault_record(kind="partition", partition={"names": {"zk1": f"{P}-zookeeper-1"}}),
            "checks": fault_record(checks=[{"at": 1, "since_prev_s": "slow"}]),
        }
        for why, f in cases.items():
            self.assertTrue(ops.fault_problem(B3, f), why)
        self.assertTrue(ops.fault_problem("other-bookie-3", fault_record()))
        self.assertEqual(ops.fault_problem(B3, fault_record()), "")
        part = fault_record(kind="partition", partition={"groups": ["zookeeper"], "action": "DROP",
                                                         "names": {"zk1": f"{P}-zookeeper-1"},
                                                         "cut": {"zk1": ["192.0.2.3"]}, "skipped": {},
                                                         "ips": ["192.0.2.3"]})
        self.assertEqual(ops.fault_problem(B3, part), "")
        leftover = ops.leftover(B3, {"id": "id13" + "0" * 8, "started": None}, "leftover", "x", [], netem=True)
        self.assertEqual(ops.fault_problem(B3, ops.persistable(leftover)), "")

    def test_what_this_ops_saves_reads_back_valid(self):
        self.inject(kind="pause", seconds=30)
        ops.revert(B3, "restored")
        self.inject(kind="delay", delay_ms=100, seconds=30)
        self.restart()
        self.assertIsNone(ops.STORE["load_error"])
        self.assertEqual(ops.STORE["unresolved"], [])
        self.assertEqual(list(ops.FAULTS), [B3])
        self.assertEqual(len(ops.HISTORY), 1)

    def test_not_an_object_is_moved_aside_and_obligations_unknown(self):
        for data in ("null", "[]", json.dumps({"version": 3, "faults": [], "history": []})):
            self.write(data)
            self.restart()
            self.assertIn("moved to", ops.STORE["load_error"])
            [u] = ops.STORE["unresolved"]
            self.assertIsNone(u["name"])
            self.assertIn("which faults it recorded is not known", u["problem"])
            self.assertEqual(ops.FAULTS, {})
            self.assertEqual(ops.watchdog_tick(ops.mono()), [])

    def test_newer_version_is_not_read_and_its_faults_listed(self):
        self.write({"version": 9, "faults": {B3: fault_record()}, "history": []})
        self.c("bookie-3")["state"] = "exited"
        self.restart()
        self.assertIn("newer than this ops reads", ops.STORE["load_error"])
        self.assertEqual(ops.FAULTS, {})
        self.assertEqual([u["label"] for u in ops.STORE["unresolved"]], ["bookie-3"])
        self.assertEqual(len(self.kept("unreadable")), 1)

    def test_previous_startup_with_bad_commands_does_not_break_the_view(self):
        self.write({"version": 3, "faults": {}, "history": [], "startup": {"commands": 7, "errors": []}})
        self.restart()
        self.assertIsNone(ops.STARTUP["previous"])
        ops.faults_view()

    def test_a_failure_in_recover_never_stops_the_start(self):
        self.write({"version": 3, "faults": {B3: fault_record()}, "history": []})
        real = ops.remaining
        ops.remaining = lambda f, now: (_ for _ in ()).throw(TypeError("boom"))
        self.c("bookie-3")["state"] = "exited"
        try:
            self.restart()
        finally:
            ops.remaining = real
        self.assertEqual(ops.FAULTS, {})
        self.assertEqual([u["label"] for u in ops.STORE["unresolved"]], ["bookie-3"])
        self.assertIn("boom", ops.STORE["unresolved"][0]["problem"])
        ops.faults_view()

    def test_wrapper_status_reports_unresolved_cleanup(self):
        self.write({"version": 3, "faults": {f"{P}-broker-1": None}, "history": []})
        self.c("broker-1")["state"] = "exited"
        self.restart()
        with Server() as srv:
            p = subprocess.Popen([sys.executable, "-I", "-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True,
                                 env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
            out, _ = p.communicate(wrapper_script(), timeout=30)
        self.assertIn("unresolved cleanup: broker-1", out)
        self.assertNotEqual(p.returncode, 0, out)


class WatchdogSurvivesTest(Lab):
    """Finding 12 (sweep): a failure in a watchdog or read-back tick never ends the thread."""

    def test_watchdog_loop_survives_a_failing_tick(self):
        calls = []
        real_tick, real_sleep = ops.watchdog_tick, ops.time.sleep

        def tick(now_m):
            calls.append(now_m)
            if len(calls) == 1:
                raise KeyError("deadline_m")
            raise SystemExit  # ends the loop for the test

        ops.watchdog_tick = tick
        try:
            t = threading.Thread(target=lambda: self.assertRaises(SystemExit, ops.watchdog))
            t.start()
            t.join(5)
        finally:
            ops.watchdog_tick, ops.time.sleep = real_tick, real_sleep
        self.assertEqual(len(calls), 2)


if __name__ == "__main__":
    unittest.main()
