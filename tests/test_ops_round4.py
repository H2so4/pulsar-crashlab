"""The ops helper and the crashlab wrapper, audit round 3: ended faults keep their read-backs,
the journal is durable and its cursor sees completions, the shutdown barrier is renewed and
validated, read-backs share one namespace predicate, helper containers are tracked, and the
wrapper's Bash paths run against a mocked docker on PATH."""

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from tests.test_ops import P, Lab, Server, ops, wrapper_script

CRASHLAB = pathlib.Path(__file__).parent.parent / "crashlab"
TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class HistoryChecksTest(Lab):
    """Finding 9: an ended fault keeps every kept read-back, with its time and outcome, and says
    where they do not cover it."""

    def test_history_keeps_a_failed_check_between_good_ones(self):
        self.inject(kind="delay", delay_ms=100)
        name = f"{P}-bookie-3"
        f = ops.FAULTS[name]
        self.c("bookie-3")["qdisc"] = "qdisc noqueue 0: root refcnt 2"  # gone for a while
        ops.record_check(f, ops.check(f))
        self.c("bookie-3")["qdisc"] = "qdisc netem 8001: root refcnt 2 limit 1000 delay 100ms"
        ops.record_check(f, ops.check(f))
        ops.revert(name, "restored")
        h = ops.faults_view()["history"][-1]  # the view the lab polls, without commands
        self.assertNotIn("commands", h)
        self.assertEqual([c["ok"] for c in h["checks"]], [True, False, True])
        self.assertTrue(all(isinstance(c["at"], float) for c in h["checks"]))
        self.assertEqual(h["n_checks"], 3)
        self.assertEqual(h["check_gaps"], [])

    def test_gaps_dropped_and_restart_are_said(self):
        self.inject(kind="pause")
        name = f"{P}-bookie-3"
        f = ops.FAULTS[name]
        real = ops.mono
        try:
            ops.mono = lambda: real() + 60  # a read-back a minute after the injection's
            ops.record_check(f, ops.check(f))
        finally:
            ops.mono = real
        f["checks"].append({"at": f["checks"][-1]["at"] + 1, "ok": True, "by": "periodic"})  # loaded: no at_m
        ops.record_check(f, ops.check(f))
        f["checks_dropped"] = 4
        gaps = ops.check_gaps(f)
        self.assertIn("4 older read-backs not kept", gaps[0]["why"])
        self.assertIsNone(gaps[0]["s"])
        self.assertGreater(gaps[1]["s"], ops.STALE_AFTER)
        self.assertIn("ops restarted", gaps[2]["why"])
        ended = ops.check_gaps(f, 0.0, real() + ops.STALE_AFTER + 30)
        self.assertIn("before it ended", ended[-1]["why"])
        self.assertEqual(ops.fault_view(f, real())["check_gaps"], gaps)


class Blocking:
    """A subprocess.run that waits until released."""

    def __init__(self, d):
        self.d, self.go = d, threading.Event()

    def __call__(self, args, **kw):
        self.go.wait(5)
        return self.d(args, **kw)


class JournalDurabilityTest(Lab):
    """Findings 16 and 17, contract C7: each command's start and result are written to the
    journal file as they happen, numbers are never given twice, and a completion moves the
    entry's rev past a reader's cursor."""

    def test_a_command_is_on_disk_before_it_runs_and_with_its_result_without_a_state_save(self):
        saves = []
        real_save = ops.save
        ops.save = lambda: saves.append(1)
        seen = []
        real_run = ops.subprocess.run

        def run(args, **kw):
            seen.append([e["entry"]["state"] for e in self.jlines() if e["ev"] == "entry"])
            return real_run(args, **kw)
        ops.subprocess.run = run
        try:
            ops.call(None, ["docker", "version", "-f", "{{.Server.Version}}"])
        finally:
            ops.save, ops.subprocess.run = real_save, real_run
        self.assertEqual(saves, [])  # the audit's reproduction: nothing saved it
        self.assertEqual(seen, [["running"]])  # its start was on disk when it ran
        last = [e for e in self.jlines() if e["ev"] == "entry"][-1]["entry"]
        self.assertEqual((last["seq"], last["rev"], last["state"], last["rc"]), (1, 2, "done", 0))

    def test_cursor_sees_the_completion(self):
        block = Blocking(self.d)
        ops.subprocess.run = block
        t = threading.Thread(target=lambda: ops.call(None, ["docker", "version", "-f", "x"]))
        t.start()
        for _ in range(100):
            if ops.journal_view()["entries"]:
                break
            threading.Event().wait(0.01)
        first = ops.journal_view(after=0)
        e = first["entries"][0]
        self.assertEqual((e["state"], e["rc"]), ("running", None))
        block.go.set()
        t.join(5)
        again = ops.journal_view(after=first["last"])["entries"]  # the audit's reproduction: was []
        self.assertEqual([(x["seq"], x["state"], x["rc"]) for x in again], [(e["seq"], "done", 0)])
        self.assertGreater(again[0]["rev"], first["last"])

    def test_timeout_and_failure_to_start_are_states(self):
        def slow(args, **kw):
            raise subprocess.TimeoutExpired(args, 1)
        ops.subprocess.run = slow
        with self.assertRaises(subprocess.TimeoutExpired):
            ops.call(None, ["docker", "ps"], timeout=1)

        def boom(args, **kw):
            raise FileNotFoundError("docker")
        ops.subprocess.run = boom
        with self.assertRaises(RuntimeError):
            ops.call(None, ["docker", "ps"])
        got = [(e["state"], e["rc"], e["error"]) for e in ops.journal_view()["entries"]]
        self.assertEqual(got[0], ("timeout", None, "timed out after 1s"))
        self.assertEqual(got[1][:2], ("failed_to_start", None))
        self.assertIn("could not run", got[1][2])

    def restart(self):
        """What a new ops process starts with: nothing in memory, the files on disk."""
        ops.JOURNAL.clear()
        ops.COUNTS.update(journal_seq=0, journal_dropped=0, journal_dropped_through_rev=0, journal_dropped_saturated=False,
                          history_dropped_saturated=False)
        ops.JSTORE.update(reserved=0, lines=0, error=None, load_error=None, loaded_from=None)
        ops.FAULTS.clear()
        ops.load()

    def test_numbers_are_never_reused_after_a_restart_even_when_a_write_failed(self):
        ops.call(None, ["docker", "version", "-f", "x"])
        real = ops.jappend

        def broken(events):
            raise OSError(28, "No space left on device")
        ops.jappend = broken
        try:
            ops.call(None, ["docker", "version", "-f", "x"])  # still runs: its number was reserved earlier
        finally:
            ops.jappend = real
        lost = ops.JOURNAL[-1]
        self.assertIn("No space left", lost["persist_error"])
        self.assertIn("No space left", ops.journal_view()["store"]["error"])
        self.restart()
        self.assertEqual([e["seq"] for e in ops.JOURNAL], [1])  # the second never reached the disk
        ops.call(None, ["docker", "version", "-f", "x"])
        self.assertGreater(ops.JOURNAL[-1]["seq"], lost["rev"])

    def test_no_reserved_number_left_refuses_the_command(self):
        real = ops.jappend

        def broken(events):
            raise OSError(30, "Read-only file system")
        ops.jappend = broken
        try:
            with self.assertRaises(RuntimeError) as cm:
                ops.call(None, ["docker", "pause", "x"])
        finally:
            ops.jappend = real
        self.assertIn("not run", str(cm.exception))
        self.assertEqual(self.d.ran, [])

    def test_a_command_running_at_a_restart_is_interrupted_with_a_new_rev(self):
        block = Blocking(self.d)
        ops.subprocess.run = block
        t = threading.Thread(target=lambda: ops.call(None, ["docker", "version", "-f", "x"]), daemon=True)
        t.start()
        for _ in range(100):
            if os.path.exists(ops.journal_path()) and any(e["ev"] == "entry" for e in self.jlines()):
                break
            threading.Event().wait(0.01)
        self.restart()  # ops died while it ran
        e = ops.JOURNAL[0]
        self.assertEqual((e["state"], e["rc"]), ("interrupted", None))
        self.assertIn("outcome unknown", e["error"])
        self.assertGreater(e["rev"], e["seq"])
        self.restart()  # a second start does not move it again
        self.assertEqual(ops.JOURNAL[0]["rev"], e["rev"])
        block.go.set()
        t.join(5)

    def test_a_torn_line_is_said_and_numbering_jumps_past_it(self):
        ops.call(None, ["docker", "version", "-f", "x"])
        with open(ops.journal_path(), "a") as fh:
            fh.write('{"ev": "reserve", "thr')
        self.restart()
        self.assertIn("not read", ops.JSTORE["load_error"])
        self.assertGreater(ops.COUNTS["journal_seq"], 2 * ops.RESERVE)

    def test_an_older_state_file_journal_is_read(self):
        with open(ops.STATE_FILE, "w") as fh:
            json.dump({"version": 2, "faults": {}, "history": [], "journal_seq": 7, "journal": [
                {"seq": 6, "cmd": ["docker", "ps"], "rc": 0, "out": ""},
                {"seq": 7, "cmd": ["docker", "ps"], "rc": None, "out": "timed out after 20s"}]}, fh)
        self.restart()
        self.assertEqual([(e["seq"], e["state"]) for e in ops.JOURNAL], [(6, "done"), (7, "timeout")])
        ops.call(None, ["docker", "version", "-f", "x"])
        self.assertEqual(ops.JOURNAL[-1]["seq"], 8)

    def test_dropped_entries_say_how_far_a_cursor_missed(self):
        for _ in range(ops.JOURNAL_MAX + 3):
            ops.journal({"cmd": ["x"], "state": "running"})
        j = ops.journal_view(limit=1)
        self.assertEqual((j["dropped"], j["dropped_through_rev"]), (3, 3))


class BarrierRenewalTest(Lab):
    """Finding 15: a barrier is renewed and validated by id and ops process through the final
    gate; an expired one or one from before a restart is refused; an audit that overlaps an
    operation is not clean."""

    def test_renew_extends_and_an_expired_or_unknown_barrier_is_refused(self):
        h = ops.barrier({"hold": 5, "reason": "x"})
        self.assertEqual(h["incarnation"], ops.INCARNATION)
        r = ops.barrier({"renew": h["token"], "hold": 60})
        self.assertEqual((r["id"], r["renewed"]), (h["id"], 1))
        real = ops.mono
        ops.mono = lambda: real() + 30
        try:
            self.assertTrue(ops.blocked())  # renewed past its first 5 s
        finally:
            ops.mono = real
        ops.mono = lambda: real() + 61
        try:
            with self.assertRaises(ops.BarrierLost):
                ops.barrier({"renew": h["token"], "hold": 60})  # lapsed: never taken again silently
        finally:
            ops.mono = real
        with self.assertRaises(ops.BarrierLost):
            ops.barrier({"renew": "startup", "hold": 60})

    def test_renew_over_http_after_a_restart_is_409(self):
        with Server() as srv:
            code, h = srv.post("/barrier", {"hold": 60})
            self.assertEqual(code, 200)
            self.assertEqual([b["id"] for b in ops.faults_view()["barrier"]], [h["id"]])
            ops.HOLDS.clear()  # a restarted ops holds nothing
            code, r = srv.post("/barrier", {"renew": h["token"], "hold": 60})
            self.assertEqual(code, 409, r)
            self.assertIn("not held", r["error"])
            self.assertEqual(r["incarnation"], ops.INCARNATION)

    def run_wrapper(self, srv, *args):
        p = subprocess.Popen([sys.executable, "-I", "-", *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True,
                             env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
        out, _ = p.communicate(wrapper_script(), timeout=30)
        return p.returncode, out

    def test_wrapper_refuses_when_the_barrier_lapses_during_the_restore(self):
        real = ops.restore

        def restore(body, log):
            ops.HOLDS.clear()  # expired, or ops restarted, while restoring
            return real(body, log)
        ops.restore = restore
        try:
            with Server() as srv:
                rc, out = self.run_wrapper(srv, "down")
        finally:
            ops.restore = real
        self.assertEqual(rc, 3, out)
        self.assertIn("NOT held at the fault list", out)
        self.assertNotIn("held on for the shutdown", out)

    def test_wrapper_refuses_when_ops_restarts_between_reads(self):
        real = ops.audit_view

        def audit_view(commands=False):
            return real(commands) | {"incarnation": "another"}
        ops.audit_view = audit_view
        try:
            with Server() as srv:
                rc, out = self.run_wrapper(srv, "down")
        finally:
            ops.audit_view = real
        self.assertEqual(rc, 3, out)
        self.assertIn("another ops process", out)

    def test_audit_overlapping_an_operation_is_not_clean(self):
        real = ops.audit_one
        with Server() as srv:
            def audit_one(name):
                if name.endswith("bookie-1"):  # an /op admitted while the rows are read
                    self.assertEqual(srv.post("/op", {"op": "pause", "what": "broker", "n": 2})[0], 200)
                return real(name)
            ops.audit_one = audit_one
            try:
                a = ops.audit_view()
            finally:
                ops.audit_one = real
        self.assertFalse(a["consistent"])
        self.assertFalse(a["clean"])
        self.assertIn("an operation that changes containers ran during the read-back", a["inconsistent"])
        with ops.mutating():  # one under way when it starts
            a = ops.audit_view()
        self.assertIn("an operation that changes containers was under way when the read-back started",
                      a["inconsistent"])
        self.assertTrue(ops.audit_view()["consistent"] or ops.audit_view()["leftovers"])


class NamespacePredicateTest(Lab):
    """Finding 18: the periodic read-back decides by the same predicate as the restore and the
    audit, and never claims a namespace gone without Docker saying so."""

    def stopped(self, pid, sandbox):
        return {"state": "exited", "id": self.c("bookie-3")["id"], "started": "t0", "pid": pid, "sandbox": sandbox}

    def test_stopped_with_a_sandbox_is_unknown_not_gone(self):
        self.inject(kind="delay", delay_ms=100)
        f = ops.FAULTS[f"{P}-bookie-3"]
        real = ops.inspect
        ops.inspect = lambda ref, log=None: self.stopped(7, "/var/run/docker/netns/y")
        try:
            chk = ops.check(f)  # the audit's reproduction: was ok False, "the namespace is gone"
        finally:
            ops.inspect = real
        self.assertIsNone(chk["ok"])
        self.assertIn("whether the fault holds is not known", chk["error"])
        ops.inspect = lambda ref, log=None: self.stopped(0, "")
        try:
            chk = ops.check(f)
        finally:
            ops.inspect = real
        self.assertFalse(chk["ok"])
        self.assertIn("no process and no network sandbox", chk["detail"])

    def test_unread_peer_addresses_leave_a_partition_unknown(self):
        self.inject(kind="partition", peers=["zookeeper"], action="DROP")
        f = ops.FAULTS[f"{P}-bookie-3"]
        real = self.d.inspect

        def inspect(rest):  # the peers' inspect fails; the target's still answers
            return self.d.done(1, "", "boom") if rest[0] != "-f" else real(rest)
        self.d.inspect = inspect
        chk = ops.check(f)  # was ok False: "peer addresses not read back" counted as the cut failing
        self.assertIsNone(chk["ok"])
        self.assertIn("peer addresses not read back", chk["error"])

    def test_one_predicate(self):
        base = {"id": "x", "started": "t0"}
        cases = [({"state": "running", "pid": 5, "sandbox": "s"}, "present"),
                 ({"state": "paused", "pid": 5, "sandbox": "s"}, "present"),
                 ({"state": "missing", "pid": 0, "sandbox": ""}, "gone"),
                 ({"state": "exited", "pid": 0, "sandbox": ""}, "gone"),
                 ({"state": "exited", "pid": 0, "sandbox": "s"}, "unknown"),
                 ({"state": "dead", "pid": 9, "sandbox": ""}, "unknown")]
        for st, want in cases:
            self.assertEqual(ops.netns(base | st), want, st)


class HelperContainerTest(Lab):
    """Suspected: a helper whose docker run timed out may keep the target's namespace. Helpers
    are named and labelled, removed and read back gone on a timeout, and found by the audit."""

    def test_timed_out_helper_is_removed_and_read_back(self):
        self.inject(kind="delay", delay_ms=100)
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.d.hang = "tc"
        chk = ops.check(f)
        self.assertIsNone(chk["ok"])
        self.assertIn("removed (read back: no such container)", chk["error"])
        self.assertEqual(self.d.helpers, {})
        rm = [a for a in self.d.ran if a[:2] == ["docker", "rm"]]
        self.assertEqual(len(rm), 1)
        self.assertTrue(rm[0][-1].startswith(f"{P}-ops-helper-"))

    def test_helper_that_survives_is_a_leftover_in_the_audit(self):
        self.inject(kind="delay", delay_ms=100)
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.d.hang, self.d.rm_fails = "tc", True
        chk = ops.check(f)
        self.assertIn("NOT removed", chk["error"])
        self.d.hang = None
        a = ops.audit_view()
        self.assertFalse(a["clean"])
        self.assertTrue(any("helper container" in x for x in a["leftovers"]), a["leftovers"])
        self.assertEqual(len(a["helpers"]), 1)

    def test_running_helper_of_this_process_is_not_a_leftover_and_an_earlier_runs_is(self):
        name = f"{P}-ops-helper-abc"
        ops.HELPERS[name] = {"done_m": None, "stuck": False}
        self.d.helpers[name] = {"state": "running", "run": ops.INCARNATION}
        self.assertTrue(ops.audit_view()["clean"])
        self.d.helpers[f"{P}-ops-helper-old"] = {"state": "exited", "run": "earlier"}
        self.assertFalse(ops.audit_view()["clean"])

    def test_startup_removes_helpers_an_earlier_run_left(self):
        self.d.helpers[f"{P}-ops-helper-old"] = {"state": "running", "run": "earlier"}
        ops.startup()
        self.assertEqual(self.d.helpers, {})
        self.assertTrue(any("left by an earlier run" in n for n in ops.STARTUP["notes"]))

    def test_unlisted_helpers_make_the_audit_unreadable(self):
        real = ops.list_helpers

        def broken(log):
            raise RuntimeError("could not list helper containers (exit 1): boom")
        ops.list_helpers = broken
        try:
            a = ops.audit_view()
        finally:
            ops.list_helpers = real
        self.assertFalse(a["clean"])
        self.assertIsNone(a["helpers"])
        self.assertIn("boom", a["helpers_error"])


MOCK_DOCKER = """#!{python}
import json, os, sys
args = sys.argv[1:]
with open(os.environ["MOCK_DOCKER_LOG"], "a") as fh:
    fh.write(json.dumps(args) + "\\n")
if "exec" in args and "python3" in args:
    os.execv({python!r}, [{python!r}, "-I", *args[args.index("python3") + 1:]])
line = " ".join(args)
for rule in json.load(open(os.environ["MOCK_DOCKER_RULES"])):
    if rule["match"] in line:
        sys.stdout.write(rule.get("out", ""))
        sys.stderr.write(rule.get("err", ""))
        sys.exit(rule.get("rc", 0))
"""
OPS_STATE = "ps --status running -q ops"
INVENTORY = "--profile spare ps -a -q"  # every container, stopped ones included (audit-4 #15)
DOWN = "--profile spare down"
UNREADABLE = {"rc": 2, "err": "Cannot connect to the Docker daemon at unix:///var/run/docker.sock\n"}


class WrapperHarness(Lab):
    """The crashlab wrapper run by bash with a mocked docker on PATH."""

    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        d = pathlib.Path(self.tmp.name)
        (d / "bin").mkdir()
        mock = d / "bin" / "docker"
        mock.write_text(MOCK_DOCKER.format(python=sys.executable))
        mock.chmod(0o755)
        self.log, self.rules = d / "calls.jsonl", d / "rules.json"
        self.journal = d / "crashlab-journal" / "journal.jsonl"  # the wrapper's own journal, never the checkout's

    def crashlab(self, rules, *args, url="http://192.0.2.1:9"):
        self.rules.write_text(json.dumps(rules))
        env = {"PATH": f"{self.tmp.name}/bin:{os.environ['PATH']}", "MOCK_DOCKER_LOG": str(self.log),
               "MOCK_DOCKER_RULES": str(self.rules), "CRASHLAB_OPS_URL": url, "HOME": self.tmp.name,
               "CRASHLAB_JOURNAL": str(self.journal)}
        p = subprocess.Popen(["bash", str(CRASHLAB), *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL, text=True, env=env)
        out, _ = p.communicate(timeout=60)
        return p.returncode, out

    def calls(self):
        if not self.log.exists():
            return []
        return [" ".join(json.loads(line)) for line in self.log.read_text().splitlines()]

    def stopped(self):
        return any(DOWN in c for c in self.calls())


class WrapperBashTest(WrapperHarness):
    """Finding 14: the wrapper's own Bash paths, run with a mocked docker on PATH: an inventory
    that cannot be read is never taken for an empty one, and every refusal exits 3."""

    def test_unreadable_inventories_exit_3_without_stopping(self):
        rc, out = self.crashlab([{"match": OPS_STATE, **UNREADABLE}, {"match": INVENTORY, **UNREADABLE}], "down")
        self.assertEqual(rc, 3, out)  # the audit's reproduction: was 0, and the lab was stopped
        self.assertFalse(self.stopped())
        self.assertIn("could not tell whether the ops helper is running (exit 2: Cannot connect", out)

    def test_unreadable_inventory_with_force_stops_and_says_so(self):
        rc, out = self.crashlab([{"match": OPS_STATE, **UNREADABLE}], "down", "--force")
        self.assertEqual(rc, 0, out)
        self.assertTrue(self.stopped())
        self.assertIn("stopping anyway (--force)", out)

    def test_ops_absent_and_containers_unlistable_exits_3(self):
        rc, out = self.crashlab([{"match": INVENTORY, **UNREADABLE}], "down")
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("could not be listed", out)

    def test_ops_absent_while_containers_exist_exits_3(self):
        rc, out = self.crashlab([{"match": INVENTORY, "out": "abc123\n"}], "down")
        self.assertEqual(rc, 3, out)  # docs/reference.md: exits 3; it was 1
        self.assertFalse(self.stopped())

    def test_nothing_left_stops(self):
        rc, out = self.crashlab([], "down")  # no container, stopped or running, and no helper
        self.assertEqual(rc, 0, out)
        self.assertTrue(self.stopped())

    def test_ops_running_restores_and_stops_through_the_real_handler(self):
        ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 30}, [])
        finished = time.strftime("%Y-%m-%dT%H:%M:%S.1Z", time.gmtime())  # ops exits now, inside its barrier
        ops_rules = [{"match": OPS_STATE, "out": "opsid\n"}, {"match": "{{.State.StartedAt}} opsid", "out": "t0\n"},
                     {"match": "ps -a -q ops", "out": "opsid\n"},
                     {"match": "{{.State.Status}}", "out": f"exited t0 {finished}\n"}]
        with Server() as srv:
            rc, out = self.crashlab(ops_rules, "down", url=srv.url)
        self.assertEqual(rc, 0, out)
        self.assertTrue(self.stopped())
        self.assertIn("held on for the shutdown", out)
        self.assertEqual(self.c("bookie-3")["state"], "running")

    def test_ops_running_but_barrier_lost_does_not_stop(self):
        real = ops.restore

        def restore(body, log):
            ops.HOLDS.clear()
            return real(body, log)
        ops.restore = restore
        try:
            with Server() as srv:
                rc, out = self.crashlab([{"match": OPS_STATE, "out": "opsid\n"}], "down", url=srv.url)
        finally:
            ops.restore = real
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())

    def test_status_with_an_unreadable_inventory_exits_3(self):
        rc, out = self.crashlab([{"match": "ps -a", **UNREADABLE}, {"match": "ps --status running", **UNREADABLE}],
                                "status")
        self.assertEqual(rc, 3, out)
        self.assertIn("containers not listed", out)
        self.assertIn("could not tell whether the ops helper is running", out)
        self.assertIn("could not tell whether the lab container is running", out)


if __name__ == "__main__":
    unittest.main()
