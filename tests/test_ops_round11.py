"""The ops helper, audit round 10, ops findings:

4. Resolving an unresolved cleanup obligation is bound to the container id recorded with it.
   A container now under the same name is not the one the obligation named: its state never
   resolves it, and the read-back says so. Without a recorded id no read-back can resolve it;
   only an acknowledgement does.
5. A saved fault's label is the label of its container (its name, its key). Every monotonic
   field (*_m) of what the state file holds is dropped on load, so a saved read-back is "not
   read back since ops started" until this process reads the fault back.
11. Formatting a wall-clock time for display is total. Saved wall-clock times are bounded, and
    nothing in one record stops recovery or the journal from loading."""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest

from tests.test_ops import P, Server, ops, wrapper_script
from tests.test_ops_round10 import StateLab, history, record

TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


B3, BR1 = f"{P}-bookie-3", f"{P}-broker-1"


def obligation(kind="stop", cid="old0container", name=BR1, **kw):
    """An open obligation as this ops saves it."""
    return {**ops.unresolved_entry(name, "its record in the state file is malformed: x",
                                   {"kind": kind, "target": {"id": cid, "started": "t0"},
                                    "netem": ["delay", "5ms"] if kind == "delay" else None, "partition": None}), **kw}


class Lab11(StateLab):
    def container(self, key, name, cid, state):
        """A container in the fake Docker under its own name and id (renamed or replaced)."""
        self.d.c[key] = {"name": name, "id": cid, "state": state, "started": "t0", "ip": "192.0.2.77",
                         "qdisc": "qdisc noqueue 0: root refcnt 2", "ipt": [], "image": "sha256:aaa"}

    def tearDown(self):  # this module's own directory (StateLab's is round 10's)
        for n in os.listdir(TMP.name):
            if ".malformed-" in n or ".unreadable-" in n:
                os.remove(os.path.join(TMP.name, n))
        super(StateLab, self).tearDown()

    def open_one(self, u):
        ops.STORE["unresolved"] = [u]
        return u


class ObligationIdentityTest(Lab11):
    """Finding 4."""

    def test_audit_reproduction_replacement_does_not_resolve(self):
        # the obligation names old0container, a stop; the container named broker-1 now is another one, running
        u = self.open_one(obligation("stop", "old0container"))
        self.assertEqual(self.c("broker-1")["state"], "running")
        ok, seen, log = ops.obligation_readback(u)
        self.assertIs(ok, False)  # was: True, "docker inspect broker-1: running"
        self.assertIn("docker inspect old0containe (recorded as broker-1): missing", seen)
        self.assertIn("the container named broker-1 now is another one", seen)
        self.assertIn("says nothing about this obligation", seen)
        self.assertEqual(ops.resolve_obligations("test"), [])
        self.assertEqual([x["id"] for x in ops.STORE["unresolved"]], [u["id"]])
        self.assertEqual(ops.STORE["unresolved_resolved"], [])
        self.assertEqual(log[0]["cmd"][-1], "old0container")  # read by the recorded id first

    def test_renamed_original_still_stopped_is_not_resolved(self):
        self.container("orig", f"{P}-broker-1-old", "old0container", "exited")
        u = self.open_one(obligation("stop", "old0container"))
        ok, seen, _ = ops.obligation_readback(u)
        self.assertIs(ok, False)
        self.assertIn("(recorded as broker-1): exited, not running", seen)
        self.assertIn("another one", seen)

    def test_renamed_original_running_is_resolved_by_its_own_read(self):
        self.container("orig", f"{P}-broker-1-old", "old0container", "running")
        u = self.open_one(obligation("stop", "old0container"))
        self.assertEqual(ops.resolve_obligations("test"), [u["id"]])
        [r] = ops.STORE["unresolved_resolved"]
        self.assertIn("docker inspect old0containe (recorded as broker-1): running", r["resolution"])
        self.assertIn("another one", r["resolution"])  # the name's container is named, and not used

    def test_same_container_still_resolves(self):
        cid = self.c("broker-1")["id"]
        u = self.open_one(obligation("delay", cid))
        self.c("broker-1")["qdisc"] = "qdisc netem 8001: root refcnt 2 limit 1000 delay 5ms"
        self.assertEqual(ops.resolve_obligations("test"), [])
        self.c("broker-1")["qdisc"] = "qdisc noqueue 0: root refcnt 2"
        self.assertEqual(ops.resolve_obligations("test"), [u["id"]])
        [r] = ops.STORE["unresolved_resolved"]
        self.assertNotIn("another one", r["resolution"])
        # the helper ran in the recorded container's namespace
        self.assertTrue(any(f"container:{cid}" in c["cmd"] for c in r["commands"]))

    def test_network_kind_with_its_container_gone(self):
        u = self.open_one(obligation("delay", "old0container"))
        ok, seen, _ = ops.obligation_readback(u)
        self.assertIs(ok, True)  # Docker reports no such container for the recorded id: no namespace either
        self.assertIn("its network namespace went with it", seen)
        self.assertIn("another one", seen)

    def test_an_answer_for_another_id_is_not_identity(self):
        # the recorded id happens to be another container's name: Docker answers for that one
        self.container("other", "old0container", "id99x00000000", "running")
        u = self.open_one(obligation("stop", "old0container"))
        ok, seen, _ = ops.obligation_readback(u)
        self.assertIsNone(ok)
        self.assertIn("not the one recorded", seen)
        self.assertEqual(ops.resolve_obligations("test"), [])

    def test_no_recorded_id_needs_an_acknowledgement(self):
        u = ops.unresolved_entry(BR1, "x", {"kind": "stop", "target": None})
        self.assertIsNone(u["container_id"])
        self.assertIn("no container id was recorded", u["cleanup"])
        self.open_one(u)
        ran = len(self.d.ran)
        self.assertEqual(ops.resolve_obligations("test"), [])
        self.assertEqual(len(self.d.ran), ran)  # nothing read: no read can identify it
        last = ops.STORE["unresolved"][0]["last_check"]
        self.assertIsNone(last["ok"])
        self.assertIn("only an acknowledgement closes it", last["detail"])
        at = last["at"]
        ops.resolve_obligations("test")
        self.assertEqual(ops.STORE["unresolved"][0]["last_check"]["at"], at)  # said once
        self.assertFalse(ops.obligations_tick(ops.mono() + 10 ** 6))  # no periodic read for it
        self.assertTrue(ops.acknowledge({"id": u["id"]}, [])["acknowledged"])

    def test_saved_id_is_never_an_option(self):
        self.assertIsNone(ops.unresolved_entry(BR1, "x", {"kind": "stop", "target": {"id": "--help"}})["container_id"])
        self.assertIn("container_id", ops.obligation_problem(obligation(container_id="--help")))

    def test_audit_fixture_id_through_load(self):
        # the audit's own fixture id (old-container) is not a container id: the saved obligation stays
        # open, as one only an acknowledgement closes, never resolved by the running namesake
        self.write({"version": 4, "faults": {}, "history": [], "unresolved": [obligation(container_id="old-container")]})
        self.restart()
        [u] = ops.STORE["unresolved"]
        self.assertIsNone(u["container_id"])
        self.assertIn("container_id is not null or a container id", u["problem"])
        self.assertEqual(ops.STORE["unresolved_resolved"], [])
        self.assertIn("only an acknowledgement closes it", u["last_check"]["detail"])

    def test_wrapper_shows_when_it_was_last_read_back(self):
        self.open_one(obligation("stop", "old0container"))
        ops.resolve_obligations("test")
        with Server() as srv:
            p = subprocess.Popen([sys.executable, "-I", "-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True,
                                 env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
            out, _ = p.communicate(wrapper_script(), timeout=30)
        self.assertEqual(p.returncode, 3, out)
        self.assertRegex(out, r"last read back at \d{4}-\d\d-\d\dT\d\d:\d\d:\d\d UTC: docker inspect old0containe")


class SavedIdentityAndClockTest(Lab11):
    """Finding 5."""

    def test_audit_reproduction_label_must_be_its_containers(self):
        f = record("pause", name=B3, label="broker-1")
        self.assertIn("label is not bookie-3", ops.fault_problem(B3, f))
        self.write({"version": 4, "faults": {B3: f}, "history": []})
        self.restart(finish=False)
        self.assertNotIn(B3, ops.FAULTS)  # was: carried on, its view saying broker-1
        [u] = ops.STORE["unresolved"]
        self.assertEqual(u["label"], "bookie-3")

    def test_history_label_is_a_lab_label(self):
        self.assertEqual(ops.history_problem(history()), "")
        self.assertIn("label", ops.history_problem(history(label="broker-1; rm")))
        self.assertIn("kind", ops.history_problem(history(kind="explode")))

    def test_audit_reproduction_foreign_check_clock(self):
        for at_m in (100, "bad", 1e300):
            with self.subTest(at_m=at_m):
                chk = {"started_at": 1.0, "started_m": at_m, "at": 1.5, "at_m": at_m, "dur_s": 0.5, "ok": True,
                       "by": "periodic", "abandoned": False, "detail": "old check", "error": None, "n_commands": 1,
                       "since_prev_s": None}
                f = record("pause", check=dict(chk), checks=[dict(chk)], verified_at_m=at_m, deadline_m=at_m,
                           next_try_m=at_m, restore_readback=dict(chk), since=time.time(), until=time.time() + 30)
                self.c("bookie-3")["state"] = "paused"
                f["target"]["id"] = self.c("bookie-3")["id"]
                self.write({"version": 4, "faults": {B3: f}, "history": []})
                self.restart(finish=False)
                g = ops.FAULTS[B3]
                self.assertNotIn("at_m", g["checks"][0])
                self.assertNotIn("at_m", g["check"])
                self.assertNotIn("verified_at_m", g)
                eff = ops.effective(g, ops.mono())  # was: age_s 1, ok true, why "old check"; or a TypeError
                self.assertEqual(eff, {"ok": None, "at": None, "age_s": None, "why": "not read back since ops started"})
                v = self.strict(ops.fault_view(g, ops.mono(), True))
                self.assertIsNone(v["check"]["age_s"])
                self.assertEqual(ops.due_checks(ops.FAULTS, ops.mono()), [B3])  # due: never read by this process
                ops.check_one(B3)  # this process reads it back: from now on it is known
                eff = ops.effective(ops.FAULTS[B3], ops.mono())
                self.assertIs(eff["ok"], True)
                self.assertIsNotNone(eff["age_s"])
                ops.FAULTS.clear()

    def test_every_monotonic_field_is_dropped_on_load(self):
        h = history(check={"at": 2.0, "at_m": 5.0, "ok": True},
                    checks=[{"at": 2.0, "at_m": 5.0, "ok": True, "started_m": 1}])
        u = obligation(last_check={"at": 3.0, "at_m": 9.0, "ok": False, "detail": "x", "by": "y"})
        self.write({"version": 4, "faults": {}, "history": [h], "unresolved": [u],
                    "startup": {"at": 1.0, "done_at": 2.0, "x_m": 3, "commands": [], "recovered": [{"left_m": 1}]}})
        self.restart(finish=False)
        text = json.dumps([list(ops.HISTORY), ops.STORE["unresolved"], ops.STARTUP["previous"]])
        self.assertNotIn('_m"', text)
        self.assertEqual(ops.STORE["unresolved"][0]["id"], u["id"])

    def test_saved_commands_are_command_records(self):
        bad = [{"cmd": "docker ps"}, {"cmd": ["docker"], "rc": "0"}, {"cmd": ["docker"], "env": {"A": 1}},
               {"cmd": ["docker"], "t": 1e100}, "docker ps", None]
        for c in bad:
            with self.subTest(c=c):
                self.assertIn("commands[0]", ops.fault_problem(B3, record(commands=[c])))
                self.assertIn("commands", ops.history_problem(history(commands=[c])))
                chk = dict(record()["checks"][0], commands=[c])
                self.assertIn("commands[0]", ops.fault_problem(B3, record(check=chk)))
        good = {"cmd": ["docker", "ps"], "line": "docker ps", "env": None, "rc": 0, "state": "done", "error": None,
                "out": "", "t": 5.0, "dur_s": 0.1, "by": "x", "seq": 1, "rev": 2}
        self.assertEqual(ops.fault_problem(B3, record(commands=[good])), "")


class TotalDatesTest(Lab11):
    """Finding 11."""

    def test_wall_text_is_total(self):
        for t in (1e100, -1e100, float("inf"), float("nan"), "x", None, True, [], 2 ** 70):
            with self.subTest(t=t):
                self.assertIn("an unreadable time", ops.wall_text(t))
        self.assertEqual(ops.wall_text(0), "1970-01-01T00:00:00Z")

    def test_wall_fields_are_bounded(self):
        self.assertIn("since", ops.obligation_problem(obligation(since=1e100)))
        self.assertIn("since or until", ops.fault_problem(B3, record(since=1e100)))
        self.assertIn("since", ops.history_problem(history(since=-5.0)))
        self.assertIn("at", ops.fault_problem(B3, record(checks=[dict(record()["checks"][0], at=1e100)])))
        self.assertIn("check gap", ops.history_problem(history(check_gaps=[{"from": 1e100, "to": None, "s": None,
                                                                           "why": "x"}])))
        self.assertIn("resolved_at", ops.obligation_problem(obligation(resolved_at=1e100, resolved_how="acknowledged",
                                                                       resolution="x", commands=[]), resolved=True))

    def jwrite(self, n):
        with open(ops.journal_path(), "w") as fh:
            fh.write(json.dumps({"ev": "reserve", "through": 50}) + "\n")
            for i in range(1, n + 1):
                fh.write(json.dumps({"ev": "entry", "entry": {"seq": i, "rev": i, "cmd": ["docker", "ps"], "rc": 0,
                                                              "state": "done", "out": "", "t": 1.0}}) + "\n")

    def test_audit_reproduction_bad_since_does_not_stop_recovery_or_the_journal(self):
        f = record("pause")
        self.c("bookie-3")["state"] = "paused"
        f["target"]["id"] = self.c("bookie-3")["id"]
        self.write({"version": 4, "faults": {B3: f}, "history": [], "journal_seq": 3,
                    "unresolved": [obligation(since=1e100)]})
        self.jwrite(3)
        self.restart(finish=False)  # was: OverflowError in load; recovery and the journal skipped
        self.assertFalse([e for e in ops.STARTUP["errors"] if "failed" in e], ops.STARTUP["errors"])
        self.assertIn(B3, ops.FAULTS)
        self.assertIn("deadline_m", ops.FAULTS[B3])  # recovered: its timer picked up again
        self.assertEqual([e["seq"] for e in ops.JOURNAL], [1, 2, 3])
        self.assertGreaterEqual(ops.COUNTS["journal_seq"], 50)
        [u] = ops.STORE["unresolved"]  # kept open, saying it was malformed
        self.assertIn("since is not a wall-clock time", u["problem"])
        self.strict(ops.faults_view(True))

    def test_any_failure_in_load_still_recovers_and_reads_the_journal(self):
        f = record("pause")
        self.c("bookie-3")["state"] = "paused"
        f["target"]["id"] = self.c("bookie-3")["id"]
        self.write({"version": 4, "faults": {B3: f}, "history": [history()], "journal_seq": 3})
        self.jwrite(3)
        real = ops.normalize_history

        def broken(h):
            raise OverflowError("a display date")
        ops.normalize_history = broken  # fails after the faults are installed
        try:
            self.restart(finish=False)
        finally:
            ops.normalize_history = real
        # round 12: the failure is isolated to that record, which is not loaded and is said
        self.assertIn("history [0]: could not be normalized (OverflowError", ops.STORE["load_error"])
        self.assertEqual(list(ops.HISTORY), [])
        self.assertIn("deadline_m", ops.FAULTS[B3])  # recovered all the same
        self.assertEqual([e["seq"] for e in ops.JOURNAL], [1, 2, 3])

    def test_journal_entries_are_command_records(self):
        with open(ops.journal_path(), "w") as fh:
            fh.write(json.dumps({"ev": "reserve", "through": 5}) + "\n")
            fh.write(json.dumps({"ev": "entry", "entry": {"seq": 1, "cmd": ["docker", "ps"], "t": 1e100}}) + "\n")
            fh.write(json.dumps({"ev": "entry", "entry": {"seq": 2, "cmd": ["docker", "ps"], "t": 1.0, "x_m": 3,
                                                          "state": "done", "rc": 0}}) + "\n")
        self.restart(finish=False)
        self.assertEqual([e["seq"] for e in ops.JOURNAL], [2])
        self.assertNotIn("x_m", ops.JOURNAL[0])
        self.assertIn("1 line(s)", ops.JSTORE["load_error"])
        self.assertIn("t is not null or a wall-clock time", ops.JSTORE["load_error"])
        self.assertGreater(ops.COUNTS["journal_seq"], ops.RESERVE)  # numbering carries on past what it may have used

    def test_wrapper_needs_no_barrier_end_time(self):
        # round 12: the shutdown is vouched for by sealing the barrier, not by a wall-clock end
        real = ops.renew

        def renew(token, secs):
            return real(token, secs) | {"until": 1e100}
        ops.renew = renew
        try:
            with Server() as srv:
                p = subprocess.Popen([sys.executable, "-I", "-", "down"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True,
                                     env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
                out, _ = p.communicate(wrapper_script(), timeout=30)
        finally:
            ops.renew = real
        self.assertEqual(p.returncode, 0, out)
        self.assertNotIn("Traceback", out)
        self.assertIn("@@shutdown-sealed ", out)
        ops.HOLDS.clear()


if __name__ == "__main__":
    unittest.main()
