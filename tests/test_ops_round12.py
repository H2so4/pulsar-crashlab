"""The ops helper and the crashlab wrapper, audit round 11, ops findings:

9. Numeric predicates are total: an integer read from the state file is checked without
   converting it to a float (math.isfinite(10**400) raises). Each record is validated in
   isolation, and whatever stops loading part way never leads to a save that drops the faults
   the file recorded: the file is copied aside and each fault not installed is an obligation
   before anything saves over it. The leftover check lists stopped containers too (docker ps -a)
   and names them.
Suspected (barrier under a backward wall step). `crashlab down` no longer proves the shutdown
   barrier from wall clocks (Docker's FinishedAt against the renewal's wall end): ops seals the
   barrier, by its own monotonic clock, so it holds with no end until that process exits."""

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

from tests import test_ops_round4 as r4
from tests.test_ops import P, Server, ops, wrapper_script
from tests.test_ops_round4 import OPS_STATE
from tests.test_ops_round5 import FakeClock
from tests.test_ops_round6 import MOCK_DOCKER, STARTED
from tests.test_ops_round10 import StateLab, history, record

TMP = tempfile.TemporaryDirectory()
B3, BR1, B1 = f"{P}-bookie-3", f"{P}-broker-1", f"{P}-bookie-1"
HUGE = 10 ** 400


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class Lab12(StateLab):
    def tearDown(self):  # this module's own directory
        for n in os.listdir(TMP.name):
            if any(t in n for t in (".malformed-", ".unreadable-", ".unloaded-")):
                os.remove(os.path.join(TMP.name, n))
        super(StateLab, self).tearDown()

    def asides(self, tag):
        return [os.path.join(TMP.name, n) for n in os.listdir(TMP.name) if f".{tag}-" in n]

    def write_raw(self, text):
        with open(ops.STATE_FILE, "w") as fh:
            fh.write(text)


class TotalNumbersTest(Lab12):
    """Finding 9: no predicate converts an untrusted integer to a float."""

    def test_predicates_are_total_over_huge_integers(self):
        for v in (HUGE, -HUGE, 2 ** 63):
            self.assertFalse(ops._num(v))  # was: OverflowError for HUGE
            self.assertFalse(ops._wall(v))
        self.assertTrue(ops._num(2 ** 62) and ops._num(-(2 ** 62)) and ops._num(1.5))
        self.assertFalse(ops._num(float("inf")) or ops._num(True) or ops._num("1"))
        self.assertIn("unreadable time", ops.wall_text(HUGE))
        self.assertIn("unreadable time", ops.wall_text(2 ** 62))  # a number, but no date

    def test_every_validator_says_why_instead_of_raising(self):
        self.assertIn("since or until", ops.fault_problem(B3, record("stop", since=HUGE)))
        chk = dict(record()["checks"][0], dur_s=HUGE)
        self.assertIn("dur_s", ops.fault_problem(B3, record(checks=[chk])))
        self.assertIn("overdue_s", ops.history_problem(history(overdue_s=HUGE)))
        self.assertIn("check gap", ops.history_problem(history(check_gaps=[{"from": 1.0, "to": 2.0, "s": HUGE,
                                                                           "why": "x"}])))
        u = ops.unresolved_entry(BR1, "x", {"kind": "stop", "target": {"id": "abc", "started": None}})
        self.assertIn("since", ops.obligation_problem(dict(u, since=HUGE)))
        self.assertIn("t is not null", ops._command_problem({"cmd": ["docker"], "t": HUGE}))

    def test_audit_reproduction_oversized_since_keeps_the_fault_as_an_obligation(self):
        good = record("pause", name=B1, target={"id": self.c("bookie-1")["id"], "started": "t0"},
                      since=time.time(), until=time.time() + 30)
        self.c("bookie-1")["state"] = "paused"
        # the audit's record: an otherwise valid stop, since=10**400 (valid JSON)
        text = json.dumps({"version": 4, "faults": {B3: record("stop", since=1.0), B1: good}, "history": []})
        text = text.replace('"since": 1.0', f'"since": {HUGE}', 1)
        self.assertIn(str(HUGE), text)
        self.write_raw(text)
        self.restart(finish=False)
        self.assertFalse([e for e in ops.STARTUP["errors"] if "failed" in e], ops.STARTUP["errors"])
        self.assertNotIn(B3, ops.FAULTS)
        self.assertIn("deadline_m", ops.FAULTS[B1])  # the well-formed neighbour is loaded and recovered
        [u] = ops.STORE["unresolved"]  # was: faults {}, unresolved [], startup error OverflowError
        self.assertEqual(u["name"], B3)
        self.assertEqual(u["kind"], "stop")
        self.assertIn("since or until is not a wall-clock time", u["problem"])
        [aside] = self.asides("malformed")  # the original, as it was
        with open(aside) as fh:
            self.assertEqual(fh.read(), text)
        saved = self.saved()  # the replacement save keeps the obligation
        self.assertEqual([x["name"] for x in saved["unresolved"]], [B3])
        self.assertIn(B1, saved["faults"])


class IsolationTest(Lab12):
    """Finding 9: one record's failure never stops another's, and loading stopped part way never
    leads to a save that drops what the file recorded."""

    def state(self):
        b1 = record("pause", name=B1, target={"id": self.c("bookie-1")["id"], "started": "t0"},
                    since=time.time(), until=time.time() + 30)
        return {"version": 4, "faults": {B3: record("stop"), B1: b1}, "history": [history(), history(label="bookie-1")],
                "journal_seq": 0}

    def test_an_exception_in_one_fault_check_isolates_that_record(self):
        self.write(self.state())
        real = ops.fault_problem

        def broken(name, f):
            if name == B3:
                raise OverflowError("int too large to convert to float")
            return real(name, f)
        ops.fault_problem = broken
        try:
            self.restart(finish=False)
        finally:
            ops.fault_problem = real
        self.assertEqual(list(ops.FAULTS), [B1])
        [u] = ops.STORE["unresolved"]
        self.assertEqual(u["name"], B3)
        self.assertIn("could not be validated (OverflowError", u["problem"])
        self.assertEqual(len(ops.HISTORY), 2)

    def test_an_exception_in_one_history_record_isolates_that_record(self):
        self.write(self.state())
        real = ops.history_problem

        def broken(h):
            if h.get("label") == "bookie-1":
                raise OverflowError("x")
            return real(h)
        ops.history_problem = broken
        try:
            self.restart(finish=False)
        finally:
            ops.history_problem = real
        self.assertEqual([h["label"] for h in ops.HISTORY], ["bookie-3"])
        self.assertIn("history [1]: could not be validated", ops.STORE["load_error"])
        self.assertEqual(sorted(ops.FAULTS), sorted([B1, B3]))

    def test_loading_stopped_before_any_fault_was_installed_opens_obligations_and_keeps_the_file(self):
        self.write(self.state())
        with open(ops.STATE_FILE) as fh:
            original = fh.read()
        real = ops.carry_obligations

        def broken(data):
            raise OverflowError("not caught by any record check")
        ops.carry_obligations = broken
        try:
            self.restart(finish=False)
        finally:
            ops.carry_obligations = real
        self.assertEqual(ops.FAULTS, {})
        self.assertTrue(any("loading the earlier run's state failed: OverflowError" in e for e in ops.STARTUP["errors"]))
        names = sorted(str(u["name"]) for u in ops.STORE["unresolved"])
        # each fault it listed, and one for the saved obligations that could not be read
        self.assertEqual(names, sorted([B1, B3, "None"]))
        [aside] = self.asides("unloaded")
        with open(aside) as fh:
            self.assertEqual(fh.read(), original)
        self.assertIn("loading stopped part way", ops.STORE["load_error"])
        saved = self.saved()  # the save after it carries every obligation
        self.assertEqual(sorted(str(u["name"]) for u in saved["unresolved"]), names)

    def test_loading_stopped_after_the_faults_were_installed_obliges_none_twice(self):
        self.write(self.state())
        real, n = ops.changed, []

        def broken():
            n.append(1)
            if len(n) == 1:  # right after FAULTS.update, in the loader
                raise OverflowError("late")
            return real()
        ops.changed = broken
        try:
            self.restart(finish=False)
        finally:
            ops.changed = real
        self.assertEqual(sorted(ops.FAULTS), sorted([B1, B3]))  # installed, and recovered
        self.assertTrue(all("deadline_m" in f for f in ops.FAULTS.values()))
        self.assertEqual(ops.STORE["unresolved"], [])  # installed faults are faults, not obligations
        self.assertEqual(len(self.asides("unloaded")), 1)

    def test_saved_obligations_survive_a_failure_after_they_were_carried(self):
        u = ops.unresolved_entry(BR1, "earlier", {"kind": "stop", "target": {"id": "abc", "started": None}})
        self.write(dict(self.state(), unresolved=[u]))
        real, n = ops.changed, []

        def broken():
            n.append(1)
            if len(n) == 1:
                raise OverflowError("late")
            return real()
        ops.changed = broken
        try:
            self.restart(finish=False)
        finally:
            ops.changed = real
        self.assertEqual([x["id"] for x in ops.STORE["unresolved"]], [u["id"]])


class LeftoverListingTest(Lab12):
    """Finding 9: the leftover check lists every container of the project, stopped ones too."""

    def test_a_stopped_container_with_no_record_is_named_not_started_and_not_exec_d(self):
        self.c("bookie-3")["state"] = "exited"  # a stop fault whose record was lost
        self.c("bookie-1")["state"] = "paused"  # a pause whose record was lost
        self.restart()
        listing = [a for a in self.d.ran if a[1] == "ps" and "{{.ID}} {{.Names}} {{.State}}" in a]
        self.assertTrue(listing and all("-a" in a for a in listing))
        self.assertTrue(any(n.startswith(f"{B3} is exited (listed with docker ps -a)") for n in ops.STARTUP["notes"]),
                        ops.STARTUP["notes"])
        self.assertEqual(self.c("bookie-3")["state"], "exited")  # never started
        self.assertFalse([a for a in self.d.ran if self.c("bookie-3")["id"] in a and a[1] in ("exec", "run", "start")])
        self.assertEqual(self.c("bookie-1")["state"], "running")  # a live one is still cleared


class SealTest(Lab12):
    """Suspected: the shutdown barrier is proven by ops' monotonic clock, not by comparing wall
    clocks across processes."""

    def setUp(self):
        super().setUp()
        self.clock, self.real_time = FakeClock(wall=2_000_000_000.0, mono=50.0), ops.time
        ops.time = self.clock

    def tearDown(self):
        ops.time = self.real_time
        super().tearDown()

    def test_the_wall_clock_proof_was_unsound_under_a_backward_step(self):
        # the old final gate: renew for 600 s, then accept a FinishedAt before the renewal's wall end
        h = ops.barrier({"hold": 900})
        until = ops.renew(h["token"], 600)["until"]
        self.clock.wall -= 3600  # the host's wall clock steps back an hour
        self.clock.m += 601  # the stop is delayed past the monotonic expiry
        self.assertEqual(ops.blocked(), "")  # the barrier lapsed: faults could be admitted
        finished = self.clock.time()
        self.assertLess(finished, until)  # yet the wall comparison would have vouched for it
        with self.assertRaises(ops.BarrierLost):  # a lapsed barrier can no longer be sealed
            ops.barrier({"seal": h["token"]})

    def test_a_sealed_barrier_holds_whatever_either_clock_does(self):
        h = ops.barrier({"hold": 900})
        r = ops.barrier({"seal": h["token"]})
        self.assertIs(r["sealed"], True)
        self.assertEqual((r["id"], r["incarnation"], r["until"]), (h["id"], ops.INCARNATION, None))
        for wall, m in ((-3600, 10_000), (+86_400, 10_000_000)):
            self.clock.wall += wall
            self.clock.m += m
            self.assertTrue(ops.blocked())
        [v] = ops.faults_view()["barrier"]
        self.assertEqual(v["sealed"], r["sealed_at"])
        self.assertIsNone(v["until"])
        again = ops.barrier({"renew": h["token"], "hold": 1})  # a renewal never puts an end back
        self.assertIs(again["sealed"], True)
        self.clock.m += 10
        self.assertTrue(ops.blocked())
        self.assertIs(ops.barrier({"seal": h["token"]})["sealed"], True)  # idempotent
        ops.barrier({"release": h["token"]})  # its holder can still release it
        self.assertEqual(ops.blocked(), "")

    def test_seal_refuses_the_startup_hold_and_unknown_tokens(self):
        ops.HOLDS[ops.STARTUP_HOLD] = {"id": ops.STARTUP_HOLD, "reason": "x", "since": 1.0, "until": None,
                                       "until_m": None, "renewed": 0}
        for t in (ops.STARTUP_HOLD, "nope", 5, None):
            with self.assertRaises(ops.BarrierLost):
                ops.barrier({"seal": t})

    def test_a_sealed_barrier_refuses_faults_over_http(self):
        with Server() as srv:
            _, h = srv.post("/barrier", {"hold": 900})
            code, r = srv.post("/barrier", {"seal": h["token"]})
            self.assertEqual((code, r["sealed"]), (200, True))
            self.clock.m += 10_000
            code, _ = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
            self.assertEqual(code, 409)
            self.clock.m += 10_000
            code, r = srv.post("/barrier", {"seal": "nope"})
            self.assertEqual(code, 409, r)


class WrapperSealTest(r4.WrapperHarness):
    """Suspected: down seals the barrier and stops ops; Docker's FinishedAt is never compared."""

    def setUp(self):
        super().setUp()
        (pathlib.Path(self.tmp.name) / "bin" / "docker").write_text(MOCK_DOCKER.format(python=sys.executable))

    def ops_rules(self, finished, started=STARTED):
        return [{"match": OPS_STATE, "out": "opsid\n"},
                {"match": "inspect -f {{.State.StartedAt}} opsid", "out": STARTED + "\n"},
                {"match": "stop -t 10 ops"},
                {"match": "ps -a -q ops", "out": "opsid\n"},
                {"match": "inspect -f {{.State.Status}}", "out": f"exited {started} {finished}\n"}]

    def down(self, rules):
        ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 30}, [])
        with Server() as srv:
            return self.crashlab(rules, "down", url=srv.url)

    def test_down_seals_then_stops_and_compares_no_wall_clock(self):
        for finished in ("2099-01-01T00:00:00.5Z", "1999-01-01T00:00:00.5Z"):  # either side of any deadline
            self.log.unlink(missing_ok=True)
            ops.HOLDS.clear()
            rc, out = self.down(self.ops_rules(finished))
            self.assertEqual(rc, 0, out)
            self.assertTrue(self.stopped())
            self.assertIn("sealed and held on for the shutdown", out)
            self.assertIn("unrestarted, its barrier", out)
            self.assertNotIn("@@", out)
            [h] = ops.HOLDS.values()  # sealed: held with no end in the (still running) test ops
            self.assertIsNotNone(h["sealed_at"])
            self.assertIsNone(h["until_m"])

    def test_a_refused_seal_does_not_stop(self):
        real = ops.seal

        def lapsed(token):
            ops.HOLDS.clear()  # it lapsed between the read-back and the seal
            return real(token)
        ops.seal = lapsed
        try:
            rc, out = self.down(self.ops_rules("2026-12-07T10:00:01Z"))
        finally:
            ops.seal = real
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("NOT sealed for the shutdown", out)
        self.assertFalse(any("stop -t 10 ops" in c for c in self.calls()))

    def test_a_restarted_ops_still_does_not_stop(self):
        rc, out = self.down(self.ops_rules("2026-12-07T10:00:01Z", started="2026-12-07T11:00:00Z"))
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("ops was restarted during down", out)


class WrapperScriptSealTest(Lab12):
    def test_wrapper_without_a_seal_releases_and_gives_no_marker(self):
        real = ops.seal

        def other(token):
            return real(token) | {"id": "another"}
        ops.seal = other
        try:
            with Server() as srv:
                p = subprocess.Popen([sys.executable, "-I", "-", "down"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True,
                                     env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
                out, _ = p.communicate(wrapper_script(), timeout=30)
        finally:
            ops.seal = real
        self.assertEqual(p.returncode, 3, out)
        self.assertNotIn("Traceback", out)
        self.assertNotIn("@@shutdown-sealed", out)
        self.assertIn("barrier released", out)
        self.assertEqual(ops.blocked(), "")


if __name__ == "__main__":
    unittest.main()
