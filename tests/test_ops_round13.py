"""The ops helper and the crashlab wrapper, audit round 12, ops findings:

9. Fault descriptions and action messages state what was configured or requested (a drop
   probability, the rules installed) and what was read back, never an outcome on the traffic or
   on either end. The wrapper keeps a failed port lookup's error instead of explaining it away.
10. Keeping the earlier run's state file aside is a verified prerequisite to replacing it: a
   copy under a unique, exclusively created name, fsynced and read back; while it cannot be
   kept, nothing is saved over it, and that is said (store.save_error, startup errors). The
   journal file is kept the same way before it is compacted.
11. A failed revert's backoff is capped before the power is computed, and a saved retry count
   is checked against what ops counts (fails <= FAILS_MAX); seconds against MAX_SECS.
12. crashlab journals its own mutations (argv, start and end, exit status, output tail) in a
   local file, and `./crashlab journal` prints it."""

import json
import os
import pathlib
import sys
import tempfile
import time
import unittest

from tests import test_ops_round4 as r4
from tests.test_ops import P, Server, ops
from tests.test_ops_round4 import DOWN, OPS_STATE
from tests.test_ops_round6 import MOCK_DOCKER, STARTED
from tests.test_ops_round10 import StateLab, record

TMP = tempfile.TemporaryDirectory()
B3, B1 = f"{P}-bookie-3", f"{P}-bookie-1"


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class Lab13(StateLab):
    def tearDown(self):
        for n in os.listdir(TMP.name):
            if any(t in n for t in (".malformed-", ".unreadable-", ".unloaded-")):
                os.remove(os.path.join(TMP.name, n))
        super(StateLab, self).tearDown()

    def asides(self, tag, path=None):
        base = os.path.basename(path or ops.STATE_FILE)
        return sorted(os.path.join(TMP.name, n) for n in os.listdir(TMP.name) if n.startswith(f"{base}.{tag}-"))

    def read(self, path=None):
        with open(path or ops.STATE_FILE) as fh:
            return fh.read()


# ---- finding 9 ------------------------------------------------------------------------------

OUTCOMES = ("of packets it sends dropped", "every packet it sends dropped", "silently dropped", "reset either way",
            "other packets refused", "two-way cut", "sockets stay open", "SIGSTOP", "packets it sends delayed",
            "so it was not cut", "it gets a fresh namespace")


class DescriptionTest(Lab13):
    """Finding 9: descriptions say what was configured or requested, never an observed outcome."""

    def plan(self, **kw):
        return ops.fault_plan({"what": "broker", "n": 1, "seconds": 10, **kw})

    def test_every_plan_description_is_configuration_only(self):
        plans = [self.plan(kind="delay", delay_ms=100), self.plan(kind="delay", delay_ms=100, jitter_ms=10),
                 self.plan(kind="loss", loss_pct=20), self.plan(kind="isolate"),
                 *(self.plan(kind=k) for k in ("stop", "kill", "pause")),
                 self.plan(kind="partition", action="DROP", peers=["zookeeper"])]
        for p in plans:
            for claim in OUTCOMES:
                self.assertNotIn(claim, p["what"], p["kind"])
        self.assertIn("drop probability 20% configured", self.plan(kind="loss", loss_pct=20)["what"])
        self.assertIn("not measured", self.plan(kind="loss", loss_pct=20)["what"])
        self.assertIn("drop probability 100% configured", self.plan(kind="isolate")["what"])
        self.assertIn("requested", self.plan(kind="stop")["what"])
        for action in ("DROP", "REJECT"):
            s = ops.partition_what("broker-2", {"zk1": ["192.0.2.2"]}, {"zk3": "exited"}, action)
            self.assertIn(f"{action} rules installed matching packets from or to them", s)
            for claim in OUTCOMES:
                self.assertNotIn(claim, s)
        self.assertIn("not observed", ops.partition_what("broker-2", {"zk1": ["192.0.2.2"]}, {}, "REJECT"))

    def test_audit_reproduction_loss_reply_and_fault_view_through_inject(self):
        r = self.inject(kind="loss", loss_pct=20)
        self.assertNotIn("% of packets it sends dropped", r["message"])  # was: "20% of packets it sends dropped"
        self.assertIn("drop probability 20% configured", r["message"])
        self.assertIn("read back: tc qdisc show: netem", r["message"])  # what was read back is said as such
        self.assertIn("drop probability 20% configured", ops.faults_view()["faults"][0]["what"])

    def test_audit_reproduction_reject_partition_through_http(self):
        with Server() as srv:
            code, r = srv.post("/fault", {"what": "bookie", "n": 3, "seconds": 10, "kind": "partition",
                                          "action": "REJECT", "peers": ["zookeeper"]})
        self.assertEqual(code, 200, r)
        self.assertNotIn("TCP connections reset either way", r["message"])
        self.assertIn("REJECT rules installed matching", r["message"])
        self.assertIn("REJECT rules installed matching", r["fault"]["what"])

    def test_operation_messages_say_exit_status_not_outcome(self):
        r = ops.op({"what": "bookie", "n": 3, "op": "pause"}, [])
        self.assertEqual(r["message"], f"docker pause {B3}: exit 0; its state after it was not read back")
        r = ops.op({"what": "zookeeper", "op": "outage", "members": [1], "seconds": 5}, [])
        self.assertIn("read back exited", r["message"])
        self.assertIn("is set to start them again", r["message"])
        self.assertIn("docker stop requested", r["faults"][0]["what"])


# ---- finding 10 -----------------------------------------------------------------------------

def failing(*a, **kw):
    raise OSError(28, "No space left on device")


class PreservationTest(Lab13):
    """Finding 10: no save replaces the original until a verified copy of it is kept."""

    def malformed_state(self):
        good = record("pause", name=B1, target={"id": self.c("bookie-1")["id"], "started": "t0"},
                      since=time.time(), until=time.time() + 30)
        self.c("bookie-1")["state"] = "paused"
        return {"version": 4, "faults": {B3: record("stop", since="not a time"), B1: good}, "history": []}

    def broken_preservation(self):
        real = (ops._exclusive, ops.os.link)
        ops._exclusive, ops.os.link = failing, failing
        return lambda: setattr(ops, "_exclusive", real[0]) or setattr(ops.os, "link", real[1])

    def test_audit_reproduction_failed_copy_never_lets_the_original_be_replaced(self):
        self.write(self.malformed_state())
        original = self.read()
        undo = self.broken_preservation()
        try:
            self.restart(finish=False)
            ops.try_save()  # any later save, too
            self.assertEqual(self.read(), original)  # was: replaced by the startup save
            self.assertEqual(self.asides("malformed"), [])
            self.assertIn("could not keep it aside", ops.STORE["load_error"])
            self.assertIn("not saved: the state file an earlier run left could not be kept aside",
                          ops.STORE["save_error"])
            self.assertTrue(any("was NOT kept aside" in e for e in ops.STARTUP["errors"]))
            self.assertIsNotNone(ops.PRESERVE["pending"])
            # ops still runs: the well-formed fault is carried on with, the malformed one is an obligation
            self.assertIn(B1, ops.FAULTS)
            self.assertEqual([u["name"] for u in ops.STORE["unresolved"]], [B3])
        finally:
            undo()
        ops.try_save()  # the next save keeps it aside first, then replaces it
        [aside] = self.asides("malformed")
        self.assertEqual(self.read(aside), original)
        self.assertIsNone(ops.STORE["save_error"])
        self.assertIsNone(ops.PRESERVE["pending"])
        self.assertEqual([x["name"] for x in self.saved()["unresolved"]], [B3])
        self.assertEqual(ops.STORE["kept_aside"][-1]["aside"], aside)

    def test_loading_stopped_part_way_with_a_failed_copy_saves_nothing(self):
        self.write({"version": 4, "faults": {B3: record("stop")}, "history": []})
        original = self.read()
        real = ops.carry_obligations

        def broken(data):
            raise OverflowError("not caught by any record check")
        ops.carry_obligations = broken
        undo = self.broken_preservation()
        try:
            self.restart(finish=False)
        finally:
            ops.carry_obligations = real
            undo()
        self.assertEqual(self.read(), original)  # the only copy of what was not installed
        self.assertIn("could not keep it aside", ops.STORE["load_error"])
        self.assertIn("not saved", ops.STORE["save_error"])
        self.assertEqual(sorted(str(u["name"]) for u in ops.STORE["unresolved"]), sorted([B3, "None"]))

    def test_an_unreadable_file_that_cannot_be_moved_is_not_overwritten(self):
        self.write("{not json")
        undo = self.broken_preservation()
        try:
            self.restart(finish=False)
        finally:
            undo()
        self.assertEqual(self.read(), "{not json")
        self.assertIn("could not keep it aside (moved)", ops.STORE["load_error"])
        self.assertIn("not saved", ops.STORE["save_error"])

    def test_a_move_is_a_link_then_an_unlink(self):
        self.write("{not json")
        self.restart(finish=False)
        [aside] = self.asides("unreadable")
        self.assertEqual(self.read(aside), "{not json")
        self.assertIsNone(ops.STORE["save_error"])
        self.assertIn("faults", self.saved())  # the new state file

    def test_aside_names_are_unique_and_exclusive(self):
        self.write("first")
        a = ops.preserve(ops.STATE_FILE, "malformed", False)
        self.write("second")
        b = ops.preserve(ops.STATE_FILE, "malformed", False)  # the same wall second
        self.assertTrue(a["ok"] and b["ok"])
        self.assertNotEqual(a["aside"], b["aside"])
        self.assertEqual((self.read(a["aside"]), self.read(b["aside"])), ("first", "second"))
        # a name already taken is never written over: another suffix is drawn
        real = ops.secrets.token_hex
        draws = iter([a["aside"].rsplit("-", 1)[1], "feedface"])
        ops.secrets.token_hex = lambda n: next(draws)
        try:
            when = int(a["aside"].rsplit("-", 2)[1])
            real_time = ops.time.time
            ops.time.time = lambda: when
            try:
                c = ops.preserve(ops.STATE_FILE, "malformed", False)
            finally:
                ops.time.time = real_time
        finally:
            ops.secrets.token_hex = real
        self.assertTrue(c["ok"], c)
        self.assertTrue(c["aside"].endswith("-feedface"))
        self.assertEqual(self.read(a["aside"]), "first")

    def test_a_copy_that_does_not_read_back_equal_is_not_kept(self):
        self.write("original")
        real = ops.os.fdopen

        def short(fd, mode):
            fh = real(fd, mode)
            w = fh.write
            fh.write = lambda data: w(data[:3])
            return fh
        ops.os.fdopen = short
        try:
            res = ops.preserve(ops.STATE_FILE, "malformed", False)
        finally:
            ops.os.fdopen = real
        self.assertFalse(res["ok"])
        self.assertIn("does not read back as the original", res["error"])
        self.assertEqual(self.asides("malformed"), [])  # the partial copy is removed

    def test_a_journal_with_bad_lines_is_kept_before_it_is_compacted(self):
        path = ops.journal_path()
        with open(path, "w") as fh:
            fh.write('{"ev": "reserve", "through": 1000}\nnot json\n')
        ops.load_journal({})
        [aside] = self.asides("malformed", path)
        self.assertEqual(self.read(aside), '{"ev": "reserve", "through": 1000}\nnot json\n')
        self.assertIn(aside, ops.JSTORE["load_error"])
        self.assertNotIn("not json", self.read(path))  # compacted after it was kept
        os.remove(aside)

    def test_a_journal_that_cannot_be_kept_is_not_rewritten(self):
        path = ops.journal_path()
        text = '{"ev": "reserve", "through": 1000}\nnot json\n'
        with open(path, "w") as fh:
            fh.write(text)
        undo = self.broken_preservation()
        try:
            ops.load_journal({})
            with ops.JLOCK:
                ops.compact()
            self.assertTrue(self.read(path).startswith(text))  # appended to at most, never rewritten
            self.assertIn("No space left", ops.journal_store()["keep_error"])
            self.assertIn("could not be kept aside", ops.JSTORE["error"])
        finally:
            undo()
        with ops.JLOCK:
            ops.compact()
        [aside] = self.asides("malformed", path)
        self.assertTrue(self.read(aside).startswith(text))
        self.assertNotIn("not json", self.read(path))
        self.assertIsNone(ops.journal_store()["keep_error"])
        os.remove(aside)


# ---- finding 11 -----------------------------------------------------------------------------

class RetryCountTest(Lab13):
    """Finding 11: the backoff never computes a large power, and saved counts are in their domain."""

    def test_backoff_is_capped_before_the_power(self):
        self.assertEqual([ops.retry_wait(n) for n in range(7)], [1, 2, 4, 8, 16, 30, 30])
        t0 = time.monotonic()
        self.assertEqual(ops.retry_wait(2 ** 62), 30)  # 2**(2**62) is never computed
        self.assertEqual(ops.retry_wait(10 ** 400), 30)
        self.assertLess(time.monotonic() - t0, 1)
        for bad in (-1, True, None, "3", 1.5):
            self.assertEqual(ops.retry_wait(bad), 30)

    def test_audit_reproduction_saved_fails_2_62_is_not_carried_on_with(self):
        self.assertIn("fails is more than", ops.fault_problem(B3, record("pause", fails=2 ** 62)))
        self.assertEqual(ops.fault_problem(B3, record("pause", fails=ops.FAILS_MAX)), "")
        self.write({"version": 4, "faults": {B3: record("pause", fails=2 ** 62)}, "history": []})
        self.restart(finish=False)
        self.assertNotIn(B3, ops.FAULTS)
        [u] = ops.STORE["unresolved"]
        self.assertIn("fails is more than", u["problem"])

    def test_a_failed_revert_at_the_most_holds_the_count_and_waits_30s(self):
        self.inject(kind="pause")
        ops.FAULTS[B3]["fails"] = ops.FAILS_MAX
        self.d.stuck.add(B3)
        with self.assertRaises(RuntimeError):
            ops.revert(B3, "expired")
        f = ops.FAULTS[B3]
        self.assertEqual(f["fails"], ops.FAILS_MAX)
        self.assertAlmostEqual(f["next_try_m"] - ops.mono(), 30, delta=2)
        self.assertEqual(ops.fault_problem(B3, ops.strip_mono(ops.persistable(f))), "")  # saved, and loadable again

    def test_seconds_beyond_any_timer_ops_sets_are_malformed(self):
        self.assertIn("seconds is not a count of at most", ops.fault_problem(B3, record("pause", seconds=ops.MAX_SECS + 1)))
        self.assertEqual(ops.fault_problem(B3, record("pause", seconds=ops.MAX_SECS)), "")
        self.assertEqual(ops.fault_problem(B3, record("leftover", seconds=0)), "")


# ---- finding 9 (wrapper) and 12 -------------------------------------------------------------

class WrapperJournalTest(r4.WrapperHarness):
    """Finding 12: the wrapper's own mutations are journaled; finding 9: the port error is kept."""

    def setUp(self):
        super().setUp()
        (pathlib.Path(self.tmp.name) / "bin" / "docker").write_text(MOCK_DOCKER.format(python=sys.executable))

    def events(self):
        return [json.loads(line) for line in self.journal.read_text().splitlines()]

    def commands(self):
        ev = self.events()
        ends = {e["id"]: e for e in ev if e["ev"] == "end"}
        return [(" ".join(e["argv"]), ends.get(e["id"])) for e in ev if e["ev"] == "start"]

    def test_port_lookup_failure_is_kept_not_explained(self):
        rc, out = self.crashlab([{"match": "port lab 8091", "rc": 1, "err": "Cannot connect to the Docker daemon\n"}],
                                "status")
        self.assertNotIn("not published", out)  # was: "Lab: unknown (the lab port is not published)"
        self.assertIn("Lab: unknown (docker compose port lab 8091 failed: exit 1: Cannot connect to the Docker daemon",
                      out)
        rc, out = self.crashlab([{"match": "port lab 8091", "out": "127.0.0.1:8091\n"}], "status")
        self.assertIn("Lab: http://127.0.0.1:8091", out)
        self.assertFalse(self.journal.exists())  # status changes nothing: not journaled

    def test_down_with_nothing_left_journals_the_down(self):
        rc, out = self.crashlab([], "down")
        self.assertEqual(rc, 0, out)
        ev = self.events()
        self.assertEqual([e["ev"] for e in ev], ["invoke", "start", "end", "exit"])
        self.assertEqual(ev[0]["argv"], ["./crashlab", "down"])
        [(argv, end)] = self.commands()
        self.assertEqual(argv, "docker compose --profile spare down")
        self.assertEqual(end["exit"], 0)
        self.assertEqual(ev[-1]["exit"], 0)
        for e in ev:
            self.assertRegex(e["at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")

    def test_a_failing_up_is_journaled_with_its_status_and_output(self):
        rc, out = self.crashlab([{"match": "up -d --build", "rc": 17, "err": "build failed: no space\n"}], "up")
        self.assertEqual(rc, 17, out)
        self.assertIn("build failed: no space", out)  # still shown as it comes
        [(argv, end)] = self.commands()
        self.assertEqual(argv, "docker compose up -d --build --wait --wait-timeout 900")
        self.assertEqual(end["exit"], 17)
        self.assertIn("build failed: no space", end["out_tail"])
        self.assertEqual(self.events()[-1], {"ev": "exit", "run": self.events()[0]["run"], "at": self.events()[-1]["at"],
                                             "exit": 17})

    def test_no_journal_no_mutation(self):
        self.journal = pathlib.Path("/dev/null/crashlab/journal.jsonl")
        rc, out = self.crashlab([], "up")
        self.assertEqual(rc, 1, out)
        self.assertIn("could not write the journal", out)
        self.assertFalse(any("up -d" in c for c in self.calls()))

    def test_reset_journals_the_volume_removal_and_its_failure(self):
        rules = [{"match": "config --format json", "out": '{"name": "pc"}\n'},
                 {"match": "volume inspect", "out": "[]\n"},
                 {"match": "volume rm", "rc": 1, "err": "volume is in use\n"}]
        rc, out = self.crashlab(rules, "reset", "--yes")
        self.assertEqual(rc, 1, out)
        self.assertIn("could not remove", out)
        cmds = self.commands()
        self.assertEqual(cmds[0][0], "docker compose --profile spare down")
        argv, end = cmds[1]
        self.assertTrue(argv.startswith("docker volume rm pc_zk1 pc_zk2 pc_zk3 pc_bookie1"), argv)
        self.assertEqual(end["exit"], 1)
        self.assertIn("volume is in use", end["out_tail"])
        self.assertEqual(self.events()[0]["argv"], ["./crashlab", "reset", "--yes"])
        self.assertEqual(self.events()[-1]["exit"], 1)

    def test_journal_prints_the_file(self):
        self.crashlab([], "down")
        rc, out = self.crashlab([], "journal")
        self.assertEqual(rc, 0, out)
        self.assertIn('"argv":["docker","compose","--profile","spare","down"]', out)
        rc, out = self.crashlab([], "journal", "1")
        self.assertEqual(len([x for x in out.splitlines() if x.startswith("{")]), 1)
        self.assertIn('"ev":"exit"', out)

    def test_ack_is_journaled_with_the_command_run_in_the_ops_container(self):
        with Server() as srv:
            rc, out = self.crashlab([{"match": OPS_STATE, "out": "opsid\n"}], "ack", "u-1", "gone", url=srv.url)
        self.assertEqual(rc, 3, out)  # no such obligation
        [(argv, end)] = self.commands()
        self.assertEqual(argv, "docker compose exec -T ops python3 - ack u-1 gone")
        self.assertEqual(end["exit"], 3)
        self.assertIn("u-1", end["out_tail"])

    def test_down_journals_the_gate_the_ops_stop_and_the_down_in_order(self):
        ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 30}, [])
        rules = [{"match": OPS_STATE, "out": "opsid\n"},
                 {"match": "inspect -f {{.State.StartedAt}} opsid", "out": STARTED + "\n"},
                 {"match": "stop -t 10 ops"},
                 {"match": "ps -a -q ops", "out": "opsid\n"},
                 {"match": "inspect -f {{.State.Status}}", "out": f"exited {STARTED} 2026-12-07T10:00:01Z\n"}]
        with Server() as srv:
            rc, out = self.crashlab(rules, "down", url=srv.url)
        self.assertEqual(rc, 0, out)
        self.assertTrue(any(DOWN in c for c in self.calls()))
        cmds = self.commands()
        self.assertEqual([a for a, _ in cmds], ["docker compose exec -T ops python3 - down",
                                               "docker compose stop -t 10 ops",
                                               "docker compose --profile spare down"])
        self.assertTrue(all(end["exit"] == 0 for _, end in cmds))
        self.assertIn("@@shutdown-sealed", cmds[0][1]["out_tail"])  # what the gate printed, as it printed it
        self.assertIn("restore:", cmds[0][1]["out_tail"])


if __name__ == "__main__":
    unittest.main()
