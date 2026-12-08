"""The ops helper and the crashlab wrapper, audit round 13, ops findings:

6. (producer, C47) every listed fault carries overdue_s, on the monotonic clock: null while
   time is left, >= 0 once due; left (whole seconds, rounded up) is 0 exactly when it is due,
   so no reader can take a 0 left for "due" while time remains or read an age from it.
10. Every count ops saves and its loader validates (_count, count_of) stays within that bound
   when ops updates it: a count that would pass it is held at COUNT_MAX and marked
   <name>_saturated; journal numbering, which must stay unique, refuses instead. Tested
   accepted boundary -> update -> save -> reload, through the real update paths.
12. The wrapper's journal records argv exactly: valid UTF-8 as a JSON string with control
   characters as \\u escapes, any other bytes as {"b64": ...}, with argv_b64 on the line."""

import base64
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

from tests import test_ops_round4 as r4
from tests.test_ops import P, Server, ops
from tests.test_ops_round4 import OPS_STATE
from tests.test_ops_round6 import MOCK_DOCKER
from tests.test_ops_round10 import StateLab, history, record

TMP = tempfile.TemporaryDirectory()
B3 = f"{P}-bookie-3"
MAX = ops.COUNT_MAX


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class Lab14(StateLab):
    def tearDown(self):
        for n in os.listdir(TMP.name):
            if any(t in n for t in (".malformed-", ".unreadable-", ".unloaded-")):
                os.remove(os.path.join(TMP.name, n))
        ops.COUNTS.update(history_dropped_saturated=False, journal_dropped_saturated=False)
        ops.STORE.update(unresolved_resolved_dropped_saturated=False)
        super(StateLab, self).tearDown()

    def reload(self):
        """What a new ops process reads: the files on disk, nothing in memory."""
        ops.JOURNAL.clear()
        ops.COUNTS.update(journal_seq=0, journal_dropped=0, journal_dropped_through_rev=0, history_dropped=0,
                          history_dropped_saturated=False, journal_dropped_saturated=False)
        ops.JSTORE.update(reserved=0, lines=0, error=None, load_error=None, loaded_from=None)
        self.restart(finish=False)


# ---- finding 6 (producer side of C47) -------------------------------------------------------

class OverdueTest(Lab14):
    """left and overdue_s agree: left 0 exactly when overdue_s is a number."""

    def view(self):
        [v] = ops.faults_view()["faults"]
        return v

    def test_audit_fixture_overdue_s_120_with_left_0(self):
        self.inject(kind="pause", seconds=30)
        ops.FAULTS[B3]["deadline_m"] = ops.mono() - 120  # due 120 s ago (the watchdog is not running here)
        v = self.view()
        self.assertEqual(v["left"], 0)
        self.assertGreaterEqual(v["overdue_s"], 120)
        self.assertLess(v["overdue_s"], 125)
        self.assertEqual(v["restore"]["overdue_s"], v["overdue_s"])

    def test_not_due_left_is_never_0_and_overdue_s_is_null(self):
        self.inject(kind="pause", seconds=30)
        for ahead in (0.4, 0.01, 1.2, 29.6):
            ops.FAULTS[B3]["deadline_m"] = ops.mono() + ahead
            v = self.view()
            self.assertIsNone(v["overdue_s"], ahead)
            self.assertGreaterEqual(v["left"], 1, ahead)  # was round(): 0.4 s left showed as left 0
        self.assertEqual(ops.left_s({"deadline_m": 100.0}, 100.0), 0)
        self.assertEqual(ops.overdue({"deadline_m": 100.0}, 100.0), 0.0)
        self.assertEqual(ops.left_s({"deadline_m": 100.0}, 99.999), 1)
        self.assertIsNone(ops.overdue({"deadline_m": 100.0}, 99.999))


# ---- finding 10 -----------------------------------------------------------------------------

def cmd_record(i=0):
    return {"seq": None, "rev": None, "cmd": ["docker", "inspect", "x"], "line": f"docker inspect x #{i}", "rc": 0,
            "out": "", "t": 1.0, "dur_s": 0.1, "state": "done", "error": None, "by": "test"}


class SaturationTest(Lab14):
    """Accepted boundary -> ordinary update -> save -> reload, for every count _count() checks."""

    def test_bump_holds_at_the_bound_and_marks_it(self):
        d = {"n": MAX - 1}
        self.assertEqual(ops.bump(d, "n"), MAX)
        self.assertNotIn("n_saturated", d)  # reaching the bound is still an exact count
        self.assertEqual(ops.bump(d, "n", 5), MAX)
        self.assertIs(d["n_saturated"], True)
        self.assertTrue(ops._count(d["n"]))
        self.assertEqual(ops.bump({"fails": ops.FAILS_MAX}, "fails", 1, ops.FAILS_MAX), ops.FAILS_MAX)

    def test_audit_reproduction_commands_dropped_2_62_plus_one(self):
        self.inject(kind="pause", seconds=30)
        f = ops.FAULTS[B3]
        f["commands_dropped"] = MAX  # accepted by the loader
        f["commands"][:] = [cmd_record(i) for i in range(ops.MAX_COMMANDS)]
        ops.check_one(B3)  # a periodic read-back: its commands join the fault's, one more is dropped
        self.assertEqual(f["commands_dropped"], MAX)  # was MAX + 1 (4611686018427387905): unloadable
        self.assertIs(f["commands_dropped_saturated"], True)
        self.assertEqual(ops.fault_problem(B3, ops.strip_mono(self.saved()["faults"][B3])), "")
        self.reload()
        self.assertIn(B3, ops.FAULTS)  # carried on, not an unresolved cleanup
        self.assertEqual(ops.STORE["unresolved"], [])
        [v] = ops.faults_view()["faults"]
        self.assertEqual((v["commands_dropped"], v["commands_dropped_saturated"]), (MAX, True))

    def test_every_fault_and_history_count_through_its_update_path(self):
        self.inject(kind="pause", seconds=30)
        f = ops.FAULTS[B3]
        f.update(checks_dropped=MAX, commands_dropped=MAX, errors_dropped=MAX, fails=ops.FAILS_MAX)
        f["checks"] = f["checks"] * ops.MAX_CHECKS
        f["commands"][:] = [cmd_record(i) for i in range(ops.MAX_COMMANDS)]
        f["errors"] = ["e"] * ops.MAX_ERRORS
        ops.check_one(B3)  # checks_dropped and commands_dropped
        self.d.stuck.add(B3)
        with self.assertRaises(RuntimeError):
            ops.revert(B3, "expired")  # errors_dropped (each try's error) and fails
        for k in ("checks_dropped", "commands_dropped", "errors_dropped"):
            self.assertEqual(f[k], MAX, k)
            self.assertIs(f[f"{k}_saturated"], True, k)
        self.assertEqual(f["fails"], ops.FAILS_MAX)
        self.assertIs(f["fails_saturated"], True)
        saved = self.saved()["faults"][B3]
        self.assertEqual(ops.fault_problem(B3, ops.strip_mono(saved)), "")
        self.reload()
        g = ops.FAULTS[B3]
        self.assertEqual(ops.STORE["load_error"], None)
        for k in ops.FAULT_SATURATED:
            self.assertIs(g[k], True, k)
        # it ends: the history entry keeps the counts and their marks, and reloads
        self.d.stuck.discard(B3)
        ops.revert(B3, "restored")
        h = ops.HISTORY[-1]
        for k in ops.HISTORY_SATURATED:
            self.assertIs(h[k], True, k)
        self.assertEqual(ops.history_problem(ops.strip_mono(self.saved()["history"][-1])), "")
        self.reload()
        self.assertIsNone(ops.STORE["load_error"])
        self.assertEqual((ops.HISTORY[-1]["errors_dropped"], ops.HISTORY[-1]["errors_dropped_saturated"]), (MAX, True))

    def test_saturated_marks_are_checked_on_load(self):
        self.assertIn("_saturated mark", ops.fault_problem(B3, record("pause", errors_dropped_saturated="yes")))
        self.assertEqual(ops.fault_problem(B3, record("pause", errors_dropped_saturated=None)), "")
        self.assertIn("_saturated mark", ops.history_problem(history(checks_dropped_saturated=1)))

    def test_history_dropped(self):
        ops.COUNTS["history_dropped"] = MAX
        ops.HISTORY.extend(dict(history()) for _ in range(ops.HISTORY_MAX))
        self.inject(kind="pause", seconds=30)
        ops.revert(B3, "restored")  # the oldest history entry is dropped and counted
        self.assertEqual(ops.COUNTS["history_dropped"], MAX)
        self.assertIs(ops.COUNTS["history_dropped_saturated"], True)
        self.assertIs(ops.faults_view()["history_dropped_saturated"], True)
        self.assertIs(self.saved()["history_dropped_saturated"], True)
        self.reload()
        self.assertIsNone(ops.STORE["load_error"])
        self.assertEqual((ops.COUNTS["history_dropped"], ops.COUNTS["history_dropped_saturated"]), (MAX, True))

    def test_history_dropped_on_load_past_the_bound(self):
        self.write({"version": 4, "faults": {}, "history": [history()] * (ops.HISTORY_MAX + 3),
                    "history_dropped": MAX - 1})
        self.reload()
        self.assertIsNone(ops.STORE["load_error"])
        self.assertEqual((ops.COUNTS["history_dropped"], ops.COUNTS["history_dropped_saturated"]), (MAX, True))
        ops.save()
        self.reload()
        self.assertEqual((ops.COUNTS["history_dropped"], ops.COUNTS["history_dropped_saturated"]), (MAX, True))

    def test_journal_dropped(self):
        ops.COUNTS.update(journal_dropped=MAX)
        ops.JOURNAL.extend({**cmd_record(i), "seq": i + 1, "rev": i + 1} for i in range(ops.JOURNAL_MAX))
        ops.COUNTS["journal_seq"] = ops.JOURNAL_MAX
        ops.journal({**cmd_record(), "state": "running"})  # the oldest is dropped and counted
        self.assertEqual((ops.COUNTS["journal_dropped"], ops.COUNTS["journal_dropped_saturated"]), (MAX, True))
        ops.compact()
        ops.save()
        self.reload()
        self.assertIsNone(ops.JSTORE["load_error"])
        self.assertEqual((ops.COUNTS["journal_dropped"], ops.COUNTS["journal_dropped_saturated"]), (MAX, True))
        self.assertIs(ops.journal_view()["dropped_saturated"], True)
        self.assertIs(ops.faults_view()["journal_dropped_saturated"], True)

    def test_journal_numbering_refuses_when_exhausted_and_says_so(self):
        ops.COUNTS["journal_seq"] = MAX - 1
        ops.JSTORE["reserved"] = MAX - 1
        e = {**cmd_record(), "state": "running"}
        ops.journal(e)  # the last number: reserved up to the bound, never past it
        self.assertEqual(e["seq"], MAX)
        self.assertEqual(ops.JSTORE["reserved"], MAX)
        with self.assertRaisesRegex(RuntimeError, "journal numbering exhausted"):
            ops.journal({**cmd_record(), "state": "running"})
        self.assertIn("journal numbering exhausted", ops.JSTORE["error"])
        self.assertEqual(ops.COUNTS["journal_seq"], MAX)  # nothing given twice, nothing past the bound
        ops.save()
        self.reload()  # the journal file and state file it wrote read back
        self.assertIsNone(ops.JSTORE["load_error"])
        self.assertIsNone(ops.STORE["load_error"])
        self.assertEqual(ops.COUNTS["journal_seq"], MAX)
        with self.assertRaisesRegex(RuntimeError, "journal numbering exhausted"):
            ops.next_number()

    def test_a_command_is_not_run_without_a_number(self):
        ops.COUNTS["journal_seq"] = ops.JSTORE["reserved"] = MAX
        before = len(self.d.ran)
        with self.assertRaisesRegex(RuntimeError, "not run"):
            ops.run(["docker", "inspect", B3])
        self.assertEqual(len(self.d.ran), before)

    def test_lost_journal_numbers_carry_on_to_the_bound_not_past_it(self):
        self.write({"version": 4, "faults": {}, "history": [], "journal_seq": MAX - 5})
        if os.path.exists(ops.journal_path()):
            os.remove(ops.journal_path())
        self.reload()  # version >= 3 and no journal file: far past what was used, capped
        self.assertEqual(ops.COUNTS["journal_seq"], MAX)
        self.assertTrue(ops._count(ops.COUNTS["journal_seq"]))
        ops.save()
        self.reload()
        self.assertIsNone(ops.STORE["load_error"])

    def test_unresolved_resolved_dropped(self):
        ops.STORE["unresolved_resolved_dropped"] = MAX
        ops.STORE["unresolved_resolved"] = [{"id": f"u-{i}"} for i in range(ops.OBLIGATIONS_KEPT)]
        ops.keep_resolved({"id": "u-new"})
        self.assertEqual(ops.STORE["unresolved_resolved_dropped"], MAX)
        self.assertIs(ops.STORE["unresolved_resolved_dropped_saturated"], True)
        # and on load: a saved count at the bound and a malformed resolved record to drop
        opened, resolved, dropped, problems = ops.carry_obligations(
            {"unresolved_resolved_dropped": MAX, "unresolved_resolved": [{"id": "bad"}]})
        ops.take_obligations(opened, resolved, dropped)
        self.assertEqual((ops.STORE["unresolved_resolved_dropped"], ops.STORE["unresolved_resolved_dropped_saturated"]),
                         (MAX, True))
        ops.save()
        saved = self.saved()
        self.assertEqual((saved["unresolved_resolved_dropped"], saved["unresolved_resolved_dropped_saturated"]),
                         (MAX, True))
        self.reload()
        self.assertIsNone(ops.STORE["load_error"])
        self.assertEqual((ops.STORE["unresolved_resolved_dropped"], ops.STORE["unresolved_resolved_dropped_saturated"]),
                         (MAX, True))


# ---- finding 12 -----------------------------------------------------------------------------

def decode(v):
    """The exact bytes a journal value records."""
    return base64.b64decode(v["b64"]) if isinstance(v, dict) else v.encode()


class WrapperArgvTest(r4.WrapperHarness):
    """The wrapper's journal holds each argument's exact bytes."""

    def setUp(self):
        super().setUp()
        (pathlib.Path(self.tmp.name) / "bin" / "docker").write_text(MOCK_DOCKER.format(python=sys.executable))

    def run_bytes(self, *args):
        """crashlab with these arguments as bytes, its ops helper the real handler on loopback."""
        with Server() as srv:
            env = {"PATH": f"{self.tmp.name}/bin:{os.environ['PATH']}", "MOCK_DOCKER_LOG": str(self.log),
                   "MOCK_DOCKER_RULES": str(self.rules), "CRASHLAB_OPS_URL": srv.url,
                   "HOME": self.tmp.name, "CRASHLAB_JOURNAL": str(self.journal)}
            self.rules.write_text(json.dumps([{"match": OPS_STATE, "out": "opsid\n"}]))
            p = subprocess.Popen([b"bash", str(r4.CRASHLAB).encode(), *args], stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=env)
            out, _ = p.communicate(timeout=60)  # Popen: subprocess.run is the fake docker in these tests
        return p.returncode, out

    def events(self):
        raw = self.journal.read_bytes()
        raw.decode("utf-8")  # every line is valid UTF-8, strict
        return [json.loads(line) for line in raw.splitlines()]

    def test_audit_reproduction_escape_byte_and_invalid_utf8(self):
        for args in ([b"ack", b"example", b"note\x1bhere"], [b"ack", b"example", b"bad\xffbyte"]):
            if self.journal.exists():
                self.journal.unlink()
            rc, out = self.run_bytes(*args)
            ev = self.events()
            inv = ev[0]
            self.assertEqual(inv["ev"], "invoke")
            self.assertEqual([decode(a) for a in inv["argv"]], [b"./crashlab", *args])  # was "note?here"
            [start] = [e for e in ev if e["ev"] == "start"]  # the command ack ran, with the same arguments
            self.assertEqual([decode(a) for a in start["argv"]][-3:], args)
        # the escape byte, valid UTF-8: a JSON string, with \u001b; the invalid byte: base64 of the bytes
        self.journal.unlink()
        self.run_bytes(b"ack", b"example", b"note\x1bhere")
        self.assertEqual(self.events()[0]["argv"][3], "note\x1bhere")
        self.assertIn('"note\\u001bhere"', self.journal.read_text())
        self.assertIs(self.events()[0]["argv_b64"], False)
        self.journal.unlink()
        self.run_bytes(b"ack", b"example", b"bad\xffbyte")
        inv = self.events()[0]
        self.assertEqual(inv["argv"][3], {"b64": base64.b64encode(b"bad\xffbyte").decode()})
        self.assertIs(inv["argv_b64"], True)
        self.assertIs([e for e in self.events() if e["ev"] == "start"][0]["argv_b64"], True)

    def test_every_byte_but_nul_round_trips(self):
        tricky = [bytes(range(1, 128)), "é 日本 😀".encode(), b'tab\tnl\ncr\r"q"\\', b"\xed\xa0\x80",
                  b"\xc0\xaf", b"\xf4\x90\x80\x80", b"\xe2\x82", b"", bytes(range(128, 256))]
        for t in tricky:
            if self.journal.exists():
                self.journal.unlink()
            self.run_bytes(b"ack", b"id", t)
            inv = self.events()[0]
            self.assertEqual(decode(inv["argv"][3]), t, t)
            try:
                t.decode("utf-8")
                self.assertIsInstance(inv["argv"][3], str, t)  # valid UTF-8 is a string
            except UnicodeDecodeError:
                self.assertIsInstance(inv["argv"][3], dict, t)  # surrogates, overlongs, past U+10FFFF, cut

    def test_plain_arguments_stay_strings(self):
        rc, out = self.crashlab([], "down")
        ev = self.events()
        self.assertEqual(ev[0]["argv"], ["./crashlab", "down"])
        self.assertIs(ev[0]["argv_b64"], False)
        [start] = [e for e in ev if e["ev"] == "start"]
        self.assertEqual(start["argv"], ["docker", "compose", "--profile", "spare", "down"])
        self.assertIs(start["argv_b64"], False)

    def test_an_output_tail_cut_inside_a_character_stays_a_string(self):
        src = r4.CRASHLAB.read_text()
        fn = src[src.index("drop_cut() {"):]
        fn = fn[:fn.index("\n}\n") + 3]
        p = subprocess.Popen([b"bash", b"-c", fn.encode() + b'drop_cut "$1"', b"x", b"\x80\xbfabc \xc3\xa9"],
                             stdout=subprocess.PIPE)
        self.assertEqual(p.communicate(timeout=10)[0], "abc é".encode())


if __name__ == "__main__":
    unittest.main()
