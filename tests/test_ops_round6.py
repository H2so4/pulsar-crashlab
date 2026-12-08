"""The ops helper and the crashlab wrapper, audit round 5: a fault or operation can be bound to
the container the caller means (expect_id, contract C16); /versions ages each container's
identity by its inspection on ops' monotonic clock (C20); every fault has an immutable,
persisted instance id (C15); and `crashlab down` follows its barrier until ops has exited
(finding 19)."""

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

from tests import test_ops_round4 as r4
from tests.test_ops import Lab, P, Server, ops
from tests.test_ops_round4 import DOWN, OPS_STATE
from tests.test_ops_round5 import FakeClock

TMP = tempfile.TemporaryDirectory()
HEX_A, HEX_B = "a" * 64, "b" * 64


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


def mutations(d) -> list[list[str]]:
    return [a for a in d.ran if a[1] in d.MUTATING]


class ExpectIdTest(Lab):
    """Finding 13 / C16: a recreation between targeting and injection is refused, never acted on."""

    def setUp(self):
        super().setUp()
        self.c("bookie-3")["id"] = HEX_A

    def test_matching_id_injects_by_that_id_and_shows_it(self):
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10,
                                            "expect_id": HEX_A})
        self.assertEqual(code, 200, got)
        self.assertEqual(got["fault"]["container_id"], HEX_A)
        self.assertIn(["docker", "pause", HEX_A], self.d.ran)
        self.assertNotIn("expect_id", self.saved()["faults"][f"{P}-bookie-3"])

    def test_recreated_container_is_refused_with_409_and_nothing_done(self):
        # the audit's case: the run targeted bookie-3 (id a...), then it was recreated (id b...)
        self.c("bookie-3")["id"] = HEX_B
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "delay", "delay_ms": 100,
                                            "seconds": 10, "expect_id": HEX_A})
        self.assertEqual(code, 409, got)
        self.assertEqual(got["error"], f"container changed: expected {HEX_A[:12]}, found {HEX_B[:12]}")
        self.assertEqual(mutations(self.d), [])
        self.assertEqual(ops.FAULTS, {})
        self.assertFalse(os.path.exists(ops.STATE_FILE) and self.saved()["faults"])

    def test_missing_container_is_refused_as_missing(self):
        del self.d.c[f"{P}-bookie-3"]
        with self.assertRaises(ops.Conflict) as e:
            ops.inject({"what": "bookie", "n": 3, "kind": "kill", "seconds": 10, "expect_id": HEX_A}, [])
        self.assertEqual(str(e.exception), f"container changed: expected {HEX_A[:12]}, found missing")

    def test_expect_id_must_be_a_full_id(self):
        with Server() as srv:
            for bad in ("aaaa", HEX_A.upper(), 7, HEX_A + "0"):
                code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "kill", "seconds": 10,
                                                "expect_id": bad})
                self.assertEqual(code, 400, (bad, got))
                self.assertIn("expect_id", got["error"])
        self.assertEqual(mutations(self.d), [])

    def test_without_expect_id_nothing_changes(self):
        got = ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 10}, [])
        self.assertEqual(got["fault"]["container_id"], HEX_A)

    def test_op_verbs_take_expect_id_too(self):
        with Server() as srv:
            code, got = srv.post("/op", {"what": "bookie", "n": 3, "op": "stop", "expect_id": HEX_B})
            self.assertEqual(code, 409, got)
            self.assertEqual(mutations(self.d), [])
            code, got = srv.post("/op", {"what": "bookie", "n": 3, "op": "stop", "expect_id": HEX_A})
        self.assertEqual(code, 200, got)
        self.assertIn(["docker", "stop", HEX_A], self.d.ran)
        self.assertEqual(self.c("bookie-3")["state"], "exited")


class VersionsInspectAgeTest(Lab):
    """Finding 13 / C20: the identity is aged from its inspection, on ops' monotonic clock,
    when the reply is built; work after the inspect (jars, digests, engine) ages it."""

    def setUp(self):
        super().setUp()
        self.clock, self.real_time = FakeClock(), ops.time
        ops.time = self.clock

        def run(args, **kw):
            if args[:2] == ["docker", "version"]:
                self.clock.m += 40  # the engine version takes 40 s; the wall clock is not used
            return self.d(args, **kw)
        ops.subprocess.run = run

    def tearDown(self):
        ops.time = self.real_time
        super().tearDown()

    def test_inspect_age_counts_the_work_after_the_inspect(self):
        v = ops.versions_view()
        for row in v["containers"]:
            self.assertEqual(row["inspect_age_s"], 40)  # was only inspected_at, read as fresh on arrival
            self.assertEqual(row["inspected_at"], 1000.0)


class InstanceTest(Lab):
    """Finding 15 / C15: an immutable instance id, from injection to history, across a restart."""

    def test_instance_in_reply_list_and_history(self):
        got = ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 10}, [])
        inst = got["fault"]["instance"]
        self.assertRegex(inst, rf"^{ops.INCARNATION}:\d+$")
        self.assertEqual(ops.faults_view()["faults"][0]["instance"], inst)
        self.assertEqual(self.saved()["faults"][f"{P}-bookie-3"]["instance"], inst)
        r = ops.restore({"all": True}, [])
        self.assertEqual(r["results"][0]["instance"], inst)
        h = ops.faults_view()["history"][0]
        self.assertEqual((h["instance"], h["container_id"]), (inst, self.c("bookie-3")["id"]))
        again = ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 10}, [])["fault"]["instance"]
        self.assertNotEqual(again, inst)  # same label, a new instance
        self.assertEqual(ops.restore({"what": "bookie", "n": 3}, [])["instance"], again)

    def test_instance_survives_an_ops_restart(self):
        inst = ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 60}, [])["fault"]["instance"]
        real = ops.INCARNATION
        ops.FAULTS.clear()
        ops.INCARNATION = "f" * 16  # a new ops process
        try:
            ops.load()
            ops.recover(time.time(), time.monotonic())
            view = ops.faults_view()
            self.assertEqual(view["incarnation"], "f" * 16)
            self.assertEqual(view["faults"][0]["instance"], inst)  # not the listing's incarnation
            ops.revert(f"{P}-bookie-3", "restored")
            self.assertEqual(ops.faults_view()["history"][-1]["instance"], inst)
        finally:
            ops.INCARNATION = real

    def test_a_fault_saved_without_an_instance_keeps_none(self):
        ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 60}, [])
        data = self.saved()
        del data["faults"][f"{P}-bookie-3"]["instance"]  # written by an older ops
        with open(ops.STATE_FILE, "w") as fh:
            json.dump(data, fh)
        ops.FAULTS.clear()
        ops.load()
        ops.recover(time.time(), time.monotonic())
        self.assertIsNone(ops.faults_view()["faults"][0]["instance"])  # unknown, never made up

    def test_failed_injection_names_its_instance(self):
        self.d.netem_shown = "qdisc netem 8001: root refcnt 2 limit 1000 delay 5ms"
        with self.assertRaises(ops.OpsError) as e:
            ops.inject({"what": "bookie", "n": 3, "kind": "delay", "delay_ms": 100, "seconds": 10}, [])
        inst = e.exception.extra["instance"]
        self.assertRegex(inst, rf"^{ops.INCARNATION}:\d+$")
        h = ops.faults_view()["history"][-1]
        self.assertEqual((h["ended"], h["instance"]), ("failed", inst))

    def test_outage_members_are_distinct_instances(self):
        got = ops.op({"what": "zookeeper", "op": "outage", "members": [1, 2], "seconds": 5}, [])
        insts = [f["instance"] for f in got["faults"]]
        self.assertEqual(len(set(insts)), 2)
        self.assertEqual(sorted(f["instance"] for f in ops.faults_view()["faults"]), sorted(insts))


MOCK_DOCKER = r4.MOCK_DOCKER.replace(
    '        sys.stdout.write(rule.get("out", ""))',
    '        import time; time.sleep(rule.get("sleep", 0))\n        sys.stdout.write(rule.get("out", ""))')
STARTED = "2026-12-07T10:00:00.123456789Z"


def utc(t: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + ".5Z"


class ShutdownBarrierTest(r4.WrapperHarness):
    """Finding 19: after the last renewal, down stops ops first and proves from Docker that ops
    exited, unrestarted and not recreated, before that renewal ran out; only then the rest."""

    def setUp(self):
        super().setUp()
        (pathlib.Path(self.tmp.name) / "bin" / "docker").write_text(MOCK_DOCKER.format(python=sys.executable))

    def ops_rules(self, finished=None, started=STARTED, ids="opsid", stop=None):
        return [{"match": OPS_STATE, "out": "opsid\n"},
                {"match": "inspect -f {{.State.StartedAt}} opsid", "out": STARTED + "\n"},
                {"match": "stop -t 10 ops", **(stop or {})},
                {"match": "ps -a -q ops", "out": ids + "\n"},
                {"match": "inspect -f {{.State.Status}}",
                 "out": f"exited {started} {finished or utc(time.time())}\n"}]

    def down(self, rules, *args, polls=None):
        ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 30}, [])
        self.rules.write_text(json.dumps(rules))
        with Server() as srv:
            env = {"PATH": f"{self.tmp.name}/bin:{os.environ['PATH']}", "MOCK_DOCKER_LOG": str(self.log),
                   "MOCK_DOCKER_RULES": str(self.rules), "CRASHLAB_OPS_URL": srv.url, "HOME": self.tmp.name,
                   "CRASHLAB_JOURNAL": str(self.journal),
                   **({"OPS_STOP_POLLS": str(polls)} if polls is not None else {})}
            p = subprocess.Popen(["bash", str(r4.CRASHLAB), "down", *args], stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, text=True, env=env)
            out, _ = p.communicate(timeout=60)  # subprocess.run is the fake Docker here
        return p.returncode, out

    def order(self):
        calls = self.calls()
        return (next(i for i, c in enumerate(calls) if "stop -t 10 ops" in c),
                next(i for i, c in enumerate(calls) if DOWN in c))

    def test_ops_stops_first_inside_its_barrier_then_the_rest(self):
        rc, out = self.down(self.ops_rules())
        self.assertEqual(rc, 0, out)
        stop_i, down_i = self.order()
        self.assertLess(stop_i, down_i)
        self.assertIn("unrestarted, its barrier", out)
        self.assertIn("sealed until it exited", out)
        self.assertNotIn("@@", out)  # the marker lines are the wrapper's own
        self.assertEqual(self.c("bookie-3")["state"], "running")

    def test_exit_time_is_not_compared_the_seal_holds_until_exit(self):
        # round 11 (suspected): FinishedAt against a wall deadline was unsound under a clock step;
        # the barrier is sealed (no end until ops exits), so Docker's exit time proves nothing either way
        rc, out = self.down(self.ops_rules(finished=utc(time.time() + 3600)))
        self.assertEqual(rc, 0, out)
        self.assertTrue(self.stopped())
        self.assertIn("sealed and held on for the shutdown", out)

    def test_restarted_ops_does_not_stop(self):
        rc, out = self.down(self.ops_rules(started="2026-12-07T11:00:00Z"))
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("ops was restarted during down", out)

    def test_recreated_ops_does_not_stop(self):
        rc, out = self.down(self.ops_rules(ids="opsid\nnewops"))
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("ops was recreated", out)

    def test_a_stop_that_hangs_is_bounded_and_refused(self):
        rc, out = self.down(self.ops_rules(stop={"sleep": 30}), polls=2)
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("ops did not stop within 2 one-second polls", out)

    def test_a_failed_stop_is_refused_and_force_goes_on(self):
        rc, out = self.down(self.ops_rules(stop={"rc": 1, "err": "boom"}))
        self.assertEqual(rc, 3, out)
        self.assertIn("docker compose stop ops failed (exit 1): boom", out)
        self.assertFalse(self.stopped())
        self.log.unlink()
        rc, out = self.down(self.ops_rules(stop={"rc": 1, "err": "boom"}), "--force")
        self.assertEqual(rc, 0, out)
        self.assertTrue(self.stopped())
        self.assertIn("stopping anyway (--force)", out)

    def test_unidentified_ops_does_not_stop(self):
        rules = self.ops_rules()
        rules[1] = {"match": "inspect -f {{.State.StartedAt}} opsid", "rc": 1, "err": "no such object"}
        rc, out = self.down(rules)
        self.assertEqual(rc, 3, out)
        self.assertFalse(self.stopped())
        self.assertIn("the ops container could not be identified", out)


if __name__ == "__main__":
    unittest.main()
