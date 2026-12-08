"""POST /reset: restore every fault, start or unpause the base containers, scale brokers back to
the base count, then read every base container back from Docker. ok only when each reads back
running; the spare bookie is left as it was and its state reported."""

import os
import tempfile
import unittest

from tests.test_ops import P, Lab, Server, ops

TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class ResetTest(Lab):
    names = (f"{P}-bookie-1", f"{P}-bookie-2", f"{P}-bookie-3", f"{P}-broker-1", f"{P}-broker-2",
             f"{P}-zookeeper-1", f"{P}-zookeeper-2", f"{P}-zookeeper-3")

    def setUp(self):
        super().setUp()
        os.environ.pop("OPS_BROKERS", None)
        real = self.d.compose

        def compose(args, env):
            if "up" in args and "--scale" in args:
                want = int(args[args.index("--scale") + 1].split("=")[1])
                have = sorted(n for n in self.d.c if n.startswith(f"{P}-broker-"))
                for i in range(len(have) + 1, want + 1):
                    self.d.add(f"{P}-broker-{i}", f"192.0.2.{60 + i}")
                for n in have[want:]:
                    del self.d.c[n]
                return self.d.done()
            return real(args, env)
        self.d.compose = compose

    def tearDown(self):
        os.environ.pop("OPS_BROKERS", None)
        super().tearDown()

    def mutations(self):
        return [a[1:3] for a in self.d.ran if a[1] in ("start", "unpause", "stop", "kill", "pause")]

    def test_a_clean_lab_changes_nothing_and_says_what_it_read(self):
        got = ops.reset({}, log := [])
        self.assertEqual(self.mutations(), [])
        self.assertIn("0 container change(s)", got["message"])
        self.assertIn("zk2 running", got["message"])
        self.assertIn("spare bookie-4 left as it was: Docker lists no such container", got["message"])
        self.assertEqual(got["states"]["broker-2"], "running")
        self.assertTrue(log)

    def test_stopped_and_paused_containers_are_started_and_read_back(self):
        self.c("zookeeper-2")["state"] = "exited"
        self.c("bookie-1")["state"] = "paused"
        got = ops.reset({}, [])
        self.assertIn(["start", f"{P}-zookeeper-2"], self.mutations())
        self.assertIn(["unpause", f"{P}-bookie-1"], self.mutations())
        self.assertEqual(got["states"]["zk2"], "running")
        self.assertEqual(got["states"]["bookie-1"], "running")
        self.assertIn("2 container change(s)", got["message"])

    def test_extra_brokers_are_scaled_back_to_the_base_count(self):
        self.d.add(f"{P}-broker-3", "192.0.2.70")
        got = ops.reset({}, [])
        self.assertNotIn(f"{P}-broker-3", self.d.c)
        self.assertTrue(any(s["step"] == "scale brokers to 2" for s in got["steps"]))

    def test_the_base_count_comes_from_ops_brokers(self):
        os.environ["OPS_BROKERS"] = "3"
        got = ops.reset({}, [])
        self.assertIn(f"{P}-broker-3", self.d.c)
        self.assertEqual(got["states"]["broker-3"], "running")
        os.environ["OPS_BROKERS"] = "9"
        with self.assertRaises(ValueError):
            ops.reset({}, [])

    def test_active_faults_are_restored_first(self):
        self.inject(kind="pause", seconds=300)
        self.assertEqual(self.c("bookie-3")["state"], "paused")
        got = ops.reset({}, [])
        self.assertEqual(ops.FAULTS, {})
        self.assertEqual(got["steps"][0]["step"], "restore faults")
        self.assertEqual(got["states"]["bookie-3"], "running")

    def test_a_container_that_does_not_come_back_fails_the_reset(self):
        self.c("zookeeper-3")["state"] = "exited"
        self.d.stuck.add(f"{P}-zookeeper-3")  # docker start reports success, the state does not change
        with self.assertRaises(ops.OpsError) as cm:
            ops.reset({}, [])
        self.assertIn("zk3 exited", str(cm.exception))
        self.assertEqual(cm.exception.extra["states"]["zk3"], "exited")

    def test_the_spare_bookie_is_left_as_it_is(self):
        self.d.add(f"{P}-bookie-4", "192.0.2.80")
        got = ops.reset({}, [])
        self.assertEqual(self.c("bookie-4")["state"], "running")
        self.assertIn("spare bookie-4 left as it was: read back running", got["message"])

    def test_options_are_refused(self):
        with self.assertRaises(ValueError):
            ops.reset({"all": True}, [])

    def test_the_route_is_mutating_and_answers(self):
        self.assertIs(ops.MUTATING["/reset"], ops.reset)
        self.c("zookeeper-1")["state"] = "exited"
        with Server() as srv:
            code, got = srv.post("/reset", {})
        self.assertEqual(code, 200, got)
        self.assertEqual(got["states"]["zk1"], "running")
        self.assertTrue(got["commands"])


class ResetFailureForwardTest(unittest.TestCase):
    def test_a_failed_reset_passes_its_steps_and_states_to_the_page(self):
        from tests.test_convo import load_lab
        L = load_lab()
        got = L.ops_error_reply({"error": "reset incomplete", "mutated": True, "steps": [{"step": "start zk2"}],
                                 "states": {"zk2": "exited"}})
        self.assertEqual(got["steps"], [{"step": "start zk2"}])
        self.assertEqual(got["states"], {"zk2": "exited"})


if __name__ == "__main__":
    unittest.main()
