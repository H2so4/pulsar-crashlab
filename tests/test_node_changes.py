"""Node changes nobody announced become events: a container that stops, starts, restarts or is
recreated between two reads (with exit code, Docker's own times, its last log line, and whether a
fault was active on it), and bookies joining, leaving or turning read-only in ZooKeeper."""

import unittest

from pulsarlab import logic

P = "pulsar-crashlab"


def row(name, status="running", cid="a", started="2026-12-08T22:34:30.79Z", **kw):
    return {"name": f"{P}-{name}", "status": status, "id": cid, "started": started, **kw}


class ContainerChangesTest(unittest.TestCase):
    def test_first_read_and_no_change_say_nothing(self):
        self.assertEqual(logic.container_changes(None, [row("bookie-1")], []), [])
        self.assertEqual(logic.container_changes([row("bookie-1")], [row("bookie-1")], []), [])

    def test_a_bookie_that_exits_on_its_own(self):
        """The case seen live: after a pause outlasted its ZooKeeper session, bookie-1 shut itself down."""
        got = logic.container_changes([row("bookie-1")], [row(
            "bookie-1", "exited", exit_code=0, finished="2026-12-08T22:39:04.246Z", oom_killed=False,
            log_tail={"exceptions": [["SessionExpiredException", 4], ["RejectedExecutionException", 3]],
                      "last": ["INFO Closed component bookie-server in shutdown hook successfully. Exiting."]})], [])
        self.assertEqual(len(got), 1)
        m = got[0]
        self.assertTrue(m.startswith("bookie-1: stopped (exit code 0; Docker's finish time 22:39:04 UTC)"), m)
        self.assertIn("exceptions named in its last log lines: SessionExpiredException ×4, RejectedExecutionException ×3", m)
        self.assertIn("its last log record: INFO Closed component bookie-server", m)
        self.assertIn("with no fault on it in the ops helper's fault list", m)

    def test_a_change_as_a_fault_ends_says_so(self):
        m = logic.container_changes([row("bookie-1", "paused")], [row("bookie-1")], [],
                                    [{"label": "bookie-1", "kind": "pause"}])[0]
        self.assertEqual(m, "bookie-1: unpaused, as the pause fault on it ended (since the previous read)")

    def test_fault_context_and_unknown_fault_list(self):
        prev, cur = [row("broker-2")], [row("broker-2", "exited", exit_code=137, finished="2026-12-08T22:00:00Z")]
        self.assertIn("while a kill fault the ops helper holds was active on it",
                      logic.container_changes(prev, cur, [{"label": "broker-2", "kind": "kill"}])[0])
        self.assertIn("is not known", logic.container_changes(prev, cur, None)[0])

    def test_oom_and_missing_details_are_said(self):
        self.assertIn("its last log lines name no exception", logic.container_changes(
            [row("bookie-2")], [row("bookie-2", "exited", log_tail={"exceptions": [], "last": []})], [])[0])
        m = logic.container_changes([row("bookie-2")], [row("bookie-2", "exited", oom_killed=True, log_tail_error="boom")], [])[0]
        self.assertIn("exit code not reported", m)
        self.assertIn("killed by the kernel for running out of memory", m)
        self.assertIn("finish time not reported", m)
        self.assertIn("its log was not read (boom)", m)

    def test_start_pause_restart_recreate_appear_go(self):
        ch = logic.container_changes
        self.assertIn("running again (Docker's start time 22:40:00 UTC)",
                      ch([row("zookeeper-2", "exited")], [row("zookeeper-2", started="2026-12-08T22:40:00Z")], [])[0])
        self.assertTrue(ch([row("zookeeper-2")], [row("zookeeper-2")], [])[0:] == [])
        self.assertTrue(ch([row("zookeeper-2")], [row("zookeeper-2", "paused")], [{"label": "zk2", "kind": "pause"}])[0]
                        .startswith("zk2: paused, while a pause fault"))
        self.assertTrue(ch([row("proxy-1", "paused")], [row("proxy-1")], [])[0].startswith("proxy-1: unpaused"))
        m = ch([row("bookie-3")], [row("bookie-3", started="2026-12-08T23:00:00Z", exit_code=1)], [])[0]
        self.assertIn("restarted between two reads (Docker's start time 23:00:00 UTC; its last run ended (exit code 1", m)
        self.assertIn("recreated", ch([row("broker-1")], [row("broker-1", cid="b")], [])[0])
        self.assertIn("a new container appeared", ch([], [row("bookie-4")], [])[0])
        self.assertIn("no longer listed by Docker", ch([row("broker-3")], [], [])[0])


class BookieRegistryChangesTest(unittest.TestCase):
    @staticmethod
    def reg(rw, ro=()):
        return {"bookies": [{"name": n} for n in rw], "bookies_readonly": [{"name": n} for n in ro]}

    def test_leave_join_and_read_only(self):
        ch, r = logic.bookie_registry_changes, self.reg
        self.assertEqual(ch(r(["bookie-1", "bookie-2"]), r(["bookie-1", "bookie-2"])), [])
        self.assertIn("bookie-1's registration left ZooKeeper's bookie registry (it was writable)",
                      ch(r(["bookie-1", "bookie-2"]), r(["bookie-2"]))[0])
        self.assertEqual(ch(r(["bookie-2"]), r(["bookie-1", "bookie-2"])),
                         ["bookie-1 registered in ZooKeeper's bookie registry as writable"])
        m = ch(r(["bookie-1"]), r([], ["bookie-1"]))[0]
        self.assertTrue(m.startswith("bookie-1 is now registered read-only (was writable): it takes no new writes"), m)

    def test_unread_registry_says_nothing(self):
        self.assertEqual(logic.bookie_registry_changes(None, self.reg(["bookie-1"])), [])
        self.assertEqual(logic.bookie_registry_changes({"bookies": None, "bookies_readonly": None}, self.reg([])), [])


if __name__ == "__main__":
    unittest.main()
