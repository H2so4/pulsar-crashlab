"""The ops helper, audit round 6: every POST error reply says whether the request changed
anything (`mutated`, contract C22: false only when ops guarantees nothing changed); a restore
can be bound to the fault instance it means (`instance`, contract C23); request bodies are
decoded with bounded nesting (a deep body is a 400, never a RecursionError); and the request
line, headers and body must arrive within an absolute deadline (finding 13)."""

import json
import os
import socket
import subprocess
import tempfile
import threading
import time
import unittest

from tests.test_ops import Lab, P, Server, ops
from tests.test_ops_round6 import HEX_A, HEX_B, mutations

TMP = tempfile.TemporaryDirectory()
SLEEP = time.sleep  # Lab replaces time.sleep with a no-op (ops' own waits); the client must really wait


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


def raw_post(srv, path: str, body: bytes, headers: dict | None = None):
    """POST raw bytes; (status, decoded reply)."""
    import http.client
    host, port = srv.httpd.server_address[:2]
    conn = http.client.HTTPConnection(host, port, timeout=10)
    try:
        conn.request("POST", path, body=body, headers={"Content-Type": "application/json", **(headers or {})})
        r = conn.getresponse()
        return r.status, json.loads(r.read())
    finally:
        conn.close()


def helper_args(entry: str, *tail: str) -> list[str]:
    return ["docker", "run", "--rm", "--name", f"{P}-ops-helper-abc", "--label", "x", "--network", "container:id1",
            "--cap-add", "NET_ADMIN", "--entrypoint", entry, ops.HELPER_IMAGE, *tail]


class MutatedFlagTest(Lab):
    """Finding 10 / C22: the audit's case was a container-changed 409 carrying only a read-only
    `docker inspect`; the runner read any command as a possible mutation and scheduled a restore."""

    def setUp(self):
        super().setUp()
        self.c("bookie-3")["id"] = HEX_A

    def test_expected_container_409_says_nothing_changed(self):
        self.c("bookie-3")["id"] = HEX_B  # recreated since the caller looked
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10,
                                            "expect_id": HEX_A})
        self.assertEqual(code, 409, got)
        self.assertEqual([c["cmd"][:2] for c in got["commands"]], [["docker", "inspect"]])  # the audit's reply
        self.assertIs(got["mutated"], False)
        self.assertEqual(mutations(self.d), [])

    def test_validation_busy_and_barrier_refusals_say_nothing_changed(self):
        with Server() as srv:
            for body in ({"what": "bookie", "n": 9, "kind": "pause", "seconds": 10},
                         {"what": "bookie", "n": 3, "kind": "pause", "seconds": 1},
                         {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10, "expect_id": "short"}):
                code, got = srv.post("/fault", body)
                self.assertEqual((code, got["mutated"]), (400, False), got)
            code, got = srv.post("/restore", {"what": "bookie", "n": 3})  # no fault there
            self.assertEqual((code, got["mutated"]), (400, False), got)
            ops.LOCK.acquire()
            try:
                code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
            finally:
                ops.LOCK.release()
            self.assertEqual((code, got["mutated"]), (409, False), got)
            code, _ = srv.post("/barrier", {"hold": 60, "reason": "test"})
            self.assertEqual(code, 200)
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
            self.assertEqual((code, got["mutated"]), (409, False), got)
            code, got = srv.post("/nowhere", {})
            self.assertEqual((code, got["mutated"]), (404, False), got)
        self.assertEqual(mutations(self.d), [])

    def test_a_fault_already_on_the_target_is_refused_unchanged(self):
        with Server() as srv:
            self.assertEqual(srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})[0], 200)
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "kill", "seconds": 10})
        self.assertEqual((code, got["mutated"]), (400, False), got)

    def test_a_command_that_ran_and_exited_0_is_a_mutation(self):
        self.d.stuck.add(f"{P}-bookie-3")  # docker pause says yes, the container stays running
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
        self.assertEqual(code, 502, got)
        self.assertIs(got["mutated"], True)  # ops cannot tell a pause that did nothing from one that did
        self.assertIn("instance", got)

    def test_a_mutating_command_that_timed_out_is_unknown(self):
        def hang(args):
            if args[1] == "kill":
                raise subprocess.TimeoutExpired(args, 300)
        self.d.on_mutate = hang
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "kill", "seconds": 10})
        self.assertEqual(code, 502, got)
        self.assertIsNone(got["mutated"])  # it may have reached the daemon

    def test_a_mutating_command_that_never_started_changed_nothing(self):
        def absent(args):
            if args[1] == "kill":
                raise OSError("docker: not found")
        self.d.on_mutate = absent
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "kill", "seconds": 10})
        self.assertEqual(code, 502, got)
        self.assertIs(got["mutated"], False)  # the read-back revert found it running: nothing to undo
        self.assertEqual(ops.FAULTS, {})
        self.assertEqual(ops.HISTORY[-1]["ended"], "failed")

    def test_a_fault_left_listed_is_not_nothing(self):
        def absent(args):
            if args[1] == "run" and args[args.index("--entrypoint") + 1] == "tc":
                raise OSError("helper image missing")
        self.d.on_mutate = absent
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "delay", "delay_ms": 100,
                                            "seconds": 10})
        self.assertEqual(code, 502, got)
        self.assertIn(f"{P}-bookie-3", ops.FAULTS)  # the watchdog keeps retrying its revert
        self.assertIsNone(got["mutated"])

    def test_restore_all_says_per_fault_what_changed(self):
        ops.inject({"what": "bookie", "n": 3, "kind": "pause", "seconds": 10}, [])
        ops.inject({"what": "broker", "n": 1, "kind": "pause", "seconds": 10}, [])
        self.d.stuck.add(f"{P}-broker-1")  # its unpause says yes but it stays paused
        with Server() as srv:
            code, got = srv.post("/restore", {"all": True})
        self.assertEqual(code, 502, got)
        by = {r["label"]: r for r in got["results"]}
        self.assertEqual((by["bookie-3"]["ok"], by["bookie-3"]["restored"]), (True, True))
        self.assertEqual((by["broker-1"]["ok"], by["broker-1"]["mutated"]), (False, True))
        self.assertIs(got["mutated"], True)

    def test_read_only_commands(self):
        ro = [["docker", "inspect", "-f", ops.INSPECT_FMT, "x"], ["docker", "ps", "-a"], ["docker", "version"],
              ["docker", "image", "inspect", "x"], ["docker", "exec", "id", "ls", "/pulsar/lib"],
              [*ops.COMPOSE, "--profile", "spare", "config", "--format", "json"],
              helper_args("tc", "qdisc", "show", "dev", "eth0"), helper_args("iptables", "-S"),
              ["docker", "rm", "-f", f"{P}-ops-helper-abc"]]
        rw = [["docker", "stop", "-t", "10", "x"], ["docker", "kill", "x"], ["docker", "pause", "x"],
              ["docker", "unpause", "x"], ["docker", "start", "x"], [*ops.COMPOSE, "up", "-d", "broker"],
              helper_args("tc", "qdisc", "replace", "dev", "eth0", "root", "netem", "delay", "5ms"),
              helper_args("tc", "qdisc", "del", "dev", "eth0", "root"), helper_args("iptables-restore", "--noflush"),
              helper_args("sh", "-c", ops.REMOVE_CHAIN), helper_args("iptables", "-F"),
              ["docker", "rm", "-f", f"{P}-bookie-3"], ["docker", "network", "disconnect", "n", "x"], ["sh"]]
        for a in ro:
            self.assertFalse(ops.changes_containers(a), a)
        for a in rw:
            self.assertTrue(ops.changes_containers(a), a)


class RestoreByInstanceTest(Lab):
    """Finding 10 / C23: a cleanup names the instance it injected, so it never restores another."""

    def pause(self, what="bookie", n=3):
        return ops.inject({"what": what, "n": n, "kind": "pause", "seconds": 60}, [])["fault"]["instance"]

    def test_matching_instance_is_restored(self):
        inst = self.pause()
        with Server() as srv:
            code, got = srv.post("/restore", {"what": "bookie", "n": 3, "instance": inst})
        self.assertEqual(code, 200, got)
        self.assertEqual((got["restored"], got["instance"]), (True, inst))
        self.assertEqual(self.c("bookie-3")["state"], "running")

    def test_another_instance_on_the_label_is_refused_and_left(self):
        mine = self.pause()
        ops.restore({"what": "bookie", "n": 3}, [])
        ops.HISTORY.clear()  # the history no longer holds mine
        other = self.pause()
        before = len(mutations(self.d))
        with Server() as srv:
            code, got = srv.post("/restore", {"what": "bookie", "n": 3, "instance": mine})
        self.assertEqual(code, 409, got)
        self.assertEqual(got["error"], f"fault instance changed: expected {mine}, found {other}")
        self.assertIs(got["mutated"], False)
        self.assertEqual(ops.FAULTS[f"{P}-bookie-3"]["instance"], other)
        self.assertEqual(self.c("bookie-3")["state"], "paused")
        self.assertEqual(len(mutations(self.d)), before)

    def test_an_ended_instance_says_so_and_touches_nothing(self):
        mine = self.pause()
        ops.revert(f"{P}-bookie-3", "expired")  # the watchdog got there first
        with Server() as srv:
            code, got = srv.post("/restore", {"what": "bookie", "n": 3, "instance": mine})
            self.assertEqual(code, 200, got)
            self.assertEqual((got["restored"], got["ended_how"], got["active_instance"]), (False, "expired", None))
            other = self.pause()  # a new fault on the same target
            before = len(mutations(self.d))
            code, got = srv.post("/restore", {"what": "bookie", "n": 3, "instance": mine})
        self.assertEqual(code, 200, got)
        self.assertEqual((got["restored"], got["ended_how"], got["active_instance"]), (False, "expired", other))
        self.assertIn("not touched", got["message"])
        self.assertEqual(ops.FAULTS[f"{P}-bookie-3"]["instance"], other)
        self.assertEqual(len(mutations(self.d)), before)

    def test_unknown_instance_with_nothing_active_is_409(self):
        with Server() as srv:
            code, got = srv.post("/restore", {"what": "bookie", "n": 3, "instance": "abc:1"})
        self.assertEqual(code, 409, got)
        self.assertEqual(got["error"], "fault instance changed: expected abc:1, found none")
        self.assertIs(got["mutated"], False)

    def test_bad_instance_is_400(self):
        self.pause()
        with Server() as srv:
            for body in ({"what": "bookie", "n": 3, "instance": 7}, {"what": "bookie", "n": 3, "instance": ""},
                         {"what": "bookie", "n": 3, "instance": "a b"}, {"all": True, "instance": "abc:1"}):
                code, got = srv.post("/restore", body)
                self.assertEqual((code, got["mutated"]), (400, False), (body, got))
        self.assertEqual(self.c("bookie-3")["state"], "paused")

    def test_without_instance_restores_whatever_is_there_and_names_it(self):
        inst = self.pause()
        got = ops.restore({"what": "bookie", "n": 3}, [])
        self.assertEqual((got["restored"], got["instance"]), (True, inst))


class BodyDepthTest(Lab):
    """Finding 13: a deep body below MAX_BODY used to raise RecursionError while decoding."""

    def test_deep_bodies_are_400(self):
        with Server() as srv:
            for raw in (b"[" * 30000 + b"]" * 30000, b'{"a":' * 10000 + b"1" + b"}" * 10000,
                        b'{"what": "bookie", "x": ' + b"[" * 33 + b"]" * 33 + b"}"):
                self.assertLess(len(raw), ops.MAX_BODY)
                code, got = raw_post(srv, "/fault", raw)
                self.assertEqual(code, 400, got)
                self.assertIn("nested more than 32", got["error"])
                self.assertIs(got["mutated"], False)

    def test_brackets_in_strings_do_not_count(self):
        body = json.dumps({"what": "bookie", "n": 3, "kind": "pause", "seconds": 10, "reason": "[[[{{{" * 50 + '"\\'})
        self.assertEqual(ops.loads_strict(body, max_depth=2)["what"], "bookie")

    def test_the_decoder_never_raises_recursion_error(self):
        # deep enough to exhaust the decoder on Python 3.12 (ops' image: about 1000 levels) and
        # on 3.14 (its C stack guard), without max_depth
        n = 10 ** 6
        with self.assertRaises(ValueError) as e:
            ops.loads_strict("[" * n + "]" * n)
        self.assertIn("nested too deeply", str(e.exception))


class ReadDeadlineTest(Lab):
    """Finding 13: the request must arrive within an absolute deadline; a client that keeps
    sending a byte now and then can no longer hold a request thread open."""

    def setUp(self):
        super().setUp()
        self.saved_t = (ops.REQUEST_DEADLINE_S, ops.Handler.timeout)

    def tearDown(self):
        ops.REQUEST_DEADLINE_S, ops.Handler.timeout = self.saved_t
        super().tearDown()

    def talk(self, srv, chunks, pause):
        """Send chunks pause seconds apart; (reply bytes, seconds from connecting to the reply)."""
        s = socket.create_connection(srv.httpd.server_address[:2], timeout=10)
        t0 = time.monotonic()
        try:
            for c in chunks:
                try:
                    s.sendall(c)
                except OSError:
                    break
                SLEEP(pause)
            out = b""
            while True:
                try:
                    got = s.recv(65536)
                except OSError:
                    break
                if not got:
                    break
                out += got
            return out, time.monotonic() - t0
        finally:
            s.close()

    def test_a_dripped_body_is_cut_at_the_deadline(self):
        ops.REQUEST_DEADLINE_S, ops.Handler.timeout = 1.0, 5  # each byte comes well inside the idle limit
        head = b"POST /fault HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n"
        with Server() as srv:
            out, took = self.talk(srv, [head] + [b" "] * 30, 0.1)
        self.assertLess(took, 3.5)
        self.assertTrue(out.startswith(b"HTTP/1.0 408"), out[:80])
        got = json.loads(out.split(b"\r\n\r\n", 1)[1])
        self.assertIn("within 1.0 s", got["error"])
        self.assertIs(got["mutated"], False)

    def test_dripped_headers_are_cut_at_the_deadline(self):
        ops.REQUEST_DEADLINE_S, ops.Handler.timeout = 1.0, 5
        with Server() as srv:
            out, took = self.talk(srv, [b"POST /fault HTTP/1.1\r\n"] + [b"X-A: b\r\n"] * 30, 0.1)
        self.assertLess(took, 3.5)  # answered or closed, not held for the 3 s of headers
        self.assertFalse(out.startswith(b"HTTP/1.0 200"), out[:80])
        self.assertEqual(ops.FAULTS, {})

    def test_a_stalled_body_is_408_after_the_idle_limit(self):
        ops.REQUEST_DEADLINE_S, ops.Handler.timeout = 30, 0.5
        head = b"POST /fault HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{"
        with Server() as srv:
            out, took = self.talk(srv, [head], 0)
        self.assertLess(took, 3)
        self.assertTrue(out.startswith(b"HTTP/1.0 408"), out[:80])

    def test_a_short_body_is_400(self):
        with Server() as srv:
            s = socket.create_connection(srv.httpd.server_address[:2], timeout=10)
            s.sendall(b"POST /fault HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{}")
            s.shutdown(socket.SHUT_WR)
            out = b""
            while chunk := s.recv(65536):
                out += chunk
            s.close()
        self.assertTrue(out.startswith(b"HTTP/1.0 400"), out[:80])
        self.assertIn(b"ended after 2 of the 100 bytes", out)

    def test_the_deadline_does_not_bound_the_work(self):
        ops.REQUEST_DEADLINE_S = 0.3
        self.d.on_mutate = lambda args: SLEEP(0.8)  # the pause takes longer than the read deadline
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
        self.assertEqual(code, 200, got)
        self.assertEqual(self.c("bookie-3")["state"], "paused")

    def test_timers_end_with_their_requests(self):
        with Server() as srv:
            for _ in range(5):
                srv.post("/restore", {"what": "bookie", "n": 3})
        SLEEP(0.1)
        self.assertFalse([t for t in threading.enumerate() if isinstance(t, threading.Timer) and t.is_alive()])


if __name__ == "__main__":
    unittest.main()
