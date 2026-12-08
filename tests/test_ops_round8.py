"""The ops helper, audit round 7 finding 12: the read deadline used to close the socket's read
side, which the HTTP parser took for the end of the headers or body, so an incomplete request
could be dispatched (a GET /healthz without its blank line was answered 200). The reader now
raises on expiry: a request still incomplete at the deadline is answered 408 and is never
dispatched, whether the headers or the body were still arriving."""

import json
import os
import socket
import tempfile
import time
import unittest

from tests.test_ops import Lab, Server, ops

TMP = tempfile.TemporaryDirectory()
SLEEP = time.sleep  # Lab replaces time.sleep with a no-op (ops' own waits); the client must really wait


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


PAUSE = json.dumps({"what": "bookie", "n": 3, "kind": "pause", "seconds": 10}).encode()


class DeadlineRejectsBeforeDispatchTest(Lab):
    def setUp(self):
        super().setUp()
        self.saved = (ops.REQUEST_DEADLINE_S, ops.Handler.timeout, ops.Handler.do_GET, ops.Handler.do_POST)
        self.dispatched = []
        get, post = ops.Handler.do_GET, ops.Handler.do_POST

        def do_get(h):
            self.dispatched.append(("GET", h.path))
            return get(h)

        def do_post(h):
            self.dispatched.append(("POST", h.path))
            return post(h)

        ops.Handler.do_GET, ops.Handler.do_POST = do_get, do_post
        ops.REQUEST_DEADLINE_S, ops.Handler.timeout = 0.5, 5  # the idle limit never decides here

    def tearDown(self):
        ops.REQUEST_DEADLINE_S, ops.Handler.timeout, ops.Handler.do_GET, ops.Handler.do_POST = self.saved
        super().tearDown()

    def talk(self, srv, parts):
        """Send each (bytes, seconds to wait after) in turn, then read the reply to its end;
        (reply bytes, seconds from connecting to the end of the reply)."""
        s = socket.create_connection(srv.httpd.server_address[:2], timeout=10)
        t0 = time.monotonic()
        try:
            for data, wait in parts:
                try:
                    s.sendall(data)
                except OSError:
                    break
                SLEEP(wait)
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

    def reply(self, out: bytes) -> dict:
        self.assertTrue(out.startswith(b"HTTP/1.0 408"), out[:80])
        got = json.loads(out.split(b"\r\n\r\n", 1)[1])
        self.assertIn("within 0.5 s", got["error"])
        self.assertIs(got["mutated"], False)
        return got

    def test_the_audits_get_without_its_blank_line_is_408_not_200(self):
        with Server() as srv:
            out, took = self.talk(srv, [(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n", 0)])
        self.assertLess(took, 3)
        self.reply(out)
        self.assertEqual(self.dispatched, [])

    def test_an_unfinished_request_line_is_408(self):
        with Server() as srv:
            out, _ = self.talk(srv, [(b"GET /healthz HTT", 0)])
        self.reply(out)
        self.assertEqual(self.dispatched, [])

    def test_headers_that_complete_after_the_deadline_are_not_dispatched(self):
        with Server() as srv:
            out, _ = self.talk(srv, [(b"GET /faults HTTP/1.1\r\nHost: localhost\r\n", 0.9), (b"\r\n", 0)])
        self.reply(out)
        self.assertEqual(self.dispatched, [])

    def test_a_valid_body_that_completes_after_the_deadline_is_408_and_changes_nothing(self):
        head = b"POST /fault HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % len(PAUSE)
        with Server() as srv:
            out, _ = self.talk(srv, [(head + PAUSE[:10], 0.9), (PAUSE[10:], 0)])
        self.reply(out)
        self.assertEqual(ops.FAULTS, {})
        self.assertNotEqual(self.c("bookie-3")["state"], "paused")

    def test_a_valid_body_sent_whole_after_the_deadline_is_408(self):
        head = b"POST /fault HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % len(PAUSE)
        with Server() as srv:
            out, _ = self.talk(srv, [(head, 0.9), (PAUSE, 0)])
        self.reply(out)
        self.assertEqual(ops.FAULTS, {})

    def test_requests_in_time_are_still_served(self):
        with Server() as srv:
            out, _ = self.talk(srv, [(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n", 0)])
            self.assertTrue(out.startswith(b"HTTP/1.0 200"), out[:80])
            head = b"POST /fault HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % len(PAUSE)
            out, _ = self.talk(srv, [(head, 0.1), (PAUSE, 0)])
        self.assertTrue(out.startswith(b"HTTP/1.0 200"), out[:200])
        self.assertEqual(self.c("bookie-3")["state"], "paused")

    def test_the_reply_is_not_bound_by_the_read_deadline(self):
        ops.REQUEST_DEADLINE_S = 0.3
        self.d.on_mutate = lambda args: SLEEP(0.8)
        with Server() as srv:
            out, _ = self.talk(srv, [(b"POST /fault HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % len(PAUSE)
                                      + PAUSE, 0)])
        self.assertTrue(out.startswith(b"HTTP/1.0 200"), out[:200])


class ReaderTest(unittest.TestCase):
    """The reader raises on expiry instead of ending the stream."""

    def test_raises_once_the_deadline_has_passed_even_with_bytes_waiting(self):
        a, b = socket.socketpair()
        try:
            r = ops.DeadlineReader(a, 5)
            r.arm(0.05)
            SLEEP(0.1)
            b.sendall(b"late")
            with self.assertRaises(ops.RequestTimeout):
                r.readinto(bytearray(10))
            r.disarm()
            buf = bytearray(10)
            self.assertEqual(r.readinto(buf), 4)
        finally:
            a.close()
            b.close()

    def test_a_wait_past_the_deadline_raises_rather_than_returning_eof(self):
        a, b = socket.socketpair()
        try:
            r = ops.DeadlineReader(a, 5)
            r.arm(0.1)
            t0 = time.monotonic()
            with self.assertRaises(ops.RequestTimeout) as e:
                r.readinto(bytearray(10))
            self.assertLess(time.monotonic() - t0, 1)
            self.assertIn("within 0.1 s", str(e.exception))
        finally:
            a.close()
            b.close()

    def test_the_idle_limit_raises_too(self):
        a, b = socket.socketpair()
        try:
            r = ops.DeadlineReader(a, 0.1)
            r.arm(30)
            with self.assertRaises(ops.RequestTimeout) as e:
                r.readinto(bytearray(10))
            self.assertIn("for 0.1 s", str(e.exception))
        finally:
            a.close()
            b.close()


if __name__ == "__main__":
    unittest.main()
