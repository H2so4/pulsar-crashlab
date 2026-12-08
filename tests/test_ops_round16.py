"""The ops helper, audit round 15, ops findings:

14. ops read only Content-Length and never refused Transfer-Encoding, so a chunked /reset body
   carrying options ops would refuse was read as no body at all, `{}`, and ran the default
   reset. Every ambiguous framing is now refused before dispatch, with the body unread and the
   connection closed: any Transfer-Encoding (an empty one included), more than one
   Content-Length (equal ones included), and a header line the stdlib could not parse
   (whitespace before the colon), after which it silently drops every later header.

C52 (crashlab status). A rounded distance is printed as a bound: the time left as "less than
   1 s left" or "at most N.N s left" (rounded up), the time overdue as "at least N.N s overdue"
   (rounded down), and ages ops or the lab already rounded as "about"."""

import os
import socket
import subprocess
import sys
import tempfile
import unittest

from tests import test_obs11
from tests.test_ops import Lab, Server, ops, wrapper_script
from tests.test_ops_round6 import mutations
from tests.test_ops_round15 import B3, Lab15

TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


def raw(srv, data: bytes) -> tuple[int, bytes, bytes]:
    """Send raw request bytes; (status, whole reply, what the server sent after its reply)."""
    s = socket.create_connection(srv.httpd.server_address[:2], timeout=10)
    try:
        s.sendall(data)
        got = b""
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            got += chunk
    finally:
        s.close()
    head, _, rest = got.partition(b"\r\n\r\n")
    return int(head.split()[1]), got, rest


class FramingTest(Lab):
    """The audit's fixture: a chunked /reset whose body asks for an option reset refuses."""

    CHUNK = b'{"bogus": 1}'
    CHUNKED = (b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Type: application/json\r\n"
               b"Transfer-Encoding: chunked\r\n\r\n" + b"%x\r\n" % len(CHUNK) + CHUNK + b"\r\n0\r\n\r\n")

    def setUp(self):
        super().setUp()
        self.calls = []
        self.saved = dict(ops.MUTATING)

        def reset(body, log):  # the mutation, mocked: records what it would have run with
            self.calls.append(body)
            return {"message": "reset (mocked)"}
        ops.MUTATING["/reset"] = reset

    def tearDown(self):
        ops.MUTATING.clear()
        ops.MUTATING.update(self.saved)
        super().tearDown()

    def refused(self, data: bytes) -> bytes:
        with Server() as srv:
            code, got, _ = raw(srv, data)
        self.assertEqual(code, 400, got)
        self.assertIn(b'"mutated": false', got)
        self.assertEqual(self.calls, [])  # nothing dispatched
        self.assertEqual(mutations(self.d), [])
        return got

    def test_audit_fixture_chunked_reset_is_refused_not_run_as_empty(self):
        got = self.refused(self.CHUNKED)
        self.assertIn(b"Transfer-Encoding", got)

    def test_empty_transfer_encoding_is_refused(self):
        self.refused(b"POST /reset HTTP/1.1\r\nHost: ops\r\nTransfer-Encoding:\r\nContent-Length: 2\r\n\r\n{}")

    def test_transfer_encoding_with_content_length_is_refused(self):
        self.refused(b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n"
                     b"2\r\n{}\r\n0\r\n\r\n")

    def test_two_content_lengths_are_refused_even_equal(self):
        for a, b in ((b"0", b"12"), (b"12", b"0"), (b"2", b"2")):
            got = self.refused(b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Length: " + a
                               + b"\r\nContent-Length: " + b + b"\r\n\r\n{}" + b" " * 10)
            self.assertIn(b"2 times", got)

    def test_unparsable_header_line_hiding_later_headers_is_refused(self):
        # the stdlib stops at "Transfer-Encoding : chunked" and drops it and every later header,
        # so the request looked like one with no body at all
        got = self.refused(b"POST /reset HTTP/1.1\r\nHost: ops\r\nTransfer-Encoding : chunked\r\n\r\n"
                           + b"%x\r\n" % len(self.CHUNK) + self.CHUNK + b"\r\n0\r\n\r\n")
        self.assertIn(b"could not be parsed", got)

    def test_bad_content_length_still_refused(self):
        for v in (b"-1", b"+2", b"2 2", b"0x2", b"9" * 13, str(ops.MAX_BODY + 1).encode()):
            self.refused(b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Length: " + v + b"\r\n\r\n{}")

    def test_barrier_and_ack_are_refused_before_dispatch_too(self):
        for path in (b"/barrier", b"/unresolved/ack", b"/fault", b"/op", b"/restore"):
            self.refused(self.CHUNKED.replace(b"/reset", path, 1))
        self.assertEqual(ops.HOLDS, {})  # no barrier taken

    def test_unknown_path_with_chunked_body_is_refused_and_the_body_never_read_as_a_request(self):
        smuggled = b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Length: 2\r\n\r\n{}"
        body = b"%x\r\n" % len(smuggled) + smuggled + b"\r\n0\r\n\r\n"
        with Server() as srv:
            code, got, rest = raw(srv, b"POST /nope HTTP/1.1\r\nHost: ops\r\nTransfer-Encoding: chunked\r\n\r\n" + body)
        self.assertEqual(code, 400, got)
        self.assertNotIn(b"HTTP/1.", rest)  # one reply only: the connection was closed after it
        self.assertEqual(self.calls, [])

    def test_unknown_path_closes_the_connection_with_its_body_unread(self):
        smuggled = b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Length: 2\r\n\r\n{}"
        with Server() as srv:
            code, got, rest = raw(srv, b"POST /nope HTTP/1.1\r\nHost: ops\r\nContent-Length: %d\r\n\r\n"
                                  % len(smuggled) + smuggled)
        self.assertEqual(code, 404, got)
        self.assertNotIn(b"HTTP/1.", rest)
        self.assertEqual(self.calls, [])

    def test_a_plain_content_length_body_still_dispatches(self):
        with Server() as srv:
            code, got, _ = raw(srv, b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Length: 12\r\n\r\n" + self.CHUNK)
        self.assertEqual(code, 200, got)
        self.assertEqual(self.calls, [{"bogus": 1}])

    def test_no_body_at_all_is_still_an_empty_object(self):
        with Server() as srv:
            code, got, _ = raw(srv, b"POST /reset HTTP/1.1\r\nHost: ops\r\n\r\n")
        self.assertEqual(code, 200, got)
        self.assertEqual(self.calls, [{}])

    def test_short_body_is_refused_and_closes(self):
        with Server() as srv:
            s = socket.create_connection(srv.httpd.server_address[:2], timeout=10)
            try:
                s.sendall(b"POST /reset HTTP/1.1\r\nHost: ops\r\nContent-Length: 12\r\n\r\n{}")
                s.shutdown(socket.SHUT_WR)
                got = b""
                while chunk := s.recv(65536):
                    got += chunk
            finally:
                s.close()
        self.assertIn(b" 400 ", got.split(b"\r\n", 1)[0])
        self.assertEqual(self.calls, [])


class CrashlabBoundsTest(Lab15):
    """C52: crashlab status prints every rounded distance as a bound. ops' monotonic clock is
    frozen while it answers, so each fixture's distance is exactly what ops lists."""

    def status(self, deadline_in: float | None = None):
        real, t0 = ops.mono, ops.mono()
        if deadline_in is not None:
            ops.FAULTS[B3]["deadline_m"] = t0 + deadline_in
        ops.mono = lambda: t0
        try:
            with Server() as srv:
                p = subprocess.Popen([sys.executable, "-I", "-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True,
                                     env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
                out, _ = p.communicate(wrapper_script(), timeout=30)
        finally:
            ops.mono = real
        return out

    def line(self, out: str) -> str:
        return out.split("bookie-3:", 1)[1].split("\n", 1)[0]

    def test_audit_fixture_0_1_s_left_reads_less_than_1_s(self):
        self.inject(kind="pause", seconds=30)
        out = self.status(0.1)  # was printed "0.1s left": exact-looking, and older by the time it is read
        self.assertIn("bookie-3: pause (active), less than 1 s left.", out)

    def test_more_than_a_second_left_is_an_upper_bound_rounded_up(self):
        self.inject(kind="pause", seconds=30)
        self.assertIn(", at most 5.3 s left.", self.line(self.status(5.25)))
        self.assertIn(", at most 5.0 s left.", self.line(self.status(5.0)))  # a whole tenth is not rounded up

    def test_overdue_is_a_lower_bound_rounded_down(self):
        self.inject(kind="pause", seconds=30)
        line = self.line(self.status(-4.96))  # ops' own overdue_s rounds this to 5.0
        self.assertIn(", at least 4.9 s overdue.", line)
        self.assertNotIn("5.0", line)

    def test_under_a_second_overdue_is_not_shown_as_0_0(self):
        self.inject(kind="pause", seconds=30)
        line = self.line(self.status(-0.02))
        self.assertIn("due (less than 1 s overdue when ops answered)", line)
        self.assertNotIn("0.0", line)

    def test_due_exactly_is_overdue_not_left(self):
        self.inject(kind="pause", seconds=30)
        self.assertIn("due (less than 1 s overdue", self.line(self.status(0.0)))

    def test_read_back_age_is_about_and_under_a_second_says_so(self):
        self.inject(kind="pause", seconds=30)
        out = self.status()  # the injection's own read-back, at the frozen instant
        self.assertIn("(read back less than 1 s before ops answered)", out)
        ops.FAULTS[B3]["checks"][-1]["at_m"] = ops.mono() - 4.2
        self.assertIn("(read back about 4.2 s before ops answered)", self.status())

    def test_invalid_read_back_age_is_not_known(self):
        script = wrapper_script()
        ns: dict = {}
        exec(script.split("\n\ndown, bad,", 1)[0], ns)  # the helpers only
        self.assertEqual(ns["time_left"](0.999), "less than 1 s left")
        self.assertEqual(ns["time_left"](1.01), "at most 1.1 s left")
        self.assertEqual(ns["time_overdue"](1.09), "at least 1.0 s overdue")
        self.assertFalse(ns["num"](float("nan")) or ns["num"](True) or ns["num"](float("inf")))


class VersionsAgeBoundsTest(unittest.TestCase):
    """C52 in crashlab versions: the lab's source age, rounded, read as about; under 1 s as less
    than 1 s; an invalid (negative) age as unknown, never as fresh."""

    serve, run_script = test_obs11.WrapperVersionsTest.serve, test_obs11.WrapperVersionsTest.run_script

    def age_line(self, age):
        url, _ = self.serve([(200, {"versions": test_obs11.V, "source": {"age": age, "stale": False, "generation": 1,
                                                               "err": None}})])
        _, out = self.run_script(url)
        return out.splitlines()[0]

    def test_under_a_second(self):
        self.assertIn("read less than 1 s before the lab answered", self.age_line(0.4))  # was "read 0s ago"

    def test_negative_age_is_unknown(self):
        self.assertIn("age unknown", self.age_line(-3))
