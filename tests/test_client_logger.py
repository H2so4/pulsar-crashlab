"""The Pulsar client is always built with the library's own native logger, never a Python callback.

A Python `logger` makes the C++ library call back into Python from its native threads; replacing that
callback while other clients were logging crashed the lab with SIGSEGV during a workload change, even
when it was installed only once. The native FileLogger writes into a FIFO that ClientLogReader reads
into the event log; without the FIFO the ConsoleLogger writes to the container log.
"""
import logging
import os
import tempfile
import threading
import time
import unittest
from unittest import mock

from tests.test_convo import load_lab


class Collect(logging.Handler):
    def __init__(self):
        super().__init__()
        self.got, self.seen = [], threading.Event()

    def emit(self, record):
        self.got.append(record.getMessage())
        self.seen.set()


class NativeLoggerTest(unittest.TestCase):
    def setUp(self):
        self.L = load_lab()
        self.saved = self.L._client_log_path
        self.calls = []

        def build(url, **kw):
            self.calls.append(kw)
            return object()
        self.patch = mock.patch.object(self.L.pulsar, "Client", side_effect=build)
        self.patch.start()

    def tearDown(self):
        self.patch.stop()
        self.L._client_log_path = self.saved

    def test_every_client_gets_the_native_file_logger_when_the_fifo_is_read(self):
        self.L._client_log_path = "/run/lab/x.fifo"
        for _ in range(3):
            self.L.new_client("pulsar://x:6650", operation_timeout_seconds=10)
        self.assertEqual([kw["logger"] for kw in self.calls], [("FileLogger", "Info", "/run/lab/x.fifo")] * 3)
        self.assertTrue(all(kw["operation_timeout_seconds"] == 10 for kw in self.calls))

    def test_without_the_fifo_the_console_logger(self):
        self.L._client_log_path = None
        self.L.new_client("pulsar://x:6650")
        self.assertEqual(self.calls[0]["logger"], ("ConsoleLogger", "Info"))

    def test_no_python_logger_is_ever_passed(self):
        import inspect
        src = inspect.getsource(self.L)
        self.assertEqual(src.count("pulsar.Client("), 1)  # only inside new_client
        self.assertNotIn("logger=CLIENT_LOG", src)

    def test_native_lines_reach_the_handler_without_their_prefix(self):
        with tempfile.TemporaryDirectory() as d:
            h = Collect()
            path = self.L.ClientLogReader(os.path.join(d, "c.fifo"), h).start()
            with open(path, "w") as w:  # the library's open for writing does not wait
                w.write("2026-01-01 00:00:00.000 INFO  [140] ClientConnection:388 | [a -> b] Connected to broker\n")
                w.write("no separator here\n")
            deadline = time.monotonic() + 5
            while len(h.got) < 2 and time.monotonic() < deadline:
                h.seen.wait(0.1)
            self.assertEqual(h.got, ["[a -> b] Connected to broker", "no separator here"])

    def test_a_full_queue_drops_lines_and_never_blocks_the_writer(self):
        with tempfile.TemporaryDirectory() as d:
            block = threading.Event()

            class Stuck(logging.Handler):
                def emit(self, record):
                    block.wait()
            r = self.L.ClientLogReader(os.path.join(d, "c.fifo"), Stuck(), depth=2)
            path = r.start()
            t0 = time.monotonic()
            with open(path, "w") as w:
                for i in range(500):
                    w.write(f"line {i}\n")
                    w.flush()
            deadline = time.monotonic() + 5
            while r.dropped == 0 and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertGreater(r.dropped, 0)
            self.assertLess(time.monotonic() - t0, 5)
            block.set()

    def test_an_unmakeable_fifo_falls_back_and_says_so(self):
        with mock.patch.object(self.L, "CLIENT_LOG_FIFO", "/nonexistent-dir/c.fifo"):
            msg = self.L.start_client_log(mock.MagicMock())
        self.assertIsNone(self.L._client_log_path)
        self.assertIn("container log only", msg)


if __name__ == "__main__":
    unittest.main()
