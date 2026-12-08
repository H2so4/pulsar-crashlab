"""The event stream is gzip-compressed when the browser accepts it, and every message can be
decoded in full as soon as it is written (sync flush), so live updates are not held back."""

import io
import unittest
import zlib

from tests.test_convo import load_lab


class StreamGzipTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.L = load_lab()

    def test_accept_encoding(self):
        a = self.L.accepts_gzip
        for h in ("gzip, deflate, br", "br;q=1, gzip;q=0.5", "*", "GZIP"):
            self.assertTrue(a(h), h)
        for h in (None, "", "br", "identity", "gzip;q=0", "gzip;q=x", "*;q=1, gzip;q=0", "gzip;q=0, *"):
            self.assertFalse(a(h), h)

    def test_each_message_decodes_when_written(self):
        raw = io.BytesIO()
        out, d = self.L.StreamOut(raw, True), zlib.decompressobj(31)
        got, at = b"", 0
        for msg in (b"data: " + b'{"frames": [' + b'{"x": 1},' * 5000 + b"0]}\n\n", b"data: {}\n\n"):
            out.send(msg)
            chunk = raw.getvalue()[at:]
            at = len(raw.getvalue())
            got += d.decompress(chunk)
            self.assertTrue(got.endswith(msg))  # whole, without waiting for later output
        self.assertLess(at, len(got) / 10)

    def test_plain_when_not_accepted(self):
        raw = io.BytesIO()
        self.L.StreamOut(raw, False).send(b"data: {}\n\n")
        self.assertEqual(raw.getvalue(), b"data: {}\n\n")


if __name__ == "__main__":
    unittest.main()
