"""Round-16 merge seams: the frame passes its capture monotonic time to Runner.live (C53), and
compact run records keep the registration and span ages the lab publishes (C54)."""

import inspect
import unittest

from pulsarlab import runs


class Merge16Test(unittest.TestCase):
    def test_frame_view_passes_the_capture_mono_to_live(self):
        with open("pulsarlab/lab.py") as f:
            src = f.read()
        self.assertIn("self.runs.live(at_mono=mono)", src)
        self.assertIn("at_mono", inspect.signature(runs.Runner.live).parameters)

    def test_compact_reading_keeps_registration_ages(self):
        zk = {"up": True, "members": [], "regs_at": 99.0, "conns_from": 98.0, "conns_to": 99.0,
              "conns_started_age_s": 3.0, "conns_from_age_s": 2.5, "conns_to_age_s": None,
              "regs": {"broker-1": {"connected": True, "sid": "1", "conns_from": 98.0, "conns_to": 99.0,
                                    "connected_age_s": 1.5, "conns_from_age_s": 2.5, "conns_to_age_s": None}}}
        got = runs.compact({"t": 100.0, "zk": zk, "partitions": [], "clients": [], "bookies": {}}, "during")
        reg = got["zk"]["regs"]["broker-1"]
        self.assertEqual(reg["connected_age_s"], 1.5)
        self.assertIsNone(reg["conns_to_age_s"])
        self.assertEqual(got["zk"]["conns_started_age_s"], 3.0)
        self.assertIn("conns_to_age_s", got["zk"])


if __name__ == "__main__":
    unittest.main()
