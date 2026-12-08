"""C56b parity: runs.window_completeness and the page's c56Window give the same state for any window
summary, not only the hand-written cases in tests/c55_cases.json. Windows are generated from a fixed
seed over every coverage field the rule reads, each absent, null, valid or invalid."""

import json
import random
import shutil
import unittest

from pulsarlab import runs
from tests.test_page import js

FIELDS = ("covered_s", "span_wall_s", "span_s", "counter_gap_s", "between_gap_s", "edge_gap_s", "unplaced",
          "clock_step_unattributed_s", "clock_step_intervals", "counter_gaps_n")
VALUES = (None, 0, 0, 0, 0.04, 0.05, 0.1, 0.12, 0.15, 0.2, 1, 1.5, 2, 81, 99.85, 99.9, 99.95, 100, 100.04,
          100.5, 1000, -0.1, -1, "bad", "", True, False, [], {})
N = 1500


def windows(seed=20261208):
    rnd = random.Random(seed)
    out = []
    for _ in range(N):
        w = {}
        for k in FIELDS:
            p = rnd.random()
            if p < 0.25:
                continue  # absent
            if p < 0.55 and k not in ("covered_s", "span_wall_s", "span_s"):
                w[k] = 0
            else:
                w[k] = rnd.choice(VALUES)
        # realistic complete shapes often enough to exercise the "complete" branch
        if rnd.random() < 0.2:
            span = rnd.choice((10, 30.2, 100))
            w.update(counter_gap_s=0, between_gap_s=0, edge_gap_s=0, span_wall_s=span, span_s=span,
                     covered_s=round(span - rnd.choice((0, 0, 0.1, 0.2)), 1))
        out.append(w)
    return out


@unittest.skipUnless(shutil.which("node"), "node not installed")
class C56ParityTest(unittest.TestCase):
    def test_runs_and_page_agree_on_generated_windows(self):
        ws = windows()
        page = js(f"return {json.dumps(ws)}.map(w => {{ try {{ return c56Window(w).state; }} catch (e) {{ return 'THREW ' + e.message; }} }});")
        bad = []
        for w, p in zip(ws, page):
            try:
                r = runs.window_completeness(w)["state"]
            except Exception as e:  # noqa: BLE001 - totality is part of the contract
                r = f"THREW {e!r}"
            if r != p:
                bad.append((w, r, p))
        states = {p for p in page}
        self.assertTrue({"complete", "holes", "unknown"} <= states, states)
        self.assertEqual(bad[:10], [], f"{len(bad)} of {len(ws)} windows disagree (window, runs, page)")


if __name__ == "__main__":
    unittest.main()
