"""The proxy experiment starts from either mode: it switches to the other one, and reports the
direct and proxy figures the right way round whichever it started in."""

import unittest

from pulsarlab import runs


def pub(p50, p99, kept=60):
    return {"publish_ms": {"p50": p50, "p99": p99, "kept": kept, "n": kept}}


class FakeMeasure:
    def __init__(self, t, base, during):
        self.t, self._s = t, {"baseline": base, "during": during}

    def summary(self, phase):
        return self._s[phase]


class ProxyEitherModeTest(unittest.TestCase):
    def test_choose_flips_the_mode(self):
        for cur, want in (("direct", "proxy"), ("proxy", "direct")):
            t, checks = runs.choose_proxy({"workload": {"mode": cur}}, {})
            self.assertEqual((t["mode"], t["from"], t["workload_before"]["mode"]), (want, cur, cur))
            self.assertTrue(all(c["ok"] for c in checks))

    def test_unknown_mode_is_refused(self):
        t, checks = runs.choose_proxy({"workload": {}}, {})
        self.assertIsNone(t)
        self.assertFalse(checks[0]["ok"])

    def test_judge_labels_by_starting_mode(self):
        for frm, base, during in (("direct", pub(5, 9), pub(7, 12)), ("proxy", pub(7, 12), pub(5, 9))):
            verdict, text, _ = runs.judge_proxy(FakeMeasure({"from": frm}, base, during))
            self.assertEqual(verdict, "measured")
            self.assertIn("p50 5 ms direct and 7 ms through the proxy", text)


if __name__ == "__main__":
    unittest.main()
