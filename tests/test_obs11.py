"""Round 11, obs side (audit round 10): unreadable deliveries never establish loss (#1, contract
C37 producer: the reconciliation's identity_complete, the lost/unresolved record choice), and the
wrapper's versions read takes the versions and their own provenance from one generation (#8)."""

import http.server
import json
import os
import pathlib
import subprocess
import threading
import time
import unittest
from unittest import mock

from pulsarlab.convo import Ledger
from tests import test_convo, test_obs4
from tests.test_convo import part

# ---- #1 / C37: identity completeness for loss --------------------------------------------------


def acked_then_unreadable():
    """The audit's reproduction: c#1 attempted and acknowledged, then a delivery whose payload
    could not be read (it may have been c#1)."""
    led = Ledger("e1")
    led.acked("c", led.attempt("c"))
    led.unchecked()
    return led


class IdentityCompleteTest(unittest.TestCase):
    def test_an_unreadable_delivery_never_makes_a_loss_finding(self):  # the audit's reproduction
        rep = acked_then_unreadable().reconcile(True)
        kinds = [f["kind"] for f in rep["findings"]]
        self.assertNotIn("loss", kinds)
        missing = next(f for f in rep["findings"] if f["kind"] == "missing")
        self.assertEqual(missing["text"], "1 acked messages were not observed delivered; 1 deliveries could not "
                                          "be identified, so they may be any of these")
        self.assertNotIn("never delivered", json.dumps(rep))
        self.assertEqual(missing["examples"], ["c#1"])
        self.assertIs(rep["drained"], True)  # the transport drain finished: unchanged meaning
        self.assertIs(rep["identity_complete"], False)
        self.assertIs(rep["totals"]["identity_complete"], False)
        self.assertEqual(rep["verdict"], "inconclusive")
        self.assertIn("unreadable payload", rep["why_not"])
        # "every received message was processed" is not established with an unidentified delivery
        self.assertIsNone(rep["processing"]["complete"])

    def test_window_carries_identity_completeness(self):
        rep = acked_then_unreadable().reconcile(True, since={"epoch": None, "next": {}, "n": {}}, keep=5)
        self.assertIs(rep["window"]["identity_complete"], False)
        self.assertEqual(rep["window"]["keys"]["not_received"], ["c#1"])

    def test_not_drained_says_not_received_yet_and_why(self):
        rep = acked_then_unreadable().reconcile(False)
        missing = next(f for f in rep["findings"] if f["kind"] == "missing")
        self.assertTrue(missing["text"].startswith("1 acked messages not received yet; 1 deliveries could not"))

    def test_every_delivery_identified_still_establishes_loss(self):
        led = Ledger("e1")
        led.acked("c", led.attempt("c"))
        led.received("e0", "c", 1)  # foreign: identified as an earlier epoch's, never counts against
        rep = led.reconcile(True)
        self.assertIs(rep["identity_complete"], True)
        self.assertIs(rep["totals"]["identity_complete"], True)
        self.assertEqual(rep["findings"][0]["kind"], "loss")
        self.assertEqual(rep["findings"][0]["text"], "1 acked messages were never delivered")
        self.assertEqual(rep["verdict"], "violated")
        self.assertIs(rep["processing"]["complete"], True)

    def test_identified_unprocessed_stays_false(self):
        led = Ledger("e1")
        led.acked("c", led.attempt("c"))
        led.received("e1", "c", 1)
        led.unchecked()
        rep = led.reconcile(True)
        self.assertIs(rep["processing"]["complete"], False)
        self.assertEqual(rep["processing"]["unprocessed"], 1)

    def test_loss_established_reads_all_three(self):
        from tests.test_convo import load_lab
        f = load_lab().loss_established
        ok = {"drained": True, "coverage": {"complete": True}, "identity_complete": True}
        self.assertTrue(f(ok))
        for k, bad in (("drained", False), ("coverage", {"complete": False}), ("identity_complete", False),
                       ("identity_complete", None), ("coverage", None)):
            self.assertFalse(f({**ok, k: bad}), k)
        self.assertFalse(f({"drained": True, "coverage": {"complete": True}}))  # absent: not established


_L = test_convo.LabTest


@unittest.skipIf(test_convo.sys.modules.get("pulsar") not in (None, test_convo.FAKE), "a real pulsar client is loaded")
class DrainRecordsTest(unittest.TestCase):
    """lab.py's lost/unresolved record choice follows the reconciliation's C37 completeness, not
    the drain's own reason. Uses test_convo.LabTest's lab, stand-ins and publisher (not its tests)."""
    setUp, tearDown, publish = _L.setUp, _L.tearDown, _L.publish
    acked_not_received, consumer = _L.acked_not_received, _L.consumer

    def drained_with(self, unreadable: bool):
        self.acked_not_received()
        self.consumer()
        if unreadable:
            self.lab.ledger.unchecked()
        self.publish([part(0), part(1)])
        r = self.lab.drain_and_reconcile()
        self.assertIs(r["drained"], True)
        rec = self.lab.records.query(key="conv-000001#1")["records"]
        self.assertEqual(len(rec), 1)
        return r, rec[0]

    def test_unreadable_delivery_records_unresolved_with_the_reason(self):  # the audit's lab.py:1128
        r, rec = self.drained_with(unreadable=True)
        self.assertNotIn("loss", [f["kind"] for f in r["findings"]])
        self.assertIs(r["identity_complete"], False)
        self.assertNotIn("lost", [k for k, v in rec["flags"].items() if v])
        self.assertTrue(rec["flags"].get("unresolved"))
        self.assertIn("unreadable payload", json.dumps(rec))

    def test_identified_drain_records_lost(self):
        r, rec = self.drained_with(unreadable=False)
        self.assertEqual(r["findings"][0]["kind"], "loss")
        self.assertTrue(rec["flags"].get("lost"))
        self.assertFalse(rec["flags"].get("unresolved"))


del _L  # not collected as a test class here


# ---- #8: the versions read and its provenance from one generation -------------------------------


class VersionsSnapshotTest(test_obs4.LabCase):
    def test_versions_and_source_come_from_one_generation(self):
        src = self.lab.sources["versions"]
        g1 = src.publish({"brokers": {"b1": {"pulsar": "4.0.1"}}, "docker": {"secret": 1}}, ok=True)
        got = self.lab.versions_snapshot()
        self.assertEqual(got["versions"], {"brokers": {"b1": {"pulsar": "4.0.1"}}})  # no docker identities
        self.assertEqual(got["source"]["generation"], g1.n)
        self.assertEqual(got["source"]["read_at"], g1.read_at)
        g2 = src.publish({"brokers": {"b1": {"pulsar": "4.0.2"}}}, ok=False, err="boom")
        got = self.lab.versions_snapshot()
        self.assertEqual((got["versions"]["brokers"]["b1"]["pulsar"], got["source"]["generation"],
                          got["source"]["err"]), ("4.0.2", g2.n, "boom"))

    def test_never_read(self):
        got = self.lab.versions_snapshot()
        self.assertIsNone(got["versions"])
        self.assertIsNone(got["source"]["age"])
        self.assertIs(got["source"]["stale"], True)

    def test_the_route_serves_it(self):
        self.lab.sources["versions"].publish({"proxy": {}}, ok=True)
        h = mock.Mock(path="/api/versions")
        with mock.patch.object(self.mod, "LAB", self.lab):
            self.mod.Handler.do_GET(h)
        code, body = h._json.call_args.args
        self.assertEqual(code, 200)
        self.assertEqual(body["versions"], {"proxy": {}})
        self.assertIn("generation", body["source"])


def versions_script() -> str:
    """The python the crashlab wrapper runs inside the lab container for `versions`."""
    text = (pathlib.Path(__file__).parent.parent / "crashlab").read_text()
    body = text.split('exec -T lab python - "${1:-0}" <<\'EOF\'\n', 1)[1]
    return body.split("\nEOF\n", 1)[0]


V = {"brokers": {"broker-1": {"pulsar": "4.0.1"}}, "zookeeper": {"zk-1": {"version": "3.9"}},
     "proxy": {"pulsar": "4.0.1"}, "client": {"pulsar-client": "3.5", "python": "3.12"}, "containers": []}


class WrapperVersionsTest(unittest.TestCase):
    def serve(self, replies):
        paths = []

        class H(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                paths.append(self.path)
                code, body = replies[min(len(paths), len(replies)) - 1]
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *a):
                pass
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return f"http://127.0.0.1:{srv.server_address[1]}", paths

    def run_script(self, url, wait="0"):
        p = subprocess.run(["python3", "-I", "-", wait], input=versions_script(), capture_output=True, text=True,
                           timeout=30, env={"CRASHLAB_LAB_URL": url, "PATH": os.environ["PATH"]})
        return p.returncode, p.stdout + p.stderr

    def test_one_request_dates_the_versions_by_their_own_generation(self):  # the audit's #8
        url, paths = self.serve([(200, {"versions": V, "source": {"age": 4.2, "stale": False, "generation": 7,
                                                                   "err": None}})])
        code, out = self.run_script(url)
        self.assertEqual(code, 0, out)
        self.assertEqual(paths, ["/api/versions"])  # one read: never /api/state then /healthz
        self.assertIn("as the lab last read them: read about 4.2 s before the lab answered (generation 7)", out)  # C52: was "read 4s ago"
        self.assertIn("broker-1: 4.0.1", out)

    def test_stale_and_error_are_shown(self):
        url, _ = self.serve([(200, {"versions": V, "source": {"age": 99, "stale": True, "generation": 3,
                                                               "err": "timed out"}})])
        _, out = self.run_script(url)
        self.assertIn("read about 99.0 s before the lab answered (STALE) (generation 3); last error: timed out", out)

    def test_a_failed_read_is_reported_not_dated(self):
        url, _ = self.serve([(500, {"error": "x"})])
        _, out = self.run_script(url)
        self.assertIn("unknown: the versions read failed:", out)
        self.assertNotIn("as the lab last read them", out)

    def test_a_reply_without_its_provenance_is_a_failure(self):
        url, _ = self.serve([(200, {"versions": V})])
        _, out = self.run_script(url)
        self.assertIn("unknown: the versions read failed: the lab's versions reply has no versions and source", out)
        self.assertNotIn("broker-1", out)

    def test_never_read_names_the_sources_error(self):
        url, _ = self.serve([(200, {"versions": None, "source": {"age": None, "stale": True, "generation": 0,
                                                                  "err": "ops unreachable"}})])
        _, out = self.run_script(url)
        self.assertIn("not read yet (the lab reads them every 10 s); last error: ops unreachable", out)

    def test_a_later_failure_does_not_keep_an_earlier_reading(self):
        url, paths = self.serve([(200, {"versions": None, "source": {"age": None, "stale": True, "generation": 0,
                                                                      "err": None}}),
                                 (500, {"error": "x"})])
        start = time.time()
        _, out = self.run_script(url, wait="4")
        self.assertGreaterEqual(len(paths), 2)
        self.assertLess(time.time() - start, 25)
        self.assertIn("unknown: the versions read failed", out)


if __name__ == "__main__":
    unittest.main()
