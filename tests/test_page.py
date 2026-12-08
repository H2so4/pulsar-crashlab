"""The page's honesty rules under node: its pure helpers (the PURE block of lab.html), and the whole
script, renderers and stream handling included, in a small DOM (tests/dom_shim.js, tests/run_page.js)
fed stale, failed and missing readings (tests/page_fixture.py).

    python -m unittest tests.test_page -v
"""

import copy
import json
import shutil
import subprocess
import unittest
from pathlib import Path

from tests.page_fixture import INC, feed, message, page, seq_of, with_frame

LAB_HTML = Path(__file__).resolve().parent.parent / "pulsarlab" / "static" / "lab.html"
# C56: the C44 hole fields of a window that establish it complete (each present, valid and 0)
C44_ZERO = {"counter_gap_s": 0, "between_gap_s": 0, "edge_gap_s": 0}
# C56b: a window whose coverage is checked as well (covered_s against its wall extent): without these, completeness is
# not known (round 18)
C56_FULL = dict(C44_ZERO, span_wall_s=100.0, covered_s=100.0)


def pure_block() -> str:
    html = LAB_HTML.read_text()
    return html[html.index("// PURE-BEGIN"):html.index("// PURE-END")]


def js(expr: str):
    """Evaluate a JS expression with the page's pure helpers in scope; returns its JSON value."""
    script = pure_block() + f"\nprocess.stdout.write(JSON.stringify((() => {{ {expr} }})()));"
    out = subprocess.run(["node", "-"], input=script, capture_output=True, text=True, timeout=30)
    if out.returncode:
        raise AssertionError(out.stderr[-800:])
    return json.loads(out.stdout)


@unittest.skipUnless(shutil.which("node"), "node not installed")
class StreamFreshnessTest(unittest.TestCase):
    """Finding 11: a re-sent frame must not keep the page live, and ages run on locally."""

    def test_repeated_frame_is_not_live(self):
        # transport open, messages arriving, but no newer frame for 10 s
        st = js("return streamStatus({transport: 'open', advancedAt: 1000}, 11000, 3000);")
        self.assertFalse(st["live"])
        self.assertEqual(st["quiet"], 10)
        txt = js("return streamText(streamStatus({transport: 'open', advancedAt: 1000}, 11000, 3000));")
        self.assertIn("no new data for 10s", txt)
        self.assertIn("stream connected", txt)

    def test_never_advanced_is_not_live(self):
        self.assertFalse(js("return streamStatus({transport: 'open', advancedAt: null}, 5000, 3000).live;"))

    def test_source_ages_from_the_frame(self):
        src = js("return agedSource({age: 0.3, stale: false, stale_after: 3, err: ''}, 100, 110);")
        self.assertAlmostEqual(src["age"], 10.3)
        self.assertTrue(src["stale"])

    def test_present_is_anchored_to_the_frame_time(self):
        self.assertEqual(js("return presentT(500, 1000, 4000);"), 503)

    def test_never_read_source_stays_unknown(self):
        src = js("return agedSource({age: null, stale: true, stale_after: 3}, 100, 110);")
        self.assertIsNone(src["age"])
        self.assertTrue(src["stale"])


@unittest.skipUnless(shutil.which("node"), "node not installed")
class SessionTest(unittest.TestCase):
    """Finding 12: a passed expiry time is not an observed session expiry."""

    def test_passed_expiry_is_not_expired(self):
        st = js("return sessionState({expire: 100, connected: false}, 95, '', 130);")
        self.assertEqual(st["left"], 0)
        self.assertIn("recorded expiry time passed", st["text"])
        self.assertIn("removal not observed", st["text"])
        self.assertNotIn("session expired", st["text"])

    def test_absence_needs_a_read(self):
        self.assertIn("absent at the last good read", js("return sessionState(null, 120, '', 130).text;"))
        self.assertIn("unknown", js("return sessionState(null, null, '', 130).text;"))

    def test_read_failure_is_said(self):
        self.assertIn("latest read failed: timeout", js("return sessionState({expire: 200, connected: false}, 120, 'timeout', 130).text;"))

    def test_unknown_connection_is_not_disconnected(self):
        self.assertIn("connection unknown", js("return sessionState({expire: 200, connected: null}, 120, '', 130).text;"))


@unittest.skipUnless(shutil.which("node"), "node not installed")
class OwnershipTextTest(unittest.TestCase):
    """Finding 13: silent ownership is a last observation, not an exclusive lock; conflicts show."""

    def test_silent(self):
        t = js("return stateText({n: 2, state: 'silent', owner: 'broker-2'});")
        self.assertIn("last observed owner broker-2", t)
        self.assertIn("unreadable", t)
        self.assertNotIn("nobody else", t)
        self.assertIn("unreadable", js("return bundleText({state: 'silent', owner: 'broker-2'});"))

    def test_conflict_and_unknown_states(self):
        self.assertIn("broker-1, broker-2", js("return stateText({n: 0, state: 'conflict', holders: ['broker-1', 'broker-2']});"))
        self.assertIn("not known to this page", js("return stateText({n: 0, state: 'weird'});"))
        self.assertIn("lock not read", js("return stateText({n: 0, state: 'owned', owner: 'broker-1', lock_known: false}, 100);"))

    def test_unlocked_is_a_dated_disagreement_not_serving(self):
        """Audit-2 #6: two dated readings that disagree; serving and exclusivity are not measured."""
        t = js("return stateText({n: 1, state: 'unlocked', claimed_by: 'broker-1', lock_owner: 'broker-2', lock_known: true, "
               "claim_read_at: 98, lock_read_at: 93}, 100);")
        self.assertIn("the two readings disagree", t)
        self.assertIn("broker-1 listed the bundle among its own (its claim, read 2.0s ago)", t)
        self.assertIn("ZooKeeper's dump, read 7.0s ago, lists the lock under broker-2's session", t)
        self.assertIn("not measured", t)
        self.assertNotIn("serving without", t)
        b = js("return bundleText({state: 'unlocked', claimed_by: 'broker-1', lock_owner: null, lock_listed: false, lock_known: true, lock_read_at: 99}, 100);")
        self.assertIn("lists no lock for it", b)
        self.assertIn("claim, read at a time not reported", b)
        self.assertIn("How far apart the two reads were is not reported", b)
        # the lab's own fields: lock_listed with no broker registration, the id, and the gap between the reads
        g = js("return stateText({n: 2, state: 'unlocked', claimed_by: 'broker-1', lock_owner: null, lock_owner_id: null, lock_listed: true, "
               "lock_known: true, claim_read_at: 98, lock_read_at: 96, claim_lock_gap_s: 2.0}, 100);")
        self.assertIn("held by a session with no broker registration listed", g)
        self.assertIn("The claim was read 2.0s after the dump", g)
        i = js("return lockText({lock_known: true, lock_owner: '192.0.2.7:8080', lock_owner_id: '192.0.2.7:8080', lock_listed: true, lock_read_at: 99}, 100);")
        self.assertIn("under 192.0.2.7:8080's session", i)
        self.assertIn("not read", js("return lockText({lock_known: null, lock_owner: null, lock_listed: null}, 100);"))
        self.assertIn("the clocks disagree", js("return lockText({lock_known: true, lock_owner: 'broker-2', lock_read_at: 105}, 100);"))


# C26: the rest of the ownership evidence a sample or trace carries (lock and bundle mapping), current
OWN_EV = "lock_known: true, lock_at: 99, lock_err: null, bundle: 'b', bundle_read_at: 99, bundle_err: null"


@unittest.skipUnless(shutil.which("node"), "node not installed")
class RecordedRouteTest(unittest.TestCase):
    """Finding 24: a sampled message is drawn through the owner recorded with it."""

    def test_recorded_owner(self):
        r = js("return recordedOwner({owner: 'broker-1', owner_state: 'owned', owner_read_at: 99, t_ack: 100, " + OWN_EV + "}, 4);")
        self.assertEqual((r["owner"], r["known"]), ("broker-1", True))
        self.assertIn("read 1.0s before the receipt", r["when"])

    def test_recorded_owner_needs_a_current_reading(self):
        """Audit-2 #9: an owner from an expired, undated or failed observation is not a known route."""
        for s in ("{owner: 'broker-1', owner_state: 'owned', t_ack: 100}",
                  "{owner: 'broker-1', owner_state: 'owned', owner_read_at: 80, t_ack: 100}",
                  "{owner: 'broker-1', owner_state: 'owned', owner_read_at: 99, owner_error: 'timeout', t_ack: 100}"):
            r = js(f"return recordedOwner({s}, 4);")
            self.assertFalse(r["known"], s)
            self.assertIsNone(r["owner"], s)
        self.assertIn("timeout", js("return recordedOwner({owner: 'broker-1', owner_state: 'owned', owner_read_at: 99, owner_error: 'timeout', t_ack: 100}, 4).why;"))
        self.assertIn("older than 6s", js("return recordedOwner({owner: 'broker-1', owner_state: 'owned', owner_read_at: 80, t_ack: 100}, 4).why;"))

    def test_unknown_routing_is_marked(self):
        for s in ("{owner: 'broker-1', owner_state: 'silent'}", "{owner: null, owner_state: 'unknown'}", "{}",
                  "{owner_state: 'conflict', holders: ['broker-1', 'broker-2']}"):
            r = js(f"return recordedOwner({s});")
            self.assertFalse(r["known"], s)
            self.assertIsNone(r["owner"], s)
            self.assertTrue(r["why"], s)


OK_TRACE = ("{id: 'a', producer: 'producer-1', key: 'conv-000001', t_send: 100, t_ack: 100.006, result: 'Ok', "
            "partition: 3, ledger: 13, entry: 7, owner: 'broker-1', owner_state: 'owned', owner_read_at: 99.5, bundle: '0x0_0x1', "
            "bundle_read_at: 99.5, bundle_err: null, lock_known: true, lock_at: 99.4, lock_err: null, "
            "ensemble: ['bookie-1', 'bookie-2', 'bookie-3'], consumer: 'consumer-1', t_recv: 100.008, t_cack: 100.009, "
            "ack_ms: 6, recv_ms: 8, cack_ms: 9}")


@unittest.skipUnless(shutil.which("node"), "node not installed")
class TraceTest(unittest.TestCase):
    """Findings 25-28: measured timestamps only; no invented causality; failures are failures."""

    def text(self, tr):
        return " ".join(s["text"] for s in js(f"return traceView({tr}, 200).steps;"))

    def test_no_unmeasured_narration(self):
        t = self.text(OK_TRACE)
        for claim in ("ack quorum", "free permit", "write completion", "in the range", "waited", "The bookies confirmed"):
            self.assertNotIn(claim, t)
        steps = js(f"return traceView({OK_TRACE}, 200).steps;")
        self.assertEqual([s["ms"] for s in steps if s["ms"] is not None], [0, 6, 8, 9])

    def test_configuration_not_recorded(self):
        t = self.text(OK_TRACE)
        self.assertIn("Configuration at trace time not recorded", t)
        self.assertIn("subscription type at trace time not recorded", t)

    def test_recorded_configuration_is_used(self):
        tr = OK_TRACE[:-1] + ", mode: 'proxy', sub_type: 'Key_Shared'}"
        t = self.text(tr)
        self.assertIn("<b>proxy</b>", t)
        self.assertIn("subscription Key_Shared, recorded with the trace", t)

    def test_failed_send_narrates_no_storage(self):
        tr = "{id: 'b', producer: 'producer-1', key: 'k', t_send: 100, t_ack: 100.5, result: 'Timeout', partition: null, ledger: null, entry: null}"
        v = js(f"return traceView({tr}, 200);")
        self.assertEqual(v["state"], "send failed")
        self.assertFalse(v["replay"])
        t = " ".join(s["text"] for s in v["steps"])
        self.assertIn("Send failed", t)
        self.assertNotIn("ensemble", t)
        self.assertNotIn("Receipt", t)

    def test_no_receipt_is_unknown_not_in_flight(self):
        v = js("return traceView({id: 'c', producer: 'p', key: 'k', t_send: 100}, 200);")
        self.assertEqual(v["state"], "no receipt: outcome unknown")

    def test_replay_timing_is_proportional_to_measurements(self):
        tl = js(f"return traceTimeline({OK_TRACE});")
        self.assertAlmostEqual(tl["ack"], 6, places=3)
        self.assertAlmostEqual(tl["recv"], 8, places=3)
        self.assertAlmostEqual(tl["end"], 9, places=3)
        self.assertAlmostEqual(tl["k"] * tl["end"], 9000, places=0)  # one factor for every leg

    def test_placement_is_not_write_proof(self):
        self.assertIn("not recorded", js("return placementTxt(['b1', 'b2', 'b3'], null, {E: 3, Qw: 2});"))
        self.assertIn("write set is unknown", js("return placementTxt(['b1', 'b2', 'b3'], null, null);"))
        self.assertIn("written to (write set) b1, b3", js("return placementTxt(['b1', 'b2', 'b3'], ['b1', 'b3'], {E: 3, Qw: 2});"))
        self.assertIn("whole ensemble", js("return placementTxt(['b1', 'b2'], null, {E: 2, Qw: 2});"))
        self.assertIn("not observed", js("return placementTxt(['b1', 'b2'], null, {E: 2, Qw: 2});"))
        self.assertIn("ensemble unknown: md 500", js("return placementTxt(null, null, null, 'md 500');"))


@unittest.skipUnless(shutil.which("node"), "node not installed")
class TopologyTest(unittest.TestCase):
    """Finding 30: members and proxies are what was observed, not a fixed list."""

    def test_zk_members_from_readings(self):
        c = "{internals: {zk_members: [{name: 'zk1'}, {name: 'zk2'}]}, zk: {members: [{name: 'zk2'}]}}"
        self.assertEqual(js(f"return zkLabels({c}, ['zk5', 'broker-1']);"), ["zk1", "zk2", "zk5"])
        self.assertEqual(js("return zkLabels({}, []);"), [])

    def test_proxy_not_observed(self):
        self.assertIsNone(js("return proxyLabels({containers: null}, []);"))
        self.assertEqual(js("return proxyLabels({containers: [{name: 'x-proxy-1'}, {name: 'x-broker-1'}]}, []);"), ["proxy-1"])

    def test_serving_counts_keep_unknown(self):
        zr = "{at: 99, maxAge: 3, frameT: 100}"
        self.assertEqual(js(f"return zkCounts([{{serving: true, read_at: 99}}, {{serving: null}}, {{serving: false, read_at: 99}}], 100, null, {zr});"),
                         {"n": 3, "yes": 1, "no": 1, "unk": 1, "old": 0})
        # the same answers, read too long ago: neither serving nor not serving now
        self.assertEqual(js(f"return zkCounts([{{serving: true, read_at: 99}}, {{serving: null}}, {{serving: false, read_at: 99}}], 110, null, {zr});"),
                         {"n": 3, "yes": 0, "no": 0, "unk": 3, "old": 2})


@unittest.skipUnless(shutil.which("node"), "node not installed")
class VersionCoverageTest(unittest.TestCase):
    """Finding 31: reporting versus expected, failures kept as errors."""

    def test_coverage(self):
        cov = js("return coverage({'broker-1': {pulsar: '4.0.14'}, 'broker-2': {err: 'timeout'}}, "
                 "['broker-1', 'broker-2', 'broker-3'], o => o.pulsar);")
        self.assertEqual(cov["reporting"], 1)
        self.assertEqual(cov["expected"], 3)
        self.assertEqual(cov["errors"], ["broker-2: timeout"])
        self.assertEqual(cov["missing"], ["broker-3"])
        self.assertEqual(cov["values"], ["4.0.14"])


@unittest.skipUnless(shutil.which("node"), "node not installed")
class FaultStateTest(unittest.TestCase):
    """Finding 35: an old fault list makes the state unknown; timers and bands do not drift."""

    def test_stale_empty_list_is_unknown(self):
        st = js("return faultState([], {age: 30, stale: true, err: ''});")
        self.assertTrue(st["unknown"])
        self.assertNotIn("no active faults", st["txt"])
        self.assertIn("faults unknown now", st["txt"])

    def test_fresh_empty_list(self):
        self.assertEqual(js("return faultState([], {age: 0.5, stale: false, err: ''}).txt;"), "no active faults")

    def test_unread_list(self):
        self.assertTrue(js("return faultState(null, null).unknown;"))

    def test_timer_unknown_when_not_fresh(self):
        # round 13: from the helper's monotonic `left` less the list's age (the aged faults source); `until` unused
        self.assertIsNone(js("return faultLeft({until: 160, left: 50}, false, {age: 10});"))
        # round 15 (C50): the monotonic deadline_in_s is aged; a rounded `left` alone is a bound as listed
        self.assertEqual(js("return faultLeft({until: 160, left: 50, deadline_in_s: 49.5}, true, {age: 10}).s;"), 39.5)
        self.assertEqual(js("return faultLeft({until: 160, left: 50}, true, {age: 10}).asListed;"), True)

    def test_read_time_is_fixed(self):
        # the band's end is the frame time minus the age at that frame, whatever the present
        self.assertEqual(js("return srcReadAt({age: 4}, 100);"), 96)


@unittest.skipUnless(shutil.which("node"), "node not installed")
class ChartCoverageTest(unittest.TestCase):
    """Finding 36: lines break at gaps; every uncovered interval is reported."""

    PTS = "[{t: 10, dt: 1, v: 1}, {t: 11, dt: 1, v: 2}, {t: 20, dt: 1, v: 3}, {t: 21, dt: 1, v: null}, {t: 22, dt: 1, v: 4}]"

    def test_runs_break_at_time_gaps_and_nulls(self):
        runs = js(f"return lineRuns({self.PTS}, 'v').map(r => r.map(p => p.t));")
        self.assertEqual(runs, [[10, 11], [20], [22]])

    def test_gaps_include_before_first_and_after_last(self):
        gaps = js(f"return coverGaps({self.PTS}, 0, 40);")
        self.assertEqual(gaps, [[0, 9], [11, 19], [22, 40]])

    def test_no_gap_when_covered(self):
        self.assertEqual(js("return coverGaps([{t: 1, dt: 1}, {t: 2, dt: 1}], 0, 3);"), [])


@unittest.skipUnless(shutil.which("node"), "node not installed")
class RunPersistenceTest(unittest.TestCase):
    """Finding 55: per-run save failures show; a stale 'running' record is not shown as running."""

    def test_running_record_that_is_not_live(self):
        st = js("return runState('running', false);")
        self.assertFalse(st["running"])
        self.assertTrue(st["odd"])
        self.assertTrue(js("return runState('running', true).running;"))
        self.assertIn("interrupted", js("return runState('interrupted', false).txt;"))

    def test_store_text(self):
        self.assertEqual(js("return storeTxt({dir: '/data'}, [{id: 'a'}]);"), "saved in /data")
        self.assertIn("except 1 run that failed", js("return storeTxt({dir: '/data'}, [{id: 'a', persist_error: 'ENOSPC'}]);"))
        self.assertIn("NOT SAVED", js("return storeTxt({dir: '/data', error: 'EROFS'}, []);"))


@unittest.skipUnless(shutil.which("node"), "node not installed")
class ContractNamesTest(unittest.TestCase):
    """The page reads the field names the lab actually sends (fx round 2)."""

    def test_client_connection_fields(self):
        v = js("return connView({connected: null, conn_err: 'no producer yet (starting)', conn_read_at: 90, alive: true}, 100);")
        self.assertIsNone(v["state"])
        self.assertIn("no producer yet", v["why"])
        self.assertIn("last read 10s ago", v["why"])
        self.assertTrue(js("return connView({connected: true, conn_read_at: 99, alive: true}, 100).state;"))
        self.assertIn("never read successfully", js("return connView({connected: null, conn_err: 'x'}, 100).why;"))

    def test_crashed_or_ended_app_is_not_connected(self):
        v = js("return connView({connected: null, conn_read_at: 99, alive: false, ended: true, crashed: 'RuntimeError: boom', close: null, unclosed: 0}, 100);")
        self.assertIsNone(v["state"])
        self.assertEqual(v["txt"], "crashed")
        self.assertIn("boom", v["why"])
        self.assertIn("its client close is not recorded", v["why"])
        self.assertEqual(js("return connView({connected: false, alive: false, ended: true}, 100).txt;"), "stopped")
        # "was closed" only when close.ok and nothing is left open
        ok = js("return connView({connected: false, conn_read_at: 99, ended: true, alive: false, close: {ok: true, error: null, at: 98}, unclosed: 0}, 100);")
        self.assertFalse(ok["state"])
        self.assertIn("its client was closed", ok["why"])
        bad = js("return connView({connected: null, conn_read_at: 99, ended: true, alive: false, close: {ok: false, error: 'EBADF', at: 98}, unclosed: 1}, 100);")
        self.assertIsNone(bad["state"])
        self.assertNotIn("was closed", bad["why"])
        self.assertIn("closing its client failed: EBADF", bad["why"])
        self.assertIn("1 client handle still open", bad["why"])
        self.assertIn("fenced", js("return connView({ended: true, alive: false, fenced: true}, 100).why;"))
        self.assertIn("stopping", js("return connView({connected: true, conn_read_at: 99.5, alive: true, stopping: true}, 100).why;"))

    def test_connection_expires_by_its_read_age(self):
        """Audit-2 #9: a connection read 999 s ago is not 'connected' (nor 'disconnected')."""
        v = js("return connView({connected: true, conn_read_at: 1, alive: true}, 1000);")
        self.assertIsNone(v["state"])
        self.assertEqual(v["txt"], "unknown")
        self.assertIn("connected at the last read, which is not current", v["why"])
        self.assertIsNone(js("return connView({connected: false, conn_read_at: 1, alive: true}, 1000).state;"))
        self.assertIsNone(js("return connView({connected: true, alive: true}, 1000).state;"))  # no read time
        self.assertIsNone(js("return connView({connected: true, conn_read_at: 1010, alive: true}, 1000).state;"))  # future

    def test_ambiguous_not_delivered(self):
        self.assertEqual(js("return ambDelivered({ambiguous_delivered: 2, ambiguous_not_delivered: 3});"), "2 / 3")
        self.assertEqual(js("return ambDelivered({ambiguous_delivered: 2});"), "2 / ?")
        self.assertIsNone(js("return ambDelivered({ambiguous_delivered: null, ambiguous_not_delivered: null});"))

    def test_jars_unread_is_not_absent(self):
        err = js("return jarState({status: 'running', jars: null, lib_error: 'exit 1'}, 'pulsar');")
        self.assertEqual(err["cls"], "bad")
        self.assertIn("exit 1", err["txt"])
        unread = js("return jarState({status: 'exited', jars: null, lib_error: null}, 'pulsar');")
        self.assertIn("not read", unread["txt"])
        self.assertNotIn("no pulsar jar", unread["txt"])
        self.assertIn("no pulsar jar", js("return jarState({status: 'running', jars: {}}, 'pulsar').txt;"))
        self.assertEqual(js("return jarState({status: 'running', jars: {pulsar: '4.0.4'}}, 'pulsar').txt;"), "4.0.4")

    def test_conflict_holders_recorded_with_a_sample(self):
        r = js("return recordedOwner({owner: null, owner_state: 'conflict', owner_holders: ['broker-1', 'broker-3']});")
        self.assertFalse(r["known"])
        self.assertIn("broker-1, broker-3", r["why"])


ZR = "{at: 99, maxAge: 3, frameT: 100}"  # a ZooKeeper pass completed at 99, limit 3 s, carried by the frame of 100


@unittest.skipUnless(shutil.which("node"), "node not installed")
class ZooKeeperTriStateTest(unittest.TestCase):
    def test_unreachable_is_not_down(self):
        t = js("return zkServing({name: 'zk2', reachable: false, serving: null, state: 'unreachable'});")
        self.assertIn("unknown", t)
        self.assertIn("may still serve", t)
        self.assertNotIn("not serving", t)
        self.assertIn("could not be read", js("return zkServing({reachable: true, serving: null, state: 'unreadable'});"))
        self.assertIn("says so itself", js(f"return zkServing({{reachable: true, serving: false, state: 'not serving', read_at: 99}}, 100, null, {ZR});"))

    def test_quorum_null_is_not_lost(self):
        q = js("return zkQuorumTxt({quorum: null, unknown_since: 90}, 100);")
        self.assertIsNone(q["q"])
        self.assertIn("not established", q["txt"])
        self.assertIn("10s", q["txt"])
        self.assertIn("no quorum", js("return zkQuorumTxt({quorum: false, down_since: 95}, 100).txt;"))
        self.assertIn("not read yet", js("return zkQuorumTxt({}, 100).txt;"))

    def test_process_down_is_a_docker_read_back(self):
        # C6: the age the lab recomputed for the frame (read_back_mono_age_s) plus the time since that frame
        m = "{name: 'zk2', reachable: false, serving: null, state: 'unreachable', process_down: {fault: 'zk2', kind: 'stop', read_back_at: 94, read_back_mono_age_s: 5}}"
        t = js(f"return zkServing({m}, 101, null, {ZR});")
        self.assertIn("process stopped (docker read-back 6.0s ago, stop fault)", t)
        self.assertNotIn("may still serve", t)
        c = js(f"return zkCounts([{m}, {{serving: true, read_at: 99}}, {{serving: null, state: 'unreachable'}}], 100, null, {ZR});")
        self.assertEqual((c["yes"], c["no"], c["unk"]), (1, 1, 1))

    def test_process_down_without_its_monotonic_age_is_unknown(self):
        """C6: read_back_at is on the ops helper's clock and age_s was the collector's: neither is aged here."""
        m = "{name: 'zk2', serving: null, state: 'unreachable', process_down: {fault: 'zk2', kind: 'stop', read_back_at: 99, age_s: 1}}"
        t = js(f"return zkServing({m}, 100, null, {ZR});")
        self.assertIn("its age is unknown", t)
        self.assertNotIn("process stopped (", t)
        self.assertEqual(js(f"return zkCounts([{m}], 100, null, {ZR}).no;"), 0)

    def test_process_down_expires_locally_and_yields_to_a_failed_check(self):
        """Audit-2 #8: the evidence ages out on the page, and a later failed read-back makes it unknown."""
        m = "{name: 'zk2', reachable: false, serving: null, state: 'unreachable', process_down: {fault: 'zk2', kind: 'stop', read_back_at: 94, read_back_mono_age_s: 6}}"
        old = js(f"return zkServing({m}, 200, null, {ZR});")
        self.assertIn("serving unknown", old)
        self.assertIn("not current", old)
        self.assertEqual(js(f"return zkCounts([{m}], 200, null, {ZR}).no;"), 0)
        failed = js(f"return zkServing({m}, 100, {{label: 'zk2', kind: 'stop', check: {{at: 97, ok: null, error: 'docker timeout'}}}}, {ZR});")
        self.assertIn("serving unknown", failed)
        # the lab's shape: read_back_mono_age_s at the frame plus the time since that frame, limit max_age_s
        lab = "{name: 'zk2', serving: null, state: 'unreachable', process_down: {fault: 'zk2', kind: 'stop', read_back_at: 1, read_back_mono_age_s: 4, max_age_s: 10}}"
        self.assertIn("docker read-back 9.0s ago", js(f"return zkServing({lab}, 105, null, {ZR});"))
        self.assertIn("13s old, limit 10s", js(f"return zkServing({lab}, 109, null, {ZR});"))
        self.assertIn("failed: docker timeout", failed)
        gone = js(f"return zkServing({m}, 100, {{label: 'zk2', kind: 'stop', check: {{at: 97, ok: false, detail: 'running'}}}}, {ZR});")
        self.assertIn("NO LONGER HOLDS", gone)
        # an older failed check does not cancel a newer read-back
        self.assertIn("not serving", js(f"return zkServing({m}, 100, {{check: {{at: 90, ok: null}}}}, {ZR});"))
        q = js(f"return zkQuorumNow({{quorum: false, members: [{m}, {{name: 'zk3', serving: false}}, {{name: 'zk1', serving: true}}]}}, 200, () => null, {ZR});")
        self.assertIsNone(q["q"])
        self.assertIn("no longer current", q["txt"])


@unittest.skipUnless(shutil.which("node"), "node not installed")
class PartitionReadingsTest(unittest.TestCase):
    def test_stale_stats_carry_age_and_error(self):
        t = js("return partStatsText({n: 1, fresh: false, backlog: 40, stats_read_at: 80, "
               "stats_error: 'not read: ownership is silent', subs: null, subs_error: 'not read: ownership is silent'}, 100, 4);")
        self.assertIn("NOT current (not read: ownership is silent)", t)
        self.assertIn("40, the last reading, 20s ago", t)
        self.assertNotIn("msg/s", t)
        self.assertIn("Consumers: unknown (not read: ownership is silent)", t)

    def test_fresh_stats_name_the_owner(self):
        t = js("return partStatsText({n: 0, fresh: true, stats_read_at: 99.5, stats_from: 'broker-2', backlog: 0, rate_in: 5, rate_out: 5, "
               "publishers: 1, consumers: 2, unacked: 3, blocked: true, subs: [], subs_read_at: 99, subs_generated_after: null}, 100, 4);")
        self.assertIn("broker-2's /metrics", t)
        self.assertIn("BLOCKED", t)
        self.assertIn("not yet bounded", t)

    def test_snapshot_age_bound(self):
        t = js("return subsTxt({subs: [{name: 'consumer-1'}], subs_read_at: 98, subs_generated_after: 90}, 100, 4);")
        self.assertIn("within the last 10s", t)
        self.assertNotIn("NOT current", t)

    def test_hung_collector_is_not_this_tick(self):
        """Audit-2 #9: fresh=true left behind by a hung collector still ages out by stats_read_at."""
        t = js("return partStatsText({n: 0, fresh: true, stats_read_at: 70, stats_from: 'broker-2', backlog: 5, rate_in: 5, "
               "rate_out: 5, publishers: 1, consumers: 1, subs: [], subs_read_at: 70}, 100, 4);")
        self.assertIn("NOT current (last read 30s ago, older than 4s)", t)
        self.assertIn("5, the last reading, 30s ago", t)
        self.assertNotIn("msg/s", t)
        self.assertIn("NOT current", t.split("\n")[1])
        self.assertEqual(js("return backlogChip({fresh: true, stats_read_at: 70, backlog: 5}, 100, 4);"), "5⚠")


@unittest.skipUnless(shutil.which("node"), "node not installed")
class WheelTest(unittest.TestCase):
    def test_no_ranges_drawn_consumers_from_snapshot(self):
        c = js("return wheelConsumers({subs: [{name: 'consumer-1', permits: 90, unacked: 4, blocked: false, ranges: null}]});")
        self.assertEqual(c, [{"name": "consumer-1", "permits": 90, "unacked": 4, "blocked": False, "error": None}])
        self.assertIsNone(js("return wheelConsumers({subs: null});"))
        self.assertIn("not read", js("return wheelLines('Failover', {})[1];"))
        self.assertIn("take ownership", js("return WHEEL_UNREAD;"))

    def test_page_has_no_range_drawing(self):
        html = LAB_HTML.read_text()
        self.assertNotIn("s.ranges", html)
        self.assertNotIn("p.active", html)
        self.assertNotIn("% of hashes", html)


@unittest.skipUnless(shutil.which("node"), "node not installed")
class DeliveryTest(unittest.TestCase):
    def test_earlier_epoch_report_is_labelled(self):
        r = js("return reconPick({state: 'idle', epoch: 'e2', report: null, previous: {epoch: 'e1', t: 5}}, 'e2');")
        self.assertTrue(r["earlier"])
        self.assertEqual(r["rep"]["epoch"], "e1")
        r = js("return reconPick({report: {epoch: 'e2', t: 6}, previous: {epoch: 'e1'}}, 'e2');")
        self.assertFalse(r["earlier"])
        self.assertTrue(js("return reconPick({report: {epoch: 'e1', t: 6}}, 'e2').earlier;"))
        self.assertIsNone(js("return reconPick({report: null, previous: null}, 'e2').rep;"))

    def test_coverage(self):
        self.assertIn("not tracked", js("return coverageTxt({complete: false, max_runs: 250000, runs: 250000, untracked_from_attempt: 9});"))
        self.assertIn("every message tracked", js("return coverageTxt({complete: true, max_runs: 10, runs: 3});"))
        self.assertIn("not reported", js("return coverageTxt(null);"))

    def test_batching_from_producer_config(self):
        self.assertIn("do not batch", js("return batchingTxt({batching_enabled: false});"))
        self.assertIn("not say", js("return batchingTxt({send_timeout_millis: 30000});"))


@unittest.skipUnless(shutil.which("node"), "node not installed")
class FaultContractTest(unittest.TestCase):
    def test_check_states(self):
        ok = js("return faultPhase({kind: 'delay', phase: 'active', check: {at: 95, ok: true, detail: 'in place as asked', error: null}}, 100);")
        self.assertIn("still in place", ok["check"])
        self.assertEqual(ok["cls"], "")
        gone = js("return faultPhase({kind: 'stop', phase: 'active', check: {at: 95, ok: false, detail: 'container running'}}, 100);")
        self.assertIn("NO LONGER HOLDS", gone["check"])
        self.assertEqual(gone["cls"], "bad")
        unread = js("return faultPhase({kind: 'stop', phase: 'active', check: {at: 95, ok: null, detail: null, error: 'timeout'}}, 100);")
        self.assertIn("could not read it: timeout", unread["check"])
        self.assertIn("never read back", js("return faultPhase({kind: 'stop', phase: 'injecting', check: null}, 100).check;"))

    def test_overdue_and_leftover(self):
        f = js("return faultPhase({kind: 'stop', phase: 'reverting', overdue_s: 4.2, check: null, verified_at: 50}, 100);")
        self.assertIn("timer ran out", f["overdue"])
        self.assertEqual(f["cls"], "bad")
        self.assertIn("earlier run", js("return faultPhase({kind: 'leftover', phase: 'failed'}, 100).phase;"))
        self.assertIn("overdue about 4.2 s", js("return faultFlags({kind: 'stop', phase: 'active', verified: 'x', overdue_s: 4.2});"))
        self.assertIn("no longer holds", js("return faultFlags({kind: 'stop', phase: 'active', check: {ok: false}});"))
        self.assertEqual(js("return faultFlags({kind: 'stop', phase: 'active', verified: 'x', check: {ok: true}});"), "")
        self.assertIn("not cleared", js("return faultFlags({kind: 'leftover', phase: 'failed'});"))


@unittest.skipUnless(shutil.which("node"), "node not installed")
class RunContractTest(unittest.TestCase):
    def test_persist_tristate(self):
        self.assertIn("not saved to disk yet", js("return persistTxt(null);"))
        self.assertEqual(js("return persistTxt('');"), "saved")
        self.assertIn("ENOSPC", js("return persistTxt('ENOSPC');"))

    def test_store_unsaved_and_init_error(self):
        self.assertIn("except 1 run", js("return storeTxt({dir: '/d', error: '1 run(s) not saved', unsaved: {a: 'ENOSPC'}}, []);"))
        self.assertIn("NOT SAVED (/d: EACCES)", js("return storeTxt({dir: '/d', error: 'EACCES', init_error: 'EACCES'}, []);"))

    def test_recovery_observed_fault_list(self):
        t = js("return observedTxt({faults: ['zk1', 'bookie-2'], ours: ['zk1', 'zk2']});")
        self.assertIn("ours zk1, zk2", t)
        self.assertIn("still listed: zk1", t)
        self.assertIn("was not read", js("return observedTxt({faults: null, ours: ['zk1']});"))

    def test_async_send_failure(self):
        v = js("return traceView({producer: 'producer-1', key: 'k', t_send: 10, t_ack: 10.5, ack_ms: 500, result: 'Timeout', status: 'failed'}, 11);")
        self.assertEqual(v["state"], "send failed")
        self.assertIn("send callback after <b>500 ms</b>", " ".join(x["text"] for x in v["steps"]))

    def test_recovery_observed(self):
        t = js("return observedTxt({status: 'running', read_s_ago: 1.5});")
        self.assertEqual(t, "status running, read 1.5s before the check")
        self.assertIn("read failed: boom", js("return observedTxt({status: null, read_s_ago: null, error: 'boom'});"))
        self.assertEqual(js("return observedTxt('not read');"), "not read")

    def test_intervention_line(self):
        t = js("return interventionTxt({t: 112, phase: 'observe', path: '/api/workload', body: {producers: 3}, outcome: 'ok'}, 100);")
        self.assertIn("+12.0 s (observe) /api/workload", t)
        self.assertIn("ok", t)
        self.assertIn("nothing done", js("return interventionTxt({t: 1, path: '/api/fault', body: {}, outcome: 'refused', mutated: false, error: 'busy'}, 0);"))

    def test_uncertain_flags(self):
        st = js("return flagState({duplicate: true, lost: null, redelivered: false});")
        self.assertEqual(st["on"], ["duplicate"])
        self.assertEqual(st["uncertain"], ["lost"])

    def test_rejected_trace(self):
        v = js("return traceView({id: 'r', producer: 'producer-1', key: 'k', t_send: 100, t_ack: 100.001, "
               "result: 'rejected: ProducerQueueIsFull', status: 'failed'}, 200);")
        self.assertEqual(v["state"], "send failed")
        self.assertIn("refused it before handing it on", " ".join(x["text"] for x in v["steps"]))


@unittest.skipUnless(shutil.which("node"), "node not installed")
class PureRound3Test(unittest.TestCase):
    def test_field_age_policy(self):
        self.assertTrue(js("return fieldAge(98, 100, 4).fresh;"))
        self.assertFalse(js("return fieldAge(90, 100, 4).fresh;"))
        self.assertFalse(js("return fieldAge(101, 100, 4).fresh;"))  # a read time in the future
        self.assertFalse(js("return fieldAge(null, 100, 4).fresh;"))
        self.assertFalse(js("return fieldAge(99, 100, null).fresh;"))  # no limit reported

    def test_sample_gaps_name_the_missing_observation(self):
        """Audit-2 #12: delivery is judged by t_recv alone; metadata failure is said with its retries."""
        g = js("return sampleGaps({t_ack: 1, ledger: 4, t_recv: 2, consumer: 'consumer-9', status: 'incomplete', "
               "ensemble_error: 'md 500', ensemble_tries: 3});")
        self.assertIn("entry placement unknown: the ledger metadata read failed 3x (md 500)", g)
        self.assertIn("delivered to consumer-9; acknowledge() not observed for any delivery before the sample was closed", g)
        # an acknowledgement of a redelivery counts (acked_delivery), t_cack being the first delivery's only
        self.assertEqual(js("return sampleGaps({t_ack: 1, ensemble: ['b1'], t_recv: 2, t_cack: null, acked_delivery: 1, "
                            "redeliveries: [{n: 1, consumer: 'consumer-2', t_recv: 4, t_cack: 5}], status: 'complete'});"), [])
        r = js("return sampleGaps({t_ack: 1, ensemble: ['b1'], t_recv: 2, consumer: 'consumer-1', acked_delivery: null, "
               "redeliveries: [{n: 1, consumer: 'consumer-2', t_recv: 4, t_cack: null}], redeliveries_dropped: 2, status: 'incomplete'});")
        self.assertIn("delivered to consumer-1, delivered again 3x (2 not kept); acknowledge() not observed for any delivery before the sample was closed", r)
        self.assertFalse(any("no delivery" in x for x in g))
        self.assertIn("no delivery observed before the sample was closed",
                      js("return sampleGaps({t_ack: 1, ledger: 4, ensemble: ['b1'], status: 'incomplete'});"))
        self.assertEqual(js("return sampleGaps({t_ack: 1, ensemble: ['b1'], t_recv: 2, t_cack: 3, status: 'complete'});"), [])

    def test_newest_ledger_closed_versus_unknown(self):
        """Audit-2 #14: 'none' only when the newest of a complete list is explicitly CLOSED."""
        closed = js("return openLedgerTxt({read_at: 99, current_ledger: null, ledger_count: 2, ledgers: [{id: 5, state: 'CLOSED'}, {id: 7, state: 'CLOSED'}]}, 100, 10);")
        self.assertEqual(closed["txt"], "none: the newest, ledger 7, is CLOSED")
        unk = js("return openLedgerTxt({read_at: 99, current_ledger: null, ledger_count: 1, ledgers: [{id: 7, state: null, error: 'md 500'}]}, 100, 10);")
        self.assertTrue(unk["txt"].startswith("unknown"))
        self.assertIn("md 500", unk["txt"])
        inc = js("return openLedgerTxt({read_at: 99, current_ledger: null, ledger_count: null, ledgers_seen: 1, unresolved: 2, ledgers: [{id: 7, state: 'CLOSED'}]}, 100, 10);")
        self.assertTrue(inc["txt"].startswith("unknown"))
        self.assertIn("2 listed ledgers could not be placed", inc["txt"])
        # the lab's reason (current_ledger_why) is shown, never "the newest is not OPEN"
        why = js("return openLedgerTxt({read_at: 99, current_ledger: null, current_ledger_why: '1 listed ledger(s) newer than 7 could not be placed (e.g. [9]): the newest ledger may be among them', "
                 "current_ledger_read_at: null, ledger_count: null, ledgers_seen: 1, unresolved: 1, ledgers: [{id: 7, state: 'CLOSED'}]}, 100, 10);")
        self.assertEqual(why["cls"], "warn")
        self.assertIn("unknown: 1 listed ledger(s) newer than 7", why["txt"])
        shut = js("return openLedgerTxt({read_at: 99, current_ledger: null, current_ledger_why: 'newest ledger 7 is CLOSED in its metadata', "
                  "current_ledger_read_at: 99, ledger_count: 1, ledgers_seen: 1, unresolved: 0, ledgers: [{id: 7, state: 'CLOSED'}]}, 100, 10);")
        self.assertEqual(shut["txt"], "none: newest ledger 7 is CLOSED in its metadata")
        self.assertEqual(js("return ledgerCountTxt({read_at: 99, ledger_count: null, ledgers_seen: 3, unresolved: 2}, 100, 10);"), {"n": 3, "txt": "at least 3", "complete": False, "hist": False})
        self.assertEqual(js("return ledgerCountTxt({read_at: 99, ledger_count: 4, ledgers_seen: 4, unresolved: 0}, 100, 10);")["txt"], "4")
        self.assertTrue(js("return openLedgerTxt({read_at: 99, current_ledger: null, ledger_count: 0, ledgers: []}, 100, 10).txt;").startswith("none"))
        self.assertTrue(js("return openLedgerTxt({read_at: 99, current_ledger: null, ledger_count: 0, ledgers: [], error: 'x'}, 100, 10).txt;").startswith("unknown"))
        self.assertTrue(js("return openLedgerTxt({read_at: 99, current_ledger: 9, current_ledger_read_at: 99, ledger_count: 1, unresolved: 0, ledgers: [{id: 9, state: 'OPEN', read_at: 99}]}, 100, 10).txt;").startswith("9 (OPEN"))
        # round 17: without a complete count the listing cannot say ledger 9 is the newest
        self.assertTrue(js("return openLedgerTxt({read_at: 99, current_ledger: 9, current_ledger_read_at: 99, ledgers: [{id: 9, state: 'OPEN', read_at: 99}]}, 100, 10).txt;").startswith("not established now"))

    def test_recorded_owner_from_where(self):
        """where() gives no owner for a stale or failed observation, keeping last_owner and the error."""
        r = js("return recordedOwner({t_ack: 100, owner: null, owner_state: 'unknown', last_owner: 'broker-1', "
               "owner_error: 'ownership last observed 9.1s ago (current for 4s)', owner_read_at: 90, owner_age_s: 9.1}, 4);")
        self.assertFalse(r["known"])
        self.assertIn("ownership last observed 9.1s ago (current for 4s); last observed owner broker-1", r["why"])
        u = js("return recordedOwner({t_ack: 100, owner: null, owner_state: 'unlocked', claimed_by: 'broker-1', lock_owner: 'broker-2'}, 4);")
        self.assertIn("the claim (broker-1) and ZooKeeper's lock (broker-2) disagreed", u["why"])

    def test_order_counts(self):
        self.assertEqual(js("return orderCounts({reordered: 1, dup_reordered: 2});"), {"first": 1, "repeat": 2})
        self.assertEqual(js("return orderCounts({});"), {"first": None, "repeat": None})

    def test_fault_span_requested_versus_verified(self):
        """Audit-2 #17: the verified part ends at the last read-back that found it in place."""
        ok3 = "{at: 11, ok: true}, {at: 30, ok: true}"
        sp = js(f"return faultSpan({{since: 10, verified_at: 11, checks: [{ok3}, {{at: 40, ok: true}}]}}, 60);")
        self.assertEqual(sp["verified"], [11, 40])
        self.assertFalse(sp["bad"])
        gone = js(f"return faultSpan({{since: 10, verified_at: 11, checks: [{ok3}, {{at: 40, ok: false, detail: 'running'}}]}}, 60);")
        self.assertEqual(gone["verified"], [11, 30])
        self.assertTrue(gone["bad"])
        self.assertIn("NO LONGER HOLDS", gone["how"])
        failed = js(f"return faultSpan({{since: 10, verified_at: 11, checks: [{ok3}, {{at: 40, ok: null, error: 'timeout'}}]}}, 60);")
        self.assertTrue(failed["bad"])
        self.assertIn("could not read it: timeout", failed["how"])
        self.assertIsNone(js("return faultSpan({since: 10}, 60).verified;"))

    def test_command_with_its_environment(self):
        """Audit-2 #20: an env override is part of the command as run."""
        line = js("return cmdLine({cmd: ['docker', 'compose', 'up', '-d'], env: {PULSAR_VERSION: '4.0.14'}}, a => a);")
        self.assertEqual(line, "PULSAR_VERSION=4.0.14 docker compose up -d")

    def test_malformed_stream_message(self):
        """Audit-2 #24: a malformed message is rejected with its reason, not thrown."""
        self.assertFalse(js("return parseMsg('{\"frames\": [NaN]}').ok;"))
        self.assertIn("not JSON", js("return parseMsg('{oops').error;"))
        self.assertIn("frames", js("return parseMsg('{\"series\": [], \"events\": []}').error;"))
        self.assertTrue(js("return parseMsg('{\"frames\": [], \"series\": [], \"events\": []}').ok;"))


T0 = 1000.0
# C26: a sample's lock and bundle-mapping evidence, current at its receipt
OWN_FIELDS = {"lock_known": True, "lock_at": T0 - 1.3, "lock_err": None, "bundle": "0x00000000_0x80000000",
              "bundle_read_at": T0 - 1.2, "bundle_err": None}
# move the page's clock on (frames stop arriving) and redraw, as its once-a-second timer does
LATER = "__clock.ms += {ms}; render(lastRendered); renderCharts();\n"


@unittest.skipUnless(shutil.which("node"), "node not installed")
class RendererTest(unittest.TestCase):
    """Audit-2 #29: the real renderers, run against stale, failed and missing readings."""

    def run_page(self, msg, code):
        return page(feed(msg) + code)

    def test_current_fixture_renders_current(self):
        r = self.run_page(message(T0), "return {mode: $('#mode').textContent, cls: nodes.get('p:producer-1').g.className, "
                                       "chip: chips.get(0).tip.textContent, cons: nodes.get('c:consumer-1').gl.textContent};")
        self.assertEqual(r["mode"], "live")
        self.assertNotIn("cunk", r["cls"])
        self.assertIn("from broker-1's /metrics, read 0.4s ago", r["chip"])
        self.assertEqual(r["cons"], "permits 90/100")

    def test_connection_expires_on_the_map_and_table(self):
        old = with_frame(message(T0), lambda f, c: f["clients"][0].update(conn_read_at=T0 - 999))
        r = self.run_page(old, "return {cls: nodes.get('p:producer-1').g.className, row: $('#clients tr').textContent, "
                               "tip: nodes.get('p:producer-1').tip.textContent};")
        self.assertIn("cunk", r["cls"])
        self.assertNotIn("cdown", r["cls"])
        self.assertIn("unknown", r["row"])
        self.assertIn("connected at the last read, which is not current", r["tip"])
        # a current reading ages out when frames stop
        r = self.run_page(message(T0), LATER.format(ms=30000) + "return nodes.get('c:consumer-1').g.className;")
        self.assertIn("cunk", r)

    def test_hung_partition_stats(self):
        m = with_frame(message(T0), lambda f, c: c["partitions"][0].update(stats_read_at=T0 - 30, subs_read_at=T0 - 30))
        r = self.run_page(m, "return {tip: chips.get(0).tip.textContent, bl: chips.get(0).bl.textContent, "
                             "cons: nodes.get('c:consumer-1').gl.textContent, w: nodes.get('c:consumer-1').gfg.style.transform, "
                             "broker: nodes.get('b:broker-1').sub.textContent, wheel: $('#wheel-legend').textContent};")
        self.assertIn("NOT current (last read 30s ago, older than 4s)", r["tip"])
        self.assertNotIn("msg/s", r["tip"])
        self.assertEqual(r["bl"], "0⚠")
        self.assertEqual(r["cons"], "permits unknown: a consumer list is not current")
        self.assertEqual(r["w"], "scaleX(0)")
        self.assertIn("? msg/s in", r["broker"])
        self.assertIn("not current", r["wheel"])

    def test_no_partitions_is_not_zero_permits(self):
        def none(f, c):
            c["partitions"] = []
            c["inventory"].update(count=0)
        r = self.run_page(with_frame(message(T0), none), "return {gl: nodes.get('c:consumer-1').gl.textContent, w: nodes.get('c:consumer-1').gfg.style.transform};")
        self.assertEqual(r["gl"], "permits unknown: no partition read")
        self.assertEqual(r["w"], "scaleX(0)")
        # the lab's empty list while it starts (no inventory read yet) is unknown, not "none"
        def starting(f, c):
            c["partitions"] = []
            c["inventory"] = {"partitions_known": False, "count": None, "error": None, "read_at": None}
        r = self.run_page(with_frame(message(T0), starting), "return nodes.get('c:consumer-1').gl.textContent;")
        self.assertEqual(r, "permits unknown: the partition list is not known")

    def test_producer_bar_scale_is_not_invented(self):
        m = with_frame(message(T0), lambda f, c: f["clients"][0].update(flow={}))
        r = self.run_page(m, "return {tip: nodes.get('p:producer-1').tip.textContent, w: nodes.get('p:producer-1').gfg.style.transform};")
        self.assertIn("no partition had acks from it last tick, so no bar is drawn", r["tip"])
        self.assertEqual(r["w"], "scaleX(0)")
        r = self.run_page(message(T0), "return nodes.get('p:producer-1').tip.textContent;")
        self.assertIn("an assumed scale", r)

    def test_bookie_sub_reading_age(self):
        m = with_frame(message(T0), lambda f, c: c["internals"]["bookies"][0]["disk"].update(read_at=T0 - 100))
        r = self.run_page(m, "return {gl: nodes.get('k:bookie-1').gl.textContent, cls: nodes.get('k:bookie-1').g.className, "
                             "tip: nodes.get('k:bookie-1').tip.textContent};")
        self.assertIn("50%⚠ disk free", r["gl"])
        self.assertIn("RW ·", r["gl"])
        self.assertIn("stale", r["cls"])
        self.assertIn("last read 100s ago, older than 15s: not current", r["tip"])

    def test_session_tooltip_names_every_error(self):
        def silent(f, c):
            c["down"] = {"broker-2": T0 - 5}
            c["zk"]["regs"]["broker-2"]["connected"] = None
            c["internals"]["zk_registry"].update(error="dump timed out", connected_error="cons: zk2 refused")
        r = self.run_page(with_frame(message(T0), silent), "loop(__clock.ms); return nodes.get('b:broker-2').tip.textContent;")
        self.assertIn("dump: dump timed out", r)
        self.assertIn("connection lists: cons: zk2 refused", r)

    def test_unread_bundles_are_not_zero(self):
        r = self.run_page(with_frame(message(T0), lambda f, c: c.update(bundles=None)),
                          "return {c1: $('#ring .c1').textContent, c2: $('#ring .c2').textContent, leg: $('#ring-legend').textContent, "
                          "b: nodes.get('b:broker-1').sub.textContent};")
        self.assertEqual(r["c1"], "bundles unknown")
        self.assertNotIn("0 owned", r["c2"])
        self.assertNotIn("0 unowned", r["leg"])
        self.assertIn("? bundles", r["b"])

    def test_unlocked_chip_and_ring(self):
        def unlocked(f, c):
            c["partitions"][0].update(state="unlocked", owner=None, claimed_by="broker-1", lock_owner="broker-2")
            c["bundles"][0].update(state="unlocked", owner=None, claimed_by="broker-1", lock_owner="broker-2")
        r = self.run_page(with_frame(message(T0), unlocked), "return {tip: chips.get(0).tip.textContent, leg: $('#ring-legend').textContent, "
                                                             "arc: $('#ring .arc title').textContent, pen: nodes.get('x:pen').sub.textContent};")
        self.assertIn("the two readings disagree", r["tip"])
        self.assertIn("broker-1 listed the bundle among its own (its claim, read 0.4s ago)", r["tip"])
        self.assertIn("lists the lock under broker-2's session", r["tip"])
        self.assertNotIn("serving without", r["tip"] + r["arc"])
        self.assertIn("claim and ZooKeeper lock disagree", r["leg"])
        self.assertIn("disagree", r["arc"])

    def test_process_down_expires_on_the_page(self):
        def stopped(f, c):
            zk2 = {"name": "zk2", "reachable": False, "serving": None, "state": "unreachable", "role": None, "zxid": None,
                   "read_at": T0 - 60, "error": "connection refused",
                   # read_back_at is on the ops helper's clock (skewed here): the age is the lab's read_back_mono_age_s
                   # for this frame (C6), grown on the page from the frame's own time
                   "process_down": {"fault": "zk2", "kind": "stop", "read_back_at": T0 - 500, "read_back_mono_age_s": 6.0,
                                    "max_age_s": 25.0}}
            c["zk"]["members"][1] = zk2
            c["internals"]["zk_members"][1] = zk2
        m = with_frame(message(T0), stopped)
        now = self.run_page(m, "return $('#zreg').textContent;")
        self.assertIn("no: process stopped (docker read-back 6.0s ago, stop fault)", now)
        later = self.run_page(m, LATER.format(ms=30000) + "return {z: $('#zreg').textContent, box: nodes.get('x:zk').sub.textContent};")
        self.assertNotIn("no: process stopped", later["z"])
        self.assertIn("not current", later["z"])
        # 30 s later every member's answer is old too: none is counted serving, the quorum is not established
        self.assertIn("0/3 serving (+3 ?)", later["box"])
        self.assertIn("quorum not established", later["box"])

        def failed_check(f, c):
            stopped(f, c)
            c["faults"] = [{"label": "zk2", "kind": "stop", "phase": "active", "since": T0 - 20, "verified_at": T0 - 19,
                            "check": {"at": T0 - 1, "ok": None, "error": "docker timed out"}, "errors": []}]
        r = self.run_page(with_frame(message(T0), failed_check), "return $('#zreg').textContent;")
        self.assertNotIn("no: process stopped", r)
        self.assertIn("failed: docker timed out", r)

    def test_sample_delivery_and_metadata_failure(self):
        sample = {"id": "s1", "t_send": T0 - 1, "producer": "producer-1", "key": "k", "mode": "direct", "partition": 0,
                  "ledger": 7, "entry": 1, "owner": "broker-1", "owner_state": "owned", "owner_read_at": T0 - 1.2, **OWN_FIELDS,
                  "t_ack": T0 - 0.99, "result": "Ok", "t_recv": T0 - 0.98, "consumer": "consumer-9", "status": "incomplete",
                  "ensemble_error": "md 500", "ensemble_tries": 3}
        lost = {**sample, "id": "s2", "partition": 0, "t_recv": None, "consumer": None, "ensemble": ["bookie-1"],
                "ensemble_error": None}
        # frames keep arriving (SS.advancedAt follows the clock): the data stays live, so the animation runs
        # (round 11, finding 7: with the data no longer live it is cancelled)
        run = ("for (let i = 0; i < 200; i++) { __clock.ms += 50; SS.advancedAt = __clock.ms; loop(__clock.ms); }\n"
               "return [...document.querySelectorAll('#g-fx text')].map(e => e.textContent);")
        r = self.run_page(message(T0), f"playSample({json.dumps(sample)});\n" + run)
        self.assertIn("p0: entry placement unknown: the ledger metadata read failed 3x (md 500)", r)
        self.assertIn("delivered to consumer-9 (not on the map)", r)
        self.assertFalse(any("deliver" in x and "not" in x and "map" not in x for x in r), r)
        r = self.run_page(message(T0), f"playSample({json.dumps(lost)});\n" + run)
        self.assertIn("no delivery observed before the sample was closed", r)

    def test_ordering_tiles(self):
        m = message(T0)
        m["delivery"].update(reordered=0, dup_reordered=2)
        r = self.run_page(m, "return [...document.querySelectorAll('#dc-tiles .tile')].map(e => e.textContent);")
        self.assertIn("0out of order: first deliveries", r)
        self.assertIn("2out of order: repeated deliveries", r)

    def test_ledger_newest_unknown_and_incomplete(self):
        def unread(f, c):
            d = c["internals"]["ledgers"][0]
            d.update(current_ledger=None, error="metadata of ledgers [9] could not be read, so whether they belong here is unknown")
            d["ledgers"][0].update(state=None, open=None, error="md 500")
        r = self.run_page(with_frame(message(T0), unread), "return $('#ledgers').textContent;")
        self.assertIn("open ledger unknown: the newest read, ledger 7, has state not read (md 500)", r)
        self.assertIn("at least 1", r)
        self.assertIn("(incomplete)", r)
        self.assertNotIn("the newest is not OPEN", r)

    def test_fault_band_shows_a_failed_read_back(self):
        def gone(f, c):
            c["faults"] = [{"label": "bookie-1", "kind": "delay", "phase": "active", "since": T0 - 20, "until": T0 + 40,
                            "verified_at": T0 - 19, "verified": "netem delay 200ms", "params": {"delay_ms": 200}, "errors": [],
                            "check": {"at": T0 - 2, "ok": False, "detail": "qdisc gone"},
                            "checks": [{"at": T0 - 19, "ok": True}, {"at": T0 - 10, "ok": True},
                                       {"at": T0 - 2, "ok": False, "detail": "qdisc gone"}]}]
        r = self.run_page(with_frame(message(T0), gone), "return {req: [...document.querySelectorAll('#c-pub rect.fband')].map(e => e.className), "
                                                       "label: $('#c-pub text.fband-l').textContent, lane: $('#c-lane rect.fband-lane title').textContent};")
        self.assertIn("fband req active bad", r["req"])
        self.assertIn("fband ver", r["req"])
        self.assertIn("no longer holds", r["label"])
        self.assertIn("NO LONGER HOLDS", r["lane"])
        self.assertIn("found in place by read-backs from", r["lane"])
        self.assertIn("in place between those read-backs is assumed, not observed", r["lane"])

    def test_bench_shows_scope_and_env(self):
        def stopped(f, c):
            c["faults"] = [{"label": "broker-2", "kind": "stop", "phase": "active", "since": T0 - 5, "until": T0 + 55,
                            "verified_at": T0 - 4, "verified": "container exited", "errors": [], "seconds": 60,
                            "target": {"id": "0123456789abcdef", "started": "2026-12-07T00:00:00Z"}}]
        code = ("lastAct = {t: 1000, what: 'add broker', ok: true, status: 200, j: {message: 'ok', commands: "
                "[{cmd: ['docker', 'compose', 'up', '-d', 'broker'], env: {PULSAR_VERSION: '4.0.14'}, rc: 0, out: '', t: 1000}]}};"
                "renderLastAct(); return {bench: $('#bench').textContent, last: $('#f-last').textContent, intro: $('.bench-intro').textContent};")
        r = self.run_page(with_frame(message(T0), stopped), code)
        self.assertIn("its revert reports it removed", r["bench"])
        self.assertNotIn("never a recreated namesake", r["bench"])
        self.assertIn("$ PULSAR_VERSION=4.0.14 docker compose up -d broker", r["last"])
        self.assertIn("can be late or fail", r["intro"])

    def test_trace_owner_needs_a_current_reading(self):
        tr = {"id": "a", "producer": "producer-1", "key": "k", "t_send": T0 - 1, "t_ack": T0 - 0.99, "result": "Ok",
              "partition": 0, "ledger": 7, "entry": 1, "owner": "broker-1", "owner_state": "owned", "owner_read_at": T0 - 60}
        r = self.run_page(with_frame(message(T0), lambda f, c: f.update(trace=tr)), "return $('#trace').textContent;")
        self.assertIn("recorded owner broker-1, but that evidence is not current at the receipt", r)

    def test_malformed_stream_message_is_said_and_the_stream_goes_on(self):
        later = message(T0 + 1)
        later["full"] = False
        code = ("receive('{\"frames\": [NaN'); const a = $('#mode').textContent;"
                f"receive({json.dumps(json.dumps(later))});"
                "return {a, b: $('#mode').textContent, n: frames.length, t: frames[frames.length - 1].t};")
        r = self.run_page(message(T0), code)
        self.assertIn("1 stream message could not be used", r["a"])
        self.assertIn("not JSON", r["a"])
        self.assertEqual(r["n"], 2)
        self.assertEqual(r["t"], T0 + 1)


class BackendFieldsTest(unittest.TestCase):
    """The backend's real field names (delivery, ops, observer, runs), rendered by the page's own code."""

    def run_page(self, msg, code):
        return page(feed(msg) + code)

    def test_lab_error_event_is_said_and_the_stream_goes_on(self):
        later = message(T0 + 1)
        later["full"] = False
        code = ("es.listeners['lab-error'][0]({data: JSON.stringify({error: 'non-finite number at frames[0].t'})});"
                "const a = $('#mode').textContent;"
                "es.listeners['lab-error'][0]({data: 'not json'});"
                f"receive({json.dumps(json.dumps(later))});"
                "return {a, b: $('#mode').textContent, cls: $('#mode').className, t: frames[frames.length - 1].t};")
        r = self.run_page(message(T0), code)
        self.assertIn("the lab reported 1 error building the stream", r["a"])
        self.assertIn("non-finite number at frames[0].t", r["a"])
        self.assertIn("2 errors", r["b"])
        self.assertIn("unreadable lab-error event", r["b"])
        self.assertIn("bad", r["cls"])
        self.assertEqual(r["t"], T0 + 1)

    def test_left_behind_and_fenced_deliveries(self):
        m = message(T0)
        m["delivery"].update(fenced_deliveries=4, left_behind=[
            {"name": "consumer-3", "role": "consumer", "epoch": "e0", "alive": True, "ended": False, "crashed": None,
             "stopping": True, "close": {"ok": False, "error": "timeout", "at": T0 - 3}, "unclosed": 1, "fenced": True}])
        r = self.run_page(m, "return {t: $('#dc-meta').textContent, c: $('#dc-meta').className};")
        self.assertIn("4 deliveries refused by stopped or left-behind consumers", r["t"])
        self.assertIn("1 app of an earlier workload left behind: consumer-3 (consumer, epoch e0): still running, told to stop", r["t"])
        self.assertIn("closing its client failed: timeout", r["t"])
        self.assertIn("1 client handle still open", r["t"])
        self.assertIn("fenced", r["t"])
        self.assertIn("warn-t", r["c"])
        self.assertNotIn("left behind", self.run_page(message(T0), "return $('#dc-meta').textContent;"))

    def test_report_caveats_dropped(self):
        rep = "{verdict: 'held', totals: {}, workload: {}, t: 1, drained: true, findings: [], caveats: ['c1'], caveats_dropped: 3}"
        self.assertIn("1 caveat recorded in this epoch, and 3 more not kept", page(f"return reportHtml({rep}, false);"))
        rep0 = "{verdict: 'held', totals: {}, workload: {}, t: 1, drained: true, findings: [], caveats: [], caveats_dropped: 2}"
        self.assertIn("2 caveats were recorded but not kept", page(f"return reportHtml({rep0}, false);"))

    def test_client_close_state_on_the_map(self):
        def ended(f, c):
            f["clients"][1].update(alive=False, ended=True, connected=None, close={"ok": False, "error": "EBADF", "at": T0 - 1},
                                   unclosed=1, fenced=True)
        r = self.run_page(with_frame(message(T0), ended), "return nodes.get('c:consumer-1').tip.textContent;")
        self.assertIn("closing its client failed: EBADF", r)
        self.assertNotIn("was closed", r)

    def test_trace_redeliveries_and_ack_error(self):
        tr = {"id": "a", "producer": "producer-1", "key": "k", "epoch": "e1", "seq": 4, "t_send": T0 - 1, "t_ack": T0 - 0.99,
              "result": "Ok", "partition": 0, "ledger": 7, "entry": 1, "t_recv": T0 - 0.9, "consumer": "consumer-1",
              "t_cack": None, "cack_error": "AlreadyClosed",
              "redeliveries": [{"n": 1, "consumer": "consumer-2", "t_recv": T0 - 0.5, "t_cack": T0 - 0.4, "recv_ms": 500, "cack_ms": 600,
                                "cack_error": None}],
              "redeliveries_dropped": 1}
        r = self.run_page(with_frame(message(T0), lambda f, c: f.update(trace=tr)),
                          "return {steps: $('#trace').textContent, state: $('#trace-meta').textContent};")
        self.assertIn("acknowledge() of the first delivery failed: AlreadyClosed", r["steps"])
        self.assertIn("Delivered again (#1) to consumer-2 after 500 ms; acknowledged after 600 ms", r["steps"])
        self.assertIn("1 later deliveries not kept", r["steps"])
        self.assertIn("epoch e1", r["steps"])
        self.assertEqual(r["state"], "complete: acknowledged on redelivery #1")
        pend = js("return traceView({t_send: 1, t_ack: 1.1, result: 'Ok', t_recv: 1.2, redeliveries: [{n: 1, t_recv: 2, t_cack: null}]}, 3).state;")
        self.assertEqual(pend, "received, not acknowledged yet")

    def test_http_errors(self):
        # round 8 (C29): what was changed comes from the reply's mutated, never from the status
        self.assertIn("a barrier is held: refused while a barrier is held (run r1); nothing was changed",
                      page("return httpErr(409, {error: 'refused while a barrier is held (run r1)', mutated: false});"))
        self.assertIn("a lifecycle change is in progress; nothing was changed", page("return httpErr(409, {error: 'a lifecycle change is in progress', mutated: false});"))
        self.assertIn("HTTP 502: consumer-1 could not be fenced; it changed something, then failed",
                      page("return httpErr(502, {error: 'consumer-1 could not be fenced', mutated: true});"))

    def test_fault_span_uses_checks_and_effective(self):
        x = ("{since: 10, phase: 'active', verified_at: 11, checks: [{at: 11, ok: true, by: 'injection'}, {at: 20, ok: true, by: 'periodic'}, "
             "{at: 30, ok: null, error: 'docker timeout', by: 'periodic'}, {at: 40, ok: true, by: 'periodic'}], checks_dropped: 2, "
             "effective: {ok: true, at: 40, age_s: 1, why: ''}}")
        sp = js(f"return faultSpan({x}, 60);")
        self.assertEqual(sp["verified"], [11, 20])  # up to the last ok read-back before the first failure
        self.assertTrue(sp["bad"])
        self.assertIn("could not read it: docker timeout", sp["how"])
        self.assertIn("2 older read-backs not kept", sp["how"])
        stale = js("return faultSpan({since: 10, phase: 'active', verified_at: 11, checks: [{at: 11, ok: true}], "
                   "effective: {ok: null, at: 11, age_s: 30, why: 'last read back 30s ago, more than 15s: not known now'}}, 60);")
        self.assertIsNone(stale["verified"])  # one read-back shows it held at one instant, not over an interval
        self.assertIn("only one read-back found it in place", stale["how"])
        self.assertTrue(stale["bad"])
        self.assertIn("not known now", stale["how"])

    def test_commands_use_the_helpers_line(self):
        self.assertEqual(js("return cmdLine({line: \"PULSAR_VERSION=4.0.14 docker compose up -d broker\", cmd: ['x'], env: {A: 'b'}}, a => a);"),
                         "PULSAR_VERSION=4.0.14 docker compose up -d broker")
        h = page("return cmdsHtml([{line: 'docker stop lab-zk-2', state: 'timeout', rc: null, t: 1000, dur_s: 30.0, by: 'watchdog', seq: 12, rev: 13, out: 'timed out after 30s'}]);")
        self.assertIn("$ docker stop lab-zk-2", h)
        self.assertIn("timed out: no exit code", h)
        self.assertIn("took 30 s · by watchdog · journal #12 (rev 13)", h)

    def test_removed_original_and_its_replacement(self):
        def removed(f, c):
            c["faults"] = [{"label": "broker-2", "kind": "pause", "phase": "active", "since": T0 - 5, "until": T0 + 55, "seconds": 60,
                            "verified_at": T0 - 4, "verified": "container paused", "errors": [], "removed": True,
                            "replacement": {"id": "fedcba9876543210", "state": "running", "started": "2026-12-07T00:00:00Z", "error": None},
                            "target": {"id": "0123456789abcdef", "started": "2026-12-06T00:00:00Z"},
                            "checks": [{"at": T0 - 4, "ok": True, "by": "injection"}],
                            "effective": {"ok": True, "at": T0 - 4, "age_s": 4, "why": ""}}]
        r = self.run_page(with_frame(message(T0), removed), "return $('#bench').textContent;")
        self.assertIn("The original container was removed", r)
        self.assertIn("A container now carries its name: fedcba987654, running", r)
        self.assertIn("It was not touched", r)
        self.assertIn("In effect, by the ops helper's latest read-back: yes", r)
        hist = js("return removedLines({removed: true, replacement: null});")
        self.assertEqual(hist, ["The original container was removed: there was nothing left to revert on it.", "No container carries its name now."])

    def test_ops_barrier_journal_and_startups(self):
        o = ("{barrier: [{reason: 'run r1 is measuring', since: 1000, until: null}], journal_seq: 90, journal_dropped: 5, "
             "startup: {at: 1000, errors: [], notes: [], recovered: [{label: 'zk2', kind: 'stop', phase: 'active', left_s: 12, note: 'timer resumed'}], "
             "previous: {at: 900, errors: ['state file unreadable'], notes: [], recovered: []}}}")
        h = page(f"meta.ops = true; return opsStateHtml({o});")
        self.assertIn("New faults and operations are refused while a barrier is held: run r1 is measuring", h)
        self.assertIn("until released", h)
        self.assertIn("5 older journal entries are no longer kept (latest #90)", h)
        self.assertIn("12s left on its timer · timer resumed", h)
        self.assertIn("Its previous startup", h)
        self.assertIn("state file unreadable", h)

    def test_broker_error_partition_ledger_and_versions(self):
        def errs(f, c):
            c["broker_errors"] = {"broker-2": "HTTP 503"}
            c["partitions"][0].update(current_ledger=None, current_ledger_why="newest ledger 7 is CLOSED in its metadata")
        m = with_frame(message(T0), errs)
        m["versions"] = {"brokers": {"broker-1": {"pulsar": "4.0.14", "commit": "abc", "jvm": "21", "read_at": T0 - 2}},
                         "zookeeper": {"zookeeper-1": {"err": "refused", "read_at": None}}, "proxy": {"err": "no", "read_at": None},
                         "client": {"pulsar-client": "3.6"}, "containers": None}
        r = self.run_page(m, "return {b: nodes.get('b:broker-2').tip.textContent, bc: nodes.get('b:broker-2').g.className, "
                             "chip: chips.get(0).tip.textContent, v: $('#versions').innerHTML};")
        self.assertIn("Its last ownership answer failed: HTTP 503", r["b"])
        self.assertIn("warn", r["bc"])
        self.assertIn("Open ledger not named: newest ledger 7 is CLOSED in its metadata", r["chip"])
        self.assertIn("read ", r["v"])
        self.assertIn("read failed: refused", r["v"])

    def test_ledger_coverage_and_sample_mismatches(self):
        def cov(f, c):
            c["internals"]["ledger_coverage"] = {"listed": 12, "listed_at": T0 - 2, "unresolved": 3, "unread": 1, "unclassified": 0,
                                                 "pending": 2, "beyond_retention": 0, "read_this_pass": 4, "reads_per_pass": 50, "retention": 5000}
        m = with_frame(message(T0), cov)
        m["samples_mismatched"] = 2
        r = self.run_page(m, "return {l: $('#ledgers').textContent, s: $('#samples-mm').textContent};")
        self.assertIn("12 ledgers listed by BookKeeper (list read 2.0s ago); 3 not placed (1 unreadable, 2 not read yet), so counts below are lower bounds", r["l"])
        self.assertIn("2 deliveries named a followed message's id", r["s"])

    def test_metrics_non_finite_is_said(self):
        def bad(f, c):
            c["partitions"][0].update(stats_error="non-finite in broker-1's /metrics: rate_in")
        r = self.run_page(with_frame(message(T0), bad), "return chips.get(0).tip.textContent;")
        self.assertIn("non-finite in broker-1's /metrics: rate_in", r)

    def test_run_evidence_fields(self):
        rec = {"id": "r1", "title": "t", "state": "done", "started": 1000, "ended": 1100,
               "fault_effect": {"labels": ["broker-2"], "requested": [1010, 1060], "verified_from": 1011, "verified_to": 1040,
                                "read_backs": 6, "bad": {"label": "broker-2", "at": 1045, "ok": None, "detail": None}, "cut": 1040},
               "interventions": [{"t": 1020, "done_t": None, "phase": "observe", "path": "/api/unload", "body": {}, "outcome": "pending", "error": ""},
                                 {"t": 999, "done_t": 1001, "phase": None, "path": "/api/workload", "body": {}, "outcome": "ok", "error": "",
                                  "began_before_run": True}],
               "probes": [{"t": 1030, "done": 1030.5, "broker": "broker-2", "owned": None, "error": "timeout", "answered_after_s": 0.5}],
               "measurements": {w: {"from": 1000 + i, "to": 1001 + i, "seconds": 1, "counted_as": "whole seconds inside the window",
                                    "edge": {"seconds": 2, "inside_s": 0.7, "acked": 5, "errors": 0, "recv": 4},
                                    "reordered": 1, "dup_reordered": 2, "reordered_unread_s": 3,
                                    "publish_ms": {"n": None, "kept": 4, "p50": 2, "p99": 9, "max": None, "window": [1000, 1001]}}
                                for i, w in enumerate(["baseline", "during", "after"])}}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("Fault lifetime: requested versus verified", h)
        self.assertIn("+10.0 s to +60.0 s", h)
        self.assertIn("+11.0 s to +40.0 s", h)
        self.assertIn("not known to be held: the read-back failed or none came in time", h)
        self.assertIn("pending: not answered yet", h)
        self.assertIn("[begun before the run started]", h)
        self.assertIn("answered at +1.0 s", h)
        self.assertIn("answered at +30.5 s", h)
        self.assertIn("Counted as: whole seconds inside the window", h)
        self.assertIn("2 s (0.7 s inside): 5 acks, 0 errors, 4 received", h)
        self.assertIn("not known in a shortened window", h)
        self.assertIn("seconds whose order counters were not read", h)


def fresh_ownership(f, c):
    """A frame whose ownership readings (admin source, ownership pass, claims, ZooKeeper's lock) were all
    just read again, at the frame's time."""
    t = f["t"]
    c["sources"]["admin"].update(age=0.3, stale=False, read_at=t - 0.3)
    for x in c["partitions"] + c["bundles"]:
        x.update({k: t - 0.4 for k in ("ownership_read_at", "claim_read_at", "bundle_read_at") if k in x}, lock_read_at=t - 0.6)


def advanced(msg: dict, dt: float, fn=None) -> dict:
    """The next stream message, dt seconds later, as the lab sends it when its collectors have stalled: a new
    frame (new time, sources aged by dt) carrying the same old readings. fn changes what else the lab would."""
    m = copy.deepcopy(msg)
    m["full"] = False
    f = m["frames"][0]
    f["t"] += dt
    f["seq"] = m["seq"] = m["age_seq"] = seq_of(f["t"])
    for v in f["cluster"]["sources"].values():
        v["age"] = round(v["age"] + dt, 1)
        v["stale"] = v["age"] > v["stale_after"]
    if fn:
        fn(f, f["cluster"])
    m["series"], m["events"] = [], []
    return m


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round4Test(unittest.TestCase):
    """Audit round 3: old collector data delivered in new frames, unread lists, per-ledger evidence, escaping."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 2: process_down is never re-stamped with a frame's time
    @staticmethod
    def two_stopped(f, c, mono_age):
        for i in (0, 1):
            zk = {"name": f"zk{i + 1}", "reachable": False, "serving": None, "state": "unreachable", "role": None,
                  "read_at": T0 - 60, "error": "connection refused",
                  "process_down": {"fault": f"zk{i + 1}", "kind": "stop", "read_back_at": T0 - 10, "age_s": 10.0,
                                   "read_back_mono_age_s": mono_age, "max_age_s": 25.0}}
            c["zk"]["members"][i] = zk
            c["internals"]["zk_members"][i] = zk
        c["zk"].update(quorum=False, up=False, leader=None, down_since=T0 - 10)

    def test_old_process_down_in_a_new_frame_ages(self):
        """The audit's reproduction: a 10 s old read-back still said "10s ago" 60 s later, and two of them
        kept establishing "no quorum"."""
        first = with_frame(message(T0), lambda f, c: self.two_stopped(f, c, 10.0))
        self.assertIn("docker read-back 10s ago", self.run_page(first, "return $('#zreg').textContent;"))
        # 60 s on, the collector stalled: the same collector reading (age_s 10), the lab's per-frame age 70
        later = advanced(first, 60, lambda f, c: self.two_stopped(f, c, 70.0))
        r = self.run_page(first, "return {z: $('#zreg').textContent, box: nodes.get('x:zk').sub.textContent, "
                                 "pd: frames[frames.length - 1].cluster.zk.members[0].process_down};", later)
        self.assertNotIn("docker read-back 10s ago", r["z"])
        self.assertIn("70s old, limit 25s", r["z"])
        self.assertNotIn("no quorum observed", r["box"])
        self.assertIn("quorum not established", r["box"])
        self.assertNotIn("frame_t", r["pd"])  # the page does not write into the evidence
        # a frame without read_back_mono_age_s: the collector's age_s is not aged here, so unknown
        bare = advanced(first, 60, lambda f, c: self.two_stopped(f, c, None))
        r = self.run_page(first, "return $('#zreg').textContent;", bare)
        self.assertIn("its age is unknown", r)
        self.assertNotIn("no: process stopped", r)

    def test_a_frozen_page_ages_process_down(self):
        m = with_frame(message(T0), lambda f, c: self.two_stopped(f, c, 6.0))
        r = self.run_page(m, LATER.format(ms=5000) + "return $('#zreg').textContent;")
        self.assertIn("docker read-back 11s ago", r)

    # --- finding 3: ZooKeeper serving, counts, quorum text and table use each answer's own time
    def test_old_zookeeper_answers_in_a_new_frame_are_history(self):
        later = advanced(message(T0), 60)
        r = self.run_page(message(T0), "return {z: $('#zreg').innerHTML, box: nodes.get('x:zk').sub.textContent, "
                                       "tip: nodes.get('x:zk').tip.textContent, bench: $('#bench').textContent};", later)
        self.assertNotIn('<span class="ok-t">yes</span>', r["z"])
        self.assertIn("unknown now; it answered yes at a read that is not current", r["z"])
        self.assertNotIn("quorum: a member answered as leader", r["z"] + r["tip"])
        self.assertIn("quorum not established now: zk3 answered as leader", r["z"])
        self.assertIn("0/3 serving (+3 ?)", r["box"])
        self.assertNotIn("leader zk3", r["box"])
        self.assertIn("serving ? (its last answer is not current)", r["bench"])
        # the same message, current: green yes and the quorum
        r = self.run_page(message(T0), "return {z: $('#zreg').innerHTML, box: nodes.get('x:zk').sub.textContent};")
        self.assertIn('<span class="ok-t">yes</span>', r["z"])
        self.assertIn("3/3 serving · leader zk3", r["box"])

    def test_the_zookeeper_box_stays_clear_of_the_dispatch_links(self):
        # the proxy's dispatch links run along its row to x = 831 before turning down to the consumers
        # (left edge 846): a box there would read as messages passing through ZooKeeper
        r = self.run_page(message(T0), "const o = nodes.get('x:zk'); return {x: o.tx, w: o.w, h: o.h, box: o.sub.textContent, "
                                       "lines: [...o.sub.children].map(t => t.textContent)};")
        self.assertGreater(r["x"] - r["w"] / 2, 846)
        self.assertLessEqual(r["x"] + r["w"] / 2, 1000)
        self.assertEqual("".join(r["lines"]), r["box"])  # wrapped, never changed
        self.assertTrue(all(len(x.rstrip()) <= 20 for x in r["lines"]), r["lines"])
        self.assertIn("leader zk3 · ", r["lines"])  # broken at the separators
        self.assertEqual(r["h"], 44 + (len(r["lines"]) - 1) * 14)

    def test_a_frozen_page_drops_the_green_yes(self):
        r = self.run_page(message(T0), LATER.format(ms=10000) + "return {z: $('#zreg').innerHTML, box: nodes.get('x:zk').sub.textContent};")
        self.assertNotIn('<span class="ok-t">yes</span>', r["z"])
        self.assertIn("quorum evidence aged out", r["box"])

    # --- finding 4: one per-ledger evidence check for naming, counts, edges, tooltips and the drill-down
    @staticmethod
    def failed_reread(f, c):
        c["partitions"][0].update(ledger_error="metadata not re-read: timeout")
        d = c["internals"]["ledgers"][0]
        d["ledgers"][0].update(error="metadata not re-read: timeout")

    def test_failed_ledger_reread_is_history_everywhere(self):
        """The audit's reproduction: an old OPEN ledger carrying "metadata not re-read: timeout" stayed the
        named open ledger and drew ensemble edges."""
        r = self.run_page(with_frame(message(T0), self.failed_reread),
                          "return {chip: chips.get(0).tip.textContent, edge: edges.get('w:0:bookie-1').el.className, "
                          "bk: nodes.get('k:bookie-1').sub.textContent, btip: nodes.get('k:bookie-1').tip.textContent, "
                          "lg: $('#ledgers').textContent};")
        self.assertNotIn("Open ledger 7 (OPEN", r["chip"])
        self.assertIn("Open ledger not established now: the lab names ledger 7", r["chip"])
        self.assertIn("its latest re-read failed: metadata not re-read: timeout", r["chip"])
        self.assertIn("unk", r["edge"])
        self.assertIn("in ≥0 newest-ledger ensembles (+1 in metadata not current)", r["bk"])
        self.assertIn("p0: ledger 7 (OPEN in its metadata), metadata read 1.0s ago: NOT current", r["btip"])
        self.assertIn("open ledger not established now: the lab names 7", r["lg"])
        self.assertNotIn("7 (OPEN in its metadata, read", r["lg"])

    def test_c3_current_ledger_null_with_its_reason(self):
        def c3(f, c):
            self.failed_reread(f, c)
            c["partitions"][0].update(current_ledger=None, current_ledger_why="metadata of ledger 7 not re-read: timeout")
        r = self.run_page(with_frame(message(T0), c3), "return chips.get(0).tip.textContent;")
        self.assertIn("Open ledger not named: metadata of ledger 7 not re-read: timeout", r)
        self.assertIn("Newest ledger: ledger 7 (OPEN in its metadata), metadata read 1.0s ago: NOT current", r)

    def test_old_ledger_metadata_in_a_new_frame_is_history(self):
        # ownership re-read in the later frame (current), so only the ledger evidence is old
        r = self.run_page(message(T0), "return {chip: chips.get(0).tip.textContent, edge: edges.get('w:0:bookie-1').el.className};",
                          advanced(message(T0), 30, fresh_ownership))
        self.assertIn("Open ledger not established now", r["chip"])
        self.assertIn("older than 10s", r["chip"])
        self.assertIn("unk", r["edge"])
        r = self.run_page(message(T0), "return {chip: chips.get(0).tip.textContent, edge: edges.get('w:0:bookie-1').el.className};")
        self.assertIn("Open ledger 7 (OPEN in its metadata, read 1.0s ago)", r["chip"])
        self.assertNotIn("unk", r["edge"])

    # --- finding 11: unread inventories are unknown; an empty selection is no zero
    def test_startup_lists_are_unknown_not_zero(self):
        """The audit's reproduction: the lab's empty lists while it starts showed 0 bundles, 0 owned, 0 unowned."""
        def starting(f, c):
            c.update(partitions=[], bundles=[], readings={},
                     inventory={"partitions_known": False, "count": None, "error": None, "read_at": None})
        r = self.run_page(with_frame(message(T0), starting),
                          "return {c1: $('#ring .c1').textContent, c2: $('#ring .c2').textContent, leg: $('#ring-legend').textContent, "
                          "b: nodes.get('b:broker-1').sub.textContent, pill: $('#pill').textContent, lg: $('#ledgers').textContent};")
        self.assertEqual(r["c1"], "bundles unknown")
        self.assertNotIn("0 owned", r["c2"])
        self.assertNotIn("0 unowned", r["leg"])
        self.assertEqual(r["b"], "? partitions · ? bundles · ? msg/s in")
        self.assertIn("? partitions", r["pill"])

    def test_empty_selection_needs_a_known_inventory(self):
        """broker-2 owns nothing: "0 msg/s in" only when the partition list is known and current."""
        r = self.run_page(message(T0), "return nodes.get('b:broker-2').sub.textContent;")
        self.assertEqual(r, "0 partitions · 0 bundles · 0 msg/s in")
        failed = with_frame(message(T0), lambda f, c: c["inventory"].update(partitions_known=False, error="HTTP 503"))
        self.assertEqual(self.run_page(failed, "return nodes.get('b:broker-2').sub.textContent;"), "? partitions · 0 bundles · ? msg/s in")
        # a partition whose owner is unknown may be broker-2's: at least, and no rate
        unk = with_frame(message(T0), lambda f, c: c["partitions"][0].update(state="unknown", owner=None))
        self.assertEqual(self.run_page(unk, "return nodes.get('b:broker-2').sub.textContent;"), "≥0 partitions · 0 bundles · ? msg/s in")

    def test_backlog_total_is_unknown_or_labelled_partial(self):
        self.assertEqual(js("return backlogTotal([{n: 0, backlog: 3, fresh: true, stats_read_at: 99}], "
                            "{partitions_known: true, count: 1, read_at: 99}, 100, 4);"),
                         {"value": 3, "txt": "3 messages over all 1 partitions"})
        part = js("return backlogTotal([{n: 0, backlog: 3, fresh: true, stats_read_at: 99}, {n: 1, backlog: 0, fresh: false, stats_read_at: 50, stats_error: 'timeout'}], "
                  "{partitions_known: true, count: 3, read_at: 99}, 100, 4);")
        self.assertIsNone(part["value"])
        self.assertIn("partial: sum of 1 known of 3 partitions = 3", part["txt"])
        self.assertIn("p1: timeout", part["txt"])
        inv = js("return backlogTotal([{n: 0, backlog: 0, fresh: true, stats_read_at: 99}], "
                 "{partitions_known: false, count: null, error: 'HTTP 503', read_at: 40}, 100, 4);")
        self.assertIsNone(inv["value"])
        self.assertIn("partial: sum of 1 known of an unknown number of partitions = 0", inv["txt"])
        self.assertIn("the latest read failed (HTTP 503)", inv["txt"])
        self.assertIsNone(js("return backlogTotal([], undefined, 100, 4).value;"))
        r = self.run_page(with_frame(message(T0), lambda f, c: c["inventory"].update(partitions_known=False, error="HTTP 503")),
                          "renderCharts(); return $('#back-total').textContent;")
        self.assertIn("partial: sum of 1 known of an unknown number of partitions = 0", r)

    def test_list_state(self):
        self.assertFalse(js("return listState(undefined, 100, 4).read;"))
        self.assertEqual(js("return listState({read_at: 99, error: null}, 100, 4);"), {"read": True, "cur": True, "txt": "read 1.0s ago"})
        self.assertIn("the latest failed: x", js("return listState({read_at: 99, error: 'x'}, 100, 4).txt;"))

    # --- finding 12: consumer assignment expires at render time
    def test_assignment_is_history_when_not_current(self):
        """The audit's reproduction: after the connection expired to unknown, the client still showed its
        assigned partition."""
        r = self.run_page(message(T0), LATER.format(ms=30000) + "return $('#clients tr[data-name=consumer-1]').innerHTML;")
        self.assertIn("unknown now", r)
        self.assertIn("was p0 at the frame's read", r)
        self.assertNotIn('class="tchip"', r.split("</td>")[-2])
        old = advanced(message(T0), 30, lambda f, c: None)
        r = self.run_page(message(T0), "return $('#clients tr[data-name=consumer-1]').textContent;", old)
        self.assertIn("unknown now", r)
        r = self.run_page(message(T0), "return $('#clients tr[data-name=consumer-1]').innerHTML;")
        self.assertIn('class="tchip"', r)

    # --- finding 13: which identity fields disagreed, never a cause
    def test_mismatched_sample_fields(self):
        m = message(T0)
        m.update(samples_mismatched=3, samples_mismatched_fields={"epoch": 0, "key": 1, "seq": 2})
        r = self.run_page(m, "return $('#samples-mm').textContent;")
        self.assertIn("disagreed with it on key in 1, sequence in 2", r)
        self.assertNotIn("earlier lab process", r)
        m.pop("samples_mismatched_fields")
        self.assertIn("which identity fields disagreed is not reported", self.run_page(m, "return $('#samples-mm').textContent;"))
        self.assertNotIn("earlier lab process", LAB_HTML.read_text())

    # --- finding 17: journal states, exact
    def test_journal_states(self):
        st = page("return ['running', 'done', 'timeout', 'failed_to_start', 'interrupted', undefined].map(s => cmdState({state: s, rc: s === 'done' ? 2 : null, error: 'no docker', out: ''}).txt);")
        self.assertEqual(st, ["running: no exit code yet", "exit 2", "timed out: no exit code (no docker)", "failed to start: no docker",
                              "interrupted: the ops helper restarted while it ran, outcome unknown (no docker)",
                              "state not reported, no exit code"])
        h = page("return cmdsHtml([{line: 'docker ps', state: 'running', rc: null, seq: 3, rev: 3}]);")
        self.assertNotIn("did not finish", h)
        self.assertNotIn("did not finish", LAB_HTML.read_text())

    def test_group_label_shows_a_time_not_a_unix_number(self):
        g = page("return [groupTxt('zookeeper outage 1796659972'), groupTxt('my group')];")
        self.assertNotIn("1796659972", g[0])
        self.assertTrue(g[0].startswith("zookeeper outage started "))
        self.assertEqual(g[1], "my group")

    # --- finding 21: every interpolation into innerHTML is escaped
    def test_broker_fields_cannot_inject_markup(self):
        inj = '<i class="inj">x</i>'

        def poison(f, c):
            p = c["partitions"][0]
            p["subs"][0].update(permits=inj, unacked=inj)
            p["bundle"] = "0x00000000_0x80000000" + inj
            c["internals"]["zk_members"][0].update(epoch=inj, counter=inj)
            c["internals"]["ledgers"][0]["ledgers"][0]["segments"][0]["first_entry"] = inj
            c["faults"] = [{"label": "broker-2", "kind": "stop", "phase": "active", "since": T0 - 5, "until": T0 + 55, "seconds": 60,
                            "verified_at": T0 - 4, "verified": "exited", "errors": [], "errors_dropped": inj, "checks_dropped": inj,
                            "checks": [], "n_commands": inj, "error": "x", "next_try": T0 + 3}]
            f["trace"] = {"id": "a", "producer": "producer-1", "key": "k", "t_send": T0 - 1, "t_ack": T0 - 0.99, "result": "Ok",
                          "partition": inj, "ledger": inj, "entry": inj, "redeliveries_dropped": inj}
        m = with_frame(message(T0), poison)
        m["sub_types"] = ["Key_Shared", inj]
        m["events"] = [{"t": T0 - 1, "kind": "lab", "msg": inj}]  # "lab" is always shown
        code = ("renderLog();"
                "const tbl = cmdsHtml([{line: 'x', state: 'done', rc: 0, seq: inj, dur_s: inj}]);"
                "return {n: document.querySelectorAll('.inj').length, tbl, bad: SS.bad.n, wheel: $('#wheel-legend').textContent, "
                "trace: $('#trace').textContent, zk: $('#zreg').textContent, bench: $('#bench').textContent, log: $('#log').textContent};").replace("inj", json.dumps(inj))
        r = self.run_page(m, code)
        self.assertEqual(r["bad"], 0)  # the message was rendered, not rejected
        self.assertEqual(r["n"], 0)
        self.assertNotIn(inj, r["tbl"])
        for k in ("wheel", "trace", "zk", "bench", "log"):  # shown as text
            self.assertIn(inj, r[k], k)

    # --- run and ops contract additions
    def test_fault_effect_coverage_is_joint_and_per_label(self):
        fe = {"labels": ["bookie-1", "bookie-2"], "requested": [1010, 1060], "verified_from": 1015, "verified_to": 1030,
              "read_backs": 9, "rejected_future": 1, "covered": False, "why": "no read-back for 31 s",
              "bad": {"label": "bookie-2", "at": 1031, "ok": None, "detail": "no read-back for 31 s"}, "cut": None,
              "per_label": {"bookie-1": {"verified_from": 1011, "verified_to": 1050, "read_backs": 5, "rejected_future": 0, "bad": None, "ended": 1060},
                            "bookie-2": {"verified_from": 1015, "verified_to": 1030, "read_backs": 4, "rejected_future": 1,
                                         "bad": {"label": "bookie-2", "at": 1031, "ok": None, "detail": "no read-back for 31 s"}, "ended": None}}}
        rel = "t => isNum(t) ? `+${(t - 1000).toFixed(1)} s` : 'unknown'"
        h = page(f"return faultEffectHtml({json.dumps(fe)}, {rel});")
        self.assertIn("no: no read-back for 31 s", h)
        self.assertIn("inconclusive", h)
        self.assertIn("joint: every fault at once", h)
        self.assertIn("+15.0 s to +30.0 s", h)
        self.assertIn("+11.0 s to +50.0 s", h)  # bookie-1's own coverage
        self.assertIn("not known to be held", h)
        self.assertIn("1 dated after the list that showed them", h)
        fe2 = dict(fe, assumption="in place at read-backs at most 10 s apart; continuity between them assumed",
                   history="not read: timed out")
        h2 = page(f"return faultEffectHtml({json.dumps(fe2)}, {rel});")
        self.assertIn("Assumed, not measured", h2)
        self.assertIn("continuity between them assumed", h2)
        self.assertIn("not read: timed out", h2)
        self.assertIn("never verified", page("return faultEffectHtml({covered: true, per_label: {a: {}}}, t => String(t));"))
        self.assertIn("Not recorded", page("return faultEffectHtml(null, t => t);"))

    def test_pen_grows_with_its_chips_and_keeps_the_bookies_below(self):
        # live: all 33 partitions in the pen overflowed it onto the bookie lane
        m = message(T0)
        f = m["frames"][-1]
        p0 = f["cluster"]["partitions"][0]
        f["cluster"]["partitions"] = [{**p0, "n": n, "owner": None, "last_owner": None, "state": "unowned"} for n in range(33)]
        r = self.run_page(m, "const pen = nodes.get('x:pen'); return {h: pen.h, bottom: pen.ty + pen.h / 2, "
                             "laneK: Number($('#lane-k').getAttribute('y'))};")
        self.assertGreaterEqual(r["h"], 66 + 5 * 30)
        self.assertLess(r["bottom"], r["laneK"] - 12)

    def test_hover_focus_survives_crossing_a_gap(self):
        # leaving a chip does not un-dim the map at once; entering the next one cancels the clear
        self.assertEqual(page("setFocus({p: 1}); setFocus(null); return JSON.stringify(focus);"), '{"p":1}')
        self.assertEqual(page("setFocus({p: 1}); setFocus(null); setFocus({p: 2}); return JSON.stringify(focus);"), '{"p":2}')

    def test_decorations_do_not_take_the_pointer(self):
        # message dots passing under a resting cursor must not end a box's hover (whole-map flicker)
        html = LAB_HTML.read_text()
        self.assertRegex(html, r"#g-edges, #g-lanes, #g-dots, #g-fx[^{]*\{ pointer-events: none; \}")

    def test_last_known_label_keeps_the_brokers_box(self):
        self.assertEqual(page('return baseName("broker-2 (last known)");'), "broker-2")
        self.assertEqual(page('return baseName("broker-2");'), "broker-2")
        got = json.loads(page('frames.length = 0; frames.push({t: 1, cluster: {brokers: ["broker-1", "broker-2"]}});'
                              'return JSON.stringify(recent({t: 2, cluster: {brokers: ["broker-1 (last known)", "broker-2"]}}, "brokers"));'))
        self.assertEqual([(b["name"], b["live"]) for b in got], [("broker-1 (last known)", True), ("broker-2", True)])

    def test_phase_took_is_the_monotonic_one(self):
        rec = {"id": "r1", "title": "t", "state": "done", "started": 1000, "ended": 1100,
               "phases": [{"name": "observe", "started": 1000, "ended": 1050, "took_s": 30.0, "outcome": "ok"},
                          {"name": "after", "started": 1050, "ended": 1060, "outcome": "ok"}]}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("<td>30.0 s</td>", h)
        self.assertIn("10.0 s (wall clock)", h)

    def test_check_gaps_break_the_verified_part(self):
        x = {"since": 10, "phase": "active", "verified_at": 11,
             "checks": [{"at": 11, "ok": True}, {"at": 20, "ok": True}, {"at": 90, "ok": True}],
             "check_gaps": [{"from": 25, "to": 85, "s": 60, "why": "ops helper restarted"}]}
        sp = js(f"return faultSpan({json.dumps(x)}, 100);")
        self.assertEqual(sp["verified"], [11, 20])  # never joined across the gap to 90
        self.assertEqual(sp["segs"], [[11, 20]])  # as the runner: coverage ends at the gap, never taken up again
        self.assertTrue(sp["bad"])
        self.assertIn("(60 s): ops helper restarted", sp["how"])
        # older read-backs dropped: the injection is never joined to the kept ones
        x2 = {"since": 10, "verified_at": 11, "checks": [{"at": 50, "ok": True}, {"at": 60, "ok": True}], "checks_dropped": 3,
              "check_gaps": [{"from": 10, "to": 50, "s": None, "why": "3 older read-backs not kept"}]}
        self.assertEqual(js(f"return faultSpan({json.dumps(x2)}, 100).segs;"), [[50, 60]])
        x["checks"] = None
        x["check"] = {"at": 90, "ok": True}  # an older helper's single check: one instant, no interval
        self.assertIsNone(js(f"return faultSpan({json.dumps(x)}, 100).verified;"))

    def test_interrupted_journal_entry_and_save_errors(self):
        h = page("return cmdsHtml([{line: 'docker stop x', state: 'interrupted', rc: null, error: 'ops restarted', persist_error: 'disk full'}]);")
        self.assertIn("interrupted: the ops helper restarted while it ran, outcome unknown (ops restarted)", h)
        self.assertIn("not saved to the journal file: disk full", h)
        self.assertNotIn("exit", h)
        o = {"journal_store": {"path": "/state/journal.jsonl", "error": "No space left", "error_at": 1000, "failures": 3, "load_error": None}}
        h = page(f"meta.ops = true; return opsStateHtml({json.dumps(o)});")
        self.assertIn("command journal cannot be saved (/state/journal.jsonl): No space left", h)
        self.assertIn("3 failed saves", h)

    def test_observer_round4_fields_are_shown(self):
        def f(fr, c):
            fr["invalid"] = ["cluster.partitions[0].rate_in"]
            c["partitions"][0]["subs"][0].update(permits=None, error="permits: not an integer")
            c["internals"]["ledger_coverage"] = {"listed": 3, "unresolved": 1, "pending": 1, "listed_at": T0 - 1, "read_this_pass": 1,
                                                 "reads_per_pass": 50, "oldest_unresolved_s": 12.25,
                                                 "queues": {"discovery": {"queued": 1, "read_this_pass": 0, "waiting": 1, "oldest_wait_s": 12.25}}}
        m = with_frame(message(T0), f)
        m["series"] = [{"t": T0 - 1, "pub_p99": None, "invalid": ["pub_p99"]}]
        m["delivery"] = dict(m.get("delivery") or {}, e2e_unmeasured=7)
        r = self.run_page(m, "modePill(); return {mode: $('#mode').textContent, wheel: $('#wheel-legend').textContent, "
                             "tip: nodes.get('c:consumer-1').tip.textContent, dc: $('#dc-tiles').textContent, lg: $('#ledgers').textContent};")
        self.assertIn("non-finite values, shown as unknown: cluster.partitions[0].rate_in", r["mode"])
        self.assertIn("1 chart second had non-finite values, shown as no reading (pub_p99)", r["mode"])
        self.assertIn("permits: not an integer", r["wheel"])
        self.assertIn("permits: not an integer", r["tip"])
        self.assertIn("not timed end to end", r["dc"])
        self.assertIn("oldest unplaced ledger has waited 12s", r["lg"])
        self.assertIn("discovery 1 queued, 0 read this pass, 1 waiting (oldest 12s)", r["lg"])

    # --- finding 25: a replayed frame uses its own data and time
    def test_replay_uses_the_frames_own_time_and_no_present_only_state(self):
        def failing(f, c):
            c["faults"] = [{"label": "broker-2", "kind": "stop", "phase": "failed", "since": T0 - 5, "until": T0 - 1, "seconds": 4,
                            "verified_at": T0 - 4, "verified": "exited", "errors": [], "error": "docker timed out", "next_try": T0 + 10, "next_try_in_s": 10.0}]
        first = with_frame(message(T0), failing)
        first["versions"] = {"containers": [{"name": "pulsar-crashlab-proxy-1", "status": "exited"}]}
        later = advanced(first, 100, lambda f, c: c.update(faults=[]))
        for v in later["frames"][0]["cluster"]["sources"].values():
            v.update(age=0.3, stale=False, read_at=T0 + 100 - 0.3)
        r = self.run_page(first, "goTo(0); return {bench: $('#bench').textContent, px: nodes.get('x:proxy').sub.textContent};", later)
        self.assertIn("next try in 9.7 s", r["bench"])
        self.assertIn("not recorded with past frames", r["px"])
        self.assertNotIn("exited", r["px"])
        self.assertIn("Proxy containers are read only for the present", r["bench"])
        r = self.run_page(first, "return nodes.get('x:proxy').sub.textContent;", later)
        self.assertIn("proxy-1 exited", r)

    # --- C1 and the class sweep: no evidence time is re-stamped
    def test_source_read_time_and_fault_timer(self):
        self.assertEqual(js("return srcReadAt({age: 4, read_at: 95.7}, 100);"), 95.7)
        self.assertEqual(js("return srcReadAt({age: 4}, 100);"), 96)
        # `left` was counted when the list was read: aged from then, never shown as read now
        self.assertEqual(js("return faultLeft({left: 50, deadline_in_s: 50}, true, {age: 10}).s;"), 40)
        self.assertIsNone(js("return faultLeft({left: 50}, true, {age: null});"))
        self.assertNotIn("stampFrame", LAB_HTML.read_text())
        self.assertNotIn(".frame_t =", LAB_HTML.read_text())

    def test_unread_brokers_are_not_none(self):
        def starting(f, c):
            c.update(brokers=[], bookies=[])
            for v in c["sources"].values():
                v.update(age=None, read_at=None, stale=True)
        r = self.run_page(with_frame(message(T0), starting), "return $('#bench').textContent;")
        self.assertIn("Not read yet: the admin API has not answered, so which brokers exist is unknown", r)
        self.assertNotIn("None observed.", r.split("ZooKeeper")[0])


def sample(n: int, **kw) -> dict:
    """A finished sample (samples.py shape): its wall times are for correlation; ack_ms and recv_ms time it."""
    return {"id": f"sab-{n}", "t_send": T0 - 1, "producer": "producer-1", "key": "k", "mode": "direct", "partition": 0,
            "ledger": 7, "entry": 1, "owner": "broker-1", "owner_state": "owned", "owner_read_at": T0 - 1.2, **OWN_FIELDS,
            "t_ack": T0 - 0.99, "ack_ms": 10.0, "result": "Ok", "t_recv": T0 - 0.98, "recv_ms": 20.0, "consumer": "consumer-1",
            "t_cack": T0 - 0.97, "cack_ms": 30.0, "acked_delivery": 0, "ensemble": ["bookie-1"], "status": "complete", **kw}


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round5Test(unittest.TestCase):
    """Audit round 4: monotonic durations, one ownership check, current ledger membership, replay
    invalidating live animation, end-to-end reasons, source generations."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 5: durations are the backend's monotonic ones, never wall-clock differences
    def test_trace_uses_measured_durations_not_wall_differences(self):
        """The audit's reproduction: t_send=1000, t_ack=900, ack_ms=12 showed -100000 ms; the timeline clamped it to 0."""
        tr = "{producer: 'p', key: 'k', t_send: 1000, t_ack: 900, ack_ms: 12, result: 'Ok', t_recv: 1500, recv_ms: 15, t_cack: 1, cack_ms: 16}"
        v = js(f"return traceView({tr}, 1001);")
        self.assertEqual([x["ms"] for x in v["steps"] if x["ms"] is not None], [0, 12, 15, 16])
        txt = " ".join(x["text"] for x in v["steps"])
        self.assertIn("after <b>12 ms</b>", txt)
        self.assertIn("<b>15 ms</b> after the send", txt)
        self.assertNotIn("-100000", txt)
        self.assertNotIn("500000", txt)
        tl = js(f"return traceTimeline({tr});")
        self.assertEqual((tl["ack"], tl["recv"], tl["cack"], tl["end"]), (12, 15, 16, 16))

    def test_a_missing_duration_is_unknown(self):
        v = js("return traceView({producer: 'p', key: 'k', t_send: 100, t_ack: 100.5, result: 'Ok', t_recv: 100.6}, 101);")
        self.assertEqual([x["ms"] for x in v["steps"] if x["ms"] is not None], [0])
        txt = " ".join(x["text"] for x in v["steps"])
        self.assertIn("a time not measured (no monotonic duration recorded)", txt)
        self.assertIn("the time from the send was not measured", txt)
        self.assertNotIn("500 ms", txt)
        self.assertFalse(v["replay"])  # the schematic replay has no measured receipt to be timed by
        tl = js("return traceTimeline({t_send: 100, t_ack: 100.5, t_recv: 100.6});")
        self.assertIsNone(tl["ack"])
        self.assertIsNone(tl["k"])

    def test_redeliveries_use_their_own_durations(self):
        tr = ("{producer: 'p', key: 'k', t_send: 100, t_ack: 100.01, ack_ms: 10, result: 'Ok', t_recv: 100.02, recv_ms: 20, cack_error: 'x', "
              "redeliveries: [{n: 1, consumer: 'c2', t_recv: 50, recv_ms: 700, t_cack: 51, cack_ms: 900}, "
              "{n: 2, consumer: 'c3', t_recv: 60, recv_ms: 800, t_cack: 40, cack_ms: 850}]}")
        v = js(f"return traceView({tr}, 101);")
        txt = " ".join(x["text"] for x in v["steps"])
        self.assertIn("Delivered again (#1) to <b>c2</b> after <b>700 ms</b>; acknowledged after <b>900 ms</b>", txt)
        # the first acknowledgement by measured duration (#2 at 850 ms), not by the wall t_cack
        self.assertEqual(v["state"], "complete: acknowledged on redelivery #2")
        self.assertEqual(js("return ackedDelivery({redeliveries: [{n: 1, t_cack: 1, cack_ms: 900}, {n: 2, t_cack: 9, cack_ms: 850}]});"), 2)
        # two acknowledged redeliveries, one without a duration: which came first is not measured
        self.assertEqual(js("return ackedDelivery({redeliveries: [{n: 1, t_cack: 1, cack_ms: 900}, {n: 2, t_cack: 9}]});"), "?")
        self.assertIn("which one first is not measured",
                      js("return traceView({t_send: 1, t_ack: 1.1, ack_ms: 100, result: 'Ok', t_recv: 1.2, recv_ms: 200, "
                         "redeliveries: [{n: 1, t_cack: 3}, {n: 2, t_cack: 4}]}, 5).state;"))

    def test_sample_animation_is_timed_by_ack_ms(self):
        hop = "playSample({s}); return {{hop: dots[0].hop, cls: dots[0].el.getAttribute('class'), fx: [...document.querySelectorAll('#g-fx text')].map(e => e.textContent)}};"
        # wall times say 5 s from send to receipt; the measured duration says 12 ms: the dot is timed by 12 ms
        a = self.run_page(message(T0), hop.format(s=json.dumps(sample(1, t_ack=T0 + 4, owner_read_at=T0 + 3.9, lock_at=T0 + 3.8, bundle_read_at=T0 + 3.9, ack_ms=12.0))))
        b = self.run_page(message(T0), hop.format(s=json.dumps(sample(1, t_ack=T0 - 0.99, ack_ms=40.0))))
        self.assertAlmostEqual(a["hop"] / b["hop"], 12 / 40, places=3)
        self.assertNotIn("unk", a["cls"])
        u = self.run_page(message(T0), hop.format(s=json.dumps(sample(1, ack_ms=None))))
        self.assertIn("unk", u["cls"])
        self.assertNotIn("slow", u["cls"])  # untimed is not "slower than drawn"
        self.assertIn("receipt time not measured: drawn untimed", u["fx"])

    def test_samples_play_in_send_order_spread_evenly(self):
        later = sample(2, t_send=T0 - 5)  # picked second, its wall send time earlier: the wall clock stepped
        first = sample(1, t_send=T0 - 1)
        nxt = advanced(message(T0), 1, lambda f, c: f.update(samples=[later, first]))
        r = self.run_page(message(T0), "const got = []; playSample = s => got.push(s.id); "
                                       "const ts = __held.timeouts.slice(-2); ts.forEach(x => x.fn()); return {got, ms: ts.map(x => x.ms)};", nxt)
        self.assertEqual(r["got"], ["sab-1", "sab-2"])
        self.assertEqual(r["ms"], [0, 500])

    # --- finding 12: replay invalidates pending live animation
    def test_pending_live_samples_do_not_animate_over_replay(self):
        """The audit's reproduction: schedule a live sample, select an older frame, run the pending callback."""
        nxt = advanced(message(T0), 1, lambda f, c: f.update(samples=[sample(1)]))
        go = ("const pend = __held.timeouts.slice(-1); {pre}"
              "pend.forEach(x => x.fn()); for (let i = 0; i < 2; i++) {{ __clock.ms += 50; loop(__clock.ms); }}"
              "return {{dots: dots.length, fx: document.querySelectorAll('#g-fx text').length, gen: liveGen}};")
        live = self.run_page(message(T0), go.format(pre=""), nxt)
        self.assertGreater(live["dots"], 0)
        replay = self.run_page(message(T0), go.format(pre="goTo(0);"), nxt)
        self.assertEqual(replay["dots"], 0)
        self.assertEqual(replay["fx"], 0)
        # back to live before the callback runs: it still belongs to an older generation
        back = self.run_page(message(T0), go.format(pre="goTo(0); goTo(frames.length - 1);"), nxt)
        self.assertEqual(back["dots"], 0)

    def test_entering_replay_clears_live_dots_and_their_continuations(self):
        r = self.run_page(message(T0), f"playSample({json.dumps(sample(1, ack_ms=1.0))}); const before = dots.length; "
                          "const done = dots[0].done; goTo(0); const mid = dots.length; done(); "
                          "return {before, mid, after: dots.length, fx: document.querySelectorAll('#g-fx text').length};",
                          advanced(message(T0), 1))
        self.assertGreater(r["before"], 0)
        self.assertEqual((r["mid"], r["after"], r["fx"]), (0, 0, 0))

    # --- finding 6: one ownership check behind text, colours, positions, counts and legends
    OWN = ("return {tip: chips.get(0).tip.textContent, at: chips.get(0).owner, cls: chips.get(0).g.className, "
           "b: nodes.get('b:broker-1').sub.textContent, leg: $('#ring-legend').textContent, c2: $('#ring .c2').textContent, "
           "fill: $('#ring .arc').style.fill, arc: $('#ring .arc title').textContent, mark: $('#ring g.hlable title').textContent, "
           "pen: nodes.get('x:pen').title.textContent};")

    def test_current_ownership_is_present_tense(self):
        r = self.run_page(message(T0), self.OWN)
        self.assertTrue(r["tip"].startswith("p0: owned by broker-1"), r["tip"])
        self.assertEqual(r["at"], "broker-1")
        self.assertIn("broker-1 1 bundles", r["leg"])
        self.assertIn("1 partitions", r["b"])
        self.assertNotIn("not current", r["leg"] + r["c2"])

    def test_old_ownership_is_history_everywhere(self):
        """The audit's reproduction: old admin/claim evidence kept saying "owned by broker-1", with exact counts."""
        r = self.run_page(message(T0), LATER.format(ms=30000) + self.OWN)
        for k in ("tip", "arc", "mark"):
            self.assertNotRegex(r[k], r"^(p0: )?owned by", k)
            self.assertIn("ownership NOT current", r[k])
            self.assertIn("As last read, history: owned by broker-1", r[k])
        self.assertIn("the admin source's last good read was", r["tip"])
        self.assertEqual(r["at"], "pen")
        self.assertIn("unknown", r["cls"])
        self.assertIn("owner not confirmed now", r["pen"])
        self.assertNotIn("broker-1 1 bundles", r["leg"])
        self.assertIn("ownership not current", r["leg"])
        self.assertNotIn("1 partitions", r["b"])
        self.assertIn("≥0", r["b"].split("·")[1])  # bundles: none counted, some undetermined
        self.assertEqual(r["fill"], "#161a22")
        self.assertIn("bundle list not current", r["c2"])
        self.assertNotIn("1 owned", r["c2"])

    def test_an_old_claim_or_lock_is_not_current_ownership(self):
        def old_claim(f, c):
            c["partitions"][0].update(claim_read_at=T0 - 60)
            c["bundles"][0].update(claim_read_at=T0 - 60)
        r = self.run_page(with_frame(message(T0), old_claim), self.OWN)
        self.assertIn("the claim: last read 60s ago, older than 6s", r["tip"])
        self.assertIn("0 owned at current readings · 1 not current", r["c2"])
        self.assertEqual(r["at"], "pen")
        self.assertNotIn("broker-1 1 bundles", r["leg"])

        def old_lock(f, c):  # lock_known was true when the lab compared; the dump is 10 s old now
            c["partitions"][0].update(lock_read_at=T0 - 10)
            c["bundles"][0].update(lock_read_at=T0 - 10)
        r = self.run_page(with_frame(message(T0), old_lock), self.OWN)
        self.assertIn("ZooKeeper's lock: the dump last read 10s ago, older than 6s", r["tip"])
        self.assertIn("that dump is not current", r["tip"])
        self.assertEqual(r["at"], "pen")
        self.assertEqual(r["fill"], "#161a22")

        def no_lock(f, c):
            c["partitions"][0].update(lock_known=False, lock_read_at=None)
        r = self.run_page(with_frame(message(T0), no_lock), self.OWN)
        self.assertIn("ZooKeeper's lock not read", r["tip"])
        self.assertEqual(r["at"], "pen")

    def test_own_ev_states(self):
        ctx = "{admin: {stale: false, age: 0.3, stale_after: 4}, adminMax: 4}"
        self.assertTrue(js(f"return ownEv({{state: 'unowned', ownership_read_at: 99}}, 100, {ctx}).cur;"))
        old = js(f"return ownEv({{state: 'unowned', ownership_read_at: 90}}, 100, {ctx});")
        self.assertFalse(old["cur"])
        self.assertIn("the ownership pass: last read 10s ago, older than 4s", old["why"])
        self.assertIsNone(js(f"return ownEv({{state: 'silent', owner: 'b1', ownership_read_at: 90}}, 100, {ctx}).home;"))
        self.assertEqual(js(f"return ownEv({{state: 'silent', owner: 'b1', ownership_read_at: 99}}, 100, {ctx}).home;"), "b1")
        self.assertIn("freshness is not reported", js("return ownEv({state: 'unowned'}, 100, {}).why;"))
        self.assertTrue(js(f"return ownEv({{state: 'weird'}}, 100, {ctx}).unknown;"))
        # a claim dated after the present is not current: the clocks disagree (C45)
        self.assertIn("the clocks disagree", js(f"return ownEv({{state: 'owned', owner: 'b1', claim_read_at: 105, lock_known: true, lock_read_at: 99}}, 100, {ctx}).why;"))
        h = js(f"return ownText({{n: 3, state: 'unowned', ownership_read_at: 50}}, 100, ownEv({{state: 'unowned', ownership_read_at: 50}}, 100, {ctx}));")
        self.assertTrue(h.startswith("p3: ownership NOT current"), h)
        self.assertIn("As last read, history: unowned", h)

    # --- finding 7: "none" and counts need a current membership list
    def test_old_closed_metadata_cannot_establish_none(self):
        """The audit's reproduction: CLOSED metadata read at 1, rendered at 1000 with a 10 s limit, still said none."""
        d = ("{n: 0, read_at: LR, error: null, current_ledger: null, current_ledger_why: 'newest ledger 7 is CLOSED in its metadata', "
             "current_ledger_read_at: 1, ledger_count: 1, ledgers_seen: 1, unresolved: 0, ledgers: [{id: 7, state: 'CLOSED', read_at: 1}]}")
        old = js(f"return openLedgerTxt({d.replace('LR', '1')}, 1000, 10);")
        self.assertTrue(old["txt"].startswith("unknown"), old)
        self.assertIn("ledger list (membership): last read", old["txt"])
        # a current list: the CLOSED ledger's own old metadata still says CLOSED (immutable), so "none" holds
        self.assertTrue(js(f"return openLedgerTxt({d.replace('LR', '999')}, 1000, 10).txt;").startswith("none"))
        # finding 8 (round 5): an old listing is no lower bound now (ledgers get deleted)
        self.assertEqual(js(f"return ledgerCountTxt({d.replace('LR', '1')}, 1000, 10);"),
                         {"n": 1, "txt": "1 at the last listing; current count unknown", "complete": False, "hist": True})
        self.assertEqual(js(f"return ledgerCountTxt({d.replace('LR', '999')}, 1000, 10).txt;"), "1")
        self.assertTrue(js("return openLedgerTxt({read_at: 1, ledger_count: 0, ledgers: []}, 1000, 10).txt;").startswith("unknown"))

    def test_retained_open_box_and_cursor_absence(self):
        get = "return {open: document.querySelectorAll('#ledgers .ledger.open').length, txt: $('#ledgers').textContent};"
        r = self.run_page(message(T0), get)
        self.assertEqual(r["open"], 1)
        self.assertIn("No cursor ledger found in the metadata.", r["txt"])
        r = self.run_page(message(T0), LATER.format(ms=30000) + "renderLedgers(lastRendered);" + get)
        self.assertEqual(r["open"], 0)
        self.assertIn("OPEN as last read, not current", r["txt"])
        self.assertIn("membership is not resolved", r["txt"])
        self.assertIn("1 at the last listing; current count unknown", r["txt"])
        self.assertNotIn("at least", r["txt"])
        self.assertNotIn("No cursor ledger found in the metadata.", r["txt"])

        def unresolved(f, c):
            c["internals"]["ledgers"][0].update(unresolved=2, ledger_count=None, error="2 of 3 listed ledgers could not be placed")
        r = self.run_page(with_frame(message(T0), unresolved), get)
        self.assertIn("No cursor ledger found among the ledgers placed; membership is not resolved (2 of 3 listed", r["txt"])

    # --- finding 18: the reasons the lab gives, and nothing more
    def test_e2e_unmeasured_reasons(self):
        r = js("return e2eUnmeasured({foreign_process: 2, no_monotonic_stamp: 1, clock_went_backwards: 0});")
        self.assertEqual(r["n"], 3)
        self.assertIn("2: its epoch id is not this lab process's", r["txt"])
        self.assertIn("1: its payload carried no monotonic send stamp", r["txt"])
        self.assertNotIn("negative", r["txt"])
        self.assertNotIn("earlier process", r["txt"])
        self.assertIn('reason "other" (not known to this page)', js("return e2eUnmeasured({other: 1}).txt;"))
        self.assertIn("reasons are not reported", js("return e2eUnmeasured(4).txt;"))
        m = message(T0)
        m["delivery"]["e2e_unmeasured"] = {"foreign_process": 0, "no_monotonic_stamp": 0, "clock_went_backwards": 5}
        r = self.run_page(m, "return [...document.querySelectorAll('#dc-tiles .tile')].filter(e => /end to end/.test(e.textContent)).map(e => e.title);")
        self.assertEqual(len(r), 1)
        self.assertIn("5: receive minus send on the monotonic clock came out negative", r[0])
        self.assertNotIn("earlier process", LAB_HTML.read_text())

    # --- C11: each source's generation in its tooltip
    def test_source_generation_in_the_tooltip(self):
        m = with_frame(message(T0), lambda f, c: f.update(generation={"admin": 41}))
        r = self.run_page(m, "return [...document.querySelectorAll('#sources .src')].map(e => e.title);")
        self.assertTrue(any("Reading generation 41." in x for x in r))
        self.assertTrue(any("Reading generation not reported." in x for x in r))
        self.assertFalse(any("generation" in x for x in self.run_page(message(T0), "return [...document.querySelectorAll('#sources .src')].map(e => e.title);")))


class Round8Test(unittest.TestCase):
    """Audit round 7, page side: backlog read times (C28), an error reply's own mutated (C29), each
    session's connection by its own read, longest vs tail stall (C30), nonzero durations, recordedOwner's
    claim error, stale text."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 3 (C28): a backlog is aged from its own read, not from the point that republished it
    def test_backlog_dated_by_its_own_read(self):
        """The audit's reproduction: one broker reading republished at every tick looked new at each."""
        bl = "{key: 'backlog', prec: true}"
        v = js(f"return pointVal({{t: 100, backlog: 40, backlog_precise: true, backlog_from: 95, backlog_to: 96, backlog_gen: 7}}, {bl}, '', 100);")
        self.assertIn("read 4.0s ago", v)
        self.assertIn("its partitions were read over 1.0s", v)
        self.assertIn("admin generation 7", v)
        one = js(f"return pointVal({{t: 100, backlog: 40, backlog_precise: false, backlog_from: 96, backlog_to: 96, backlog_gen: 7}}, {bl}, '', 100);")
        self.assertIn("~40 (an estimate; read 4.0s ago", one)
        self.assertNotIn("read over", one)
        self.assertIn("read time not recorded", js(f"return pointVal({{t: 100, backlog: 40, backlog_precise: true}}, {bl}, '', 100);"))
        # on the page: four points published T0-3..T0, all carrying the reading from T0-6
        m = message(T0)
        m["series"] = [{"t": T0 - i, "dt": 1.0, "acked": 5.0, "errors": 0.0, "inflight": 0, "backlog": 40, "backlog_precise": True,
                        "backlog_from": T0 - 6.5, "backlog_to": T0 - 6, "backlog_gen": 3, "unconsumed": 0} for i in (3, 2, 1, 0)]
        r = self.run_page(m, "CH.hoverT = %s; CH.hoverIn = 'c-back'; renderCharts(); return $('#c-back .tip').textContent;" % T0)
        self.assertIn("read 6.0s ago", r)
        self.assertIn("admin generation 3", r)
        leg = self.run_page(m, "renderCharts(); return $('#c-back .legend').textContent;")
        self.assertIn("(read 6.0s ago)", leg)
        # the evidence table: start and end values say when they were read (backlog_start_t/_end_t from backlog_to)
        h = page("return backlogQ({backlog_start: 5, backlog_precise: true, backlog_start_t: 0}, 'backlog_start');")
        self.assertTrue(h.startswith("5 (read at "))

    # --- finding 5 (C29): what an error changed comes from its reply's mutated, never from the status
    def test_error_text_from_mutated(self):
        inst = page("return httpErr(409, {error: 'fault instance changed: expected 1:2, found 1:3', mutated: false});")
        self.assertIn("the fault's instance changed (not another change in progress)", inst)
        self.assertIn("nothing was changed", inst)
        self.assertNotIn("try again", inst)
        unk = page("return httpErr(409, {error: 'a lifecycle change is in progress', mutated: null});")
        self.assertIn("whether anything changed is not known", unk)
        self.assertNotIn("nothing", unk)
        self.assertIn("whether anything changed is not known", page("return httpErr(409, {error: 'x'});"))
        self.assertIn("it changed something, then failed", page("return httpErr(400, {error: 'x', mutated: true});"))
        self.assertNotIn("changed", page("return httpErr(404, {error: 'not found'}, false);"))
        # api() keeps the reply's mutated on the error it throws
        got = page("globalThis.fetch = async () => ({ok: false, status: 409, json: async () => ({error: 'producers paused, then refused', mutated: true})});\n"
                   "return api('/api/workload', {producers: 2}).then(() => null, e => ({msg: e.message, mutated: e.mutated, status: e.status}));")
        self.assertEqual((got["mutated"], got["status"]), (True, 409))
        self.assertIn("it changed something, then failed", got["msg"])
        nojson = page("globalThis.fetch = async () => ({ok: false, status: 502, json: async () => { throw new Error('x'); }});\n"
                      "return api('/api/action', {}).then(() => null, e => ({msg: e.message, mutated: e.mutated === undefined ? 'missing' : e.mutated}));")
        self.assertEqual(nojson["mutated"], "missing")
        self.assertIn("whether anything changed is not known", nojson["msg"])
        # the fault panel: a 409 whose reply says null is not "nothing done", nor drawn as the mild "busy"
        r = page("lastAct = {t: 1, what: 'inject', ok: false, status: 409, j: {error: 'fault instance changed: expected 1:2, found none', mutated: null}};"
                 " renderLastAct(); return {txt: $('#f-msg').textContent, cls: $('#f-msg').className};")
        self.assertIn("whether anything changed is not known", r["txt"])
        self.assertNotIn("busy", r["cls"])
        r = page("lastAct = {t: 1, what: 'inject', ok: false, status: 409, j: {error: 'refused while a barrier is held', mutated: false}};"
                 " renderLastAct(); return {txt: $('#f-msg').textContent, cls: $('#f-msg').className};")
        self.assertIn("nothing was changed", r["txt"])
        self.assertIn("busy", r["cls"])
        r = page("lastAct = {t: 1, what: 'restore', ok: false, j: {error: 'request failed: network'}}; renderLastAct(); return $('#f-msg').textContent;")
        self.assertIn("whether anything changed is not known", r)
        self.assertIn("it changed something, then failed", js("return interventionTxt({outcome: 'failed', mutated: true, path: '/api/fault'}, 0);"))

    # --- finding 8: each session's connection by its own read; not current is "unknown now"
    def test_connection_dated_by_each_session(self):
        """The audit's reproduction: a session listed by the third member was dated by the first member's
        (earliest) list; a ten-second-old reading still said "session connected"."""
        ev = js("return regConnEv({connected: true, connected_by: 'zk3', connected_at: 99}, {conns_read_at: 90, conns_member: ['zk1', 'zk2', 'zk3']}, 100, 3);")
        self.assertTrue(ev["cur"])
        self.assertIn("listed by zk3's connection list, read 1.0s ago", ev["txt"])
        old = js("return regConnEv({connected: true, connected_by: 'zk1', connected_at: 90}, {conns_read_at: 90}, 100, 3);")
        self.assertFalse(old["cur"])
        self.assertTrue(old["txt"].startswith("connection unknown now; last observed connected"))
        # absence: by the aggregate's earliest list, and not current when a member's list is missing
        gone = js("return regConnEv({connected: false, conns_from: 98.5, conns_to: 99}, {conns_read_at: 99, conns_member: ['zk1', 'zk2'], conns_err: null}, 100, 3);")
        self.assertTrue(gone["cur"])
        self.assertIn("not listed in the connection lists read (zk1, zk2) over [", gone["txt"])
        self.assertNotIn("disconnected", gone["txt"])
        part = js("return regConnEv({connected: false}, {conns_read_at: 99, conns_err: 'zk3 could not be asked'}, 100, 3);")
        self.assertFalse(part["cur"])
        self.assertIn("connection unknown now", part["txt"])
        st = js("return sessionState({expire: 130, connected: true}, 99, '', 100, regConnEv({connected: true, connected_by: 'zk2', connected_at: 90}, {}, 100, 3)).text;")
        self.assertNotIn("session connected", st)
        self.assertIn("connection unknown now; last observed connected (listed by zk2's connection list, last read 10s ago", st)
        self.assertIn("recorded expiry in 30.0 s", st)

        def silent(f, c):
            c["down"] = {"broker-2": T0 - 5}
            c["zk"]["regs"]["broker-2"].update(connected=True, connected_by="zk2", connected_at=T0 - 10)
        r = self.run_page(with_frame(message(T0), silent), "loop(__clock.ms); return {tip: nodes.get('b:broker-2').tip.textContent, sub: nodes.get('b:broker-2').sub.textContent};")
        self.assertNotIn("session connected", r["tip"])
        self.assertIn("connection unknown now; last observed connected (listed by zk2's connection list", r["tip"])
        self.assertIn("connection unknown now", r["sub"])
        # current: the session's own member and time
        def listed(f, c):
            c["down"] = {"broker-2": T0 - 5}
            c["zk"]["regs"]["broker-2"].update(connected=True, connected_by="zk2", connected_at=T0 - 0.15)  # 0.2 s old with the message's age_s 0.05
            c["zk"].update(conns_read_at=T0 - 2.5)  # the earliest list, older: not the session's date
        r = self.run_page(with_frame(message(T0), listed), "loop(__clock.ms); return nodes.get('b:broker-2').tip.textContent;")
        self.assertIn("session connected (listed by zk2's connection list, read 0.2s ago)", r)
        # the registry table: the cell's title names the member and the time of that session's own listing
        z = self.run_page(message(T0), "renderZkReg(current()); return $('#zreg').innerHTML;")
        self.assertIn("listed by zk3&#39;s connection list, read 0.5s ago".replace("&#39;", "'"), z.replace("&#39;", "'"))

    # --- finding 9 (C30): "ongoing" belongs to the stall that reaches counted_to
    def test_longest_and_tail_stall(self):
        """The audit's reproduction: a 3 s stall that ended, then a 1 s stall at the end, showed "3 (ongoing)"."""
        m = {"from": 100.0, "to": 105.0, "counted_to": 105.0, "consume_counted_to": 105.0, "publish_stall_s": 3.0, "publish_stall_from": 100.0, "publish_stall_to": 103.0,
             "publish_stall_ongoing": False, "publish_stall_tail_s": 1.0, "publish_stall_tail_separate": True, "publish_stall_ended": True,
             "consume_stall_s": 2.0, "consume_stall_from": 103.0, "consume_stall_to": 105.0, "consume_stall_ongoing": True, "consume_stall_tail_s": 2.0}
        pub = page(f"return stallTxt({json.dumps(m)}, 'publish');")
        self.assertTrue(pub.startswith("3, "))
        self.assertNotIn("3 (ongoing", pub)
        self.assertIn("a different, 1 s stall was ongoing at the end", pub)
        con = page(f"return stallTxt({json.dumps(m)}, 'consume');")
        self.assertIn("(ongoing at the end)", con)
        self.assertNotIn("a different", con)
        none = page(f"return stallTxt({json.dumps(dict(m, publish_stall_tail_s=0))}, 'publish');")
        self.assertNotIn("ongoing", none)
        legacy = {k: v for k, v in m.items() if k != "publish_stall_tail_s"}
        legacy["publish_stall_ongoing"] = True
        self.assertIn("does not say whether it is this longest one", page(f"return stallTxt({json.dumps(legacy)}, 'publish');"))
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done", "measurements": {"during": dict(m, seconds=5)}}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("a different, 1 s stall was ongoing at the end", h)
        self.assertIn("(ongoing at the end)", h)  # the consume row

    # --- finding 11: a nonzero measured duration never prints as 0
    def test_durations_never_zero(self):
        self.assertEqual(js("return msTxt(0.1);"), "<b>0.1 ms</b>")
        self.assertEqual(js("return [fmtDur(0), fmtDur(0.004), fmtDur(0.123), fmtDur(4.56), fmtDur(12.4), fmtDur(1234)];"),
                         ["0", "<0.01", "0.12", "4.6", "12", "1234"])
        self.assertEqual(js("return [rnd(0.3), rnd(0), rnd(0.04, 1), rnd(-0.3), rnd(2.6)];"), ["<1", "0", "<0.1", ">-1", "3"])
        self.assertEqual(js("return fmtAge(0.04);"), "<0.1s")
        self.assertEqual(page("return expIn(100.3, 100);"), "expires in <1 s")
        self.assertIn("passed <1 s ago", js("return sessionState({expire: 99.7, connected: null}, 99, '', 100).text;"))
        tv = js("return traceView({t_send: 1, t_ack: 1.0003, ack_ms: 0.3, result: 'Ok', t_recv: 1.001, recv_ms: 0.8, partition: 0}, 2).steps.filter(s => s.ms != null).map(s => s.ms);")
        self.assertEqual(tv, [0, 0.3, 0.8])
        r = self.run_page(with_frame(message(T0), lambda f, c: f.update(trace={"t_send": T0 - 1, "t_ack": T0 - 1, "ack_ms": 0.3, "result": "Ok", "partition": 0,
                                                                              "t_recv": T0 - 1, "recv_ms": 0.8, "producer": "producer-1", "consumer": "consumer-1"})),
                          "return $('#trace').textContent;")
        self.assertIn("+0.3 ms", r)
        self.assertIn("after 0.3 ms", r)
        self.assertNotIn("+0 ms", r.replace("+0 ms", "", 1))  # only the send itself is at +0

    # --- recordedOwner applies the claim's own error (C26), like ownEv
    def test_recorded_owner_claim_error(self):
        r = js("return recordedOwner({owner: 'broker-1', owner_state: 'owned', owner_read_at: 99, t_ack: 100, claim_err: 'claim failed', " + OWN_EV + "}, 4);")
        self.assertFalse(r["known"])
        self.assertIn("claim failed", r["why"])

    # --- stale text
    def test_stale_text(self):
        html = LAB_HTML.read_text()
        self.assertIn("it is not the run's eligibility decision", html.replace("\n// ", " "))
        for bad in ("never shows\n// coverage the run's verdict would reject", "coverage the run's verdict would reject:",
                    "that needs a later read without the registration", "stopping: restoring and verifying recovery<"):
            self.assertNotIn(bad, html)


class PageTextTest(unittest.TestCase):
    """Findings 25, 30: hardcoded topology and unsupported narration stay out of the page."""

    def test_no_hardcoded_facts(self):
        html = LAB_HTML.read_text()
        for bad in ('ZK_MEMBERS', '"proxy-1"', "16 hash ranges", "each entry twice", "nobody else can take it",
                    "with the real timings", "const LEG = ", "reported by every broker", "session expired",
                    "Off the same write completion", "waited for the ack quorum", "two more keep the quorum",
                    "a.connected_error", "ambiguous_not_observed_delivered", "jars_err", "lib_err ",
                    "segments_error", "internalStats", "owner asked", "serving without the lock",
                    "never a recreated namesake", "is undone when the timer ends", "not delivered within 30 s",
                    "none: the newest is not OPEN", "partitions written."):
            self.assertFalse(bad in html, f"{bad!r} is in lab.html")


if __name__ == "__main__":
    unittest.main()


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round6Test(unittest.TestCase):
    """Audit round 5: one node identity, ZooKeeper member dating, stale fault lists, unidentified consumers,
    stale ledger inventories, bundle-mapping provenance, TCP connect errors, backlog precision."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 1 (C14): "(last known)" is a label, never an identity
    def test_last_known_bookie_keeps_its_box_ensembles_edges_tag_and_facts(self):
        """The audit's reproduction: a bookie labelled "bookie-1 (last known)" while the ensemble names
        bookie-1 showed "in 0 newest-ledger ensembles", and lost its fault tag."""
        def relabel(f, c):
            c["bookies"] = ["bookie-1 (last known)"]
            c["bookie_facts"] = {"bookie-1 (last known)": c["bookie_facts"]["bookie-1"]}
            c["faults"] = [{"label": "bookie-1", "kind": "pause", "phase": "active", "since": T0 - 5, "until": T0 + 55,
                            "verified_at": T0 - 4, "verified": "paused", "errors": []}]
        r = self.run_page(with_frame(message(T0), relabel),
                          "const o = nodes.get('k:bookie-1'); return {keys: [...nodes.keys()].filter(k => k.startsWith('k:')), "
                          "title: o.title.textContent, sub: o.sub.textContent, tag: o.ft ? o.ft.textContent : null, "
                          "edges: [...edges.keys()].filter(k => k.startsWith('w:'))};")
        self.assertEqual(r["keys"], ["k:bookie-1"])
        self.assertEqual(r["title"], "bookie-1 (last known)")  # the label is shown as given
        self.assertEqual(r["sub"], "in 1 newest-ledger ensembles")
        self.assertIsNotNone(r["tag"])
        self.assertIn("pause", r["tag"].lower())
        self.assertEqual(r["edges"], ["w:0:bookie-1"])

        # and the other way round: the ensemble carries the suffix, the bookie list does not
        def ens_label(f, c):
            c["partitions"][0]["ensemble"] = ["bookie-1 (last known)"]
        r = self.run_page(with_frame(message(T0), ens_label),
                          "setFocus({k: 'bookie-1'}); return {sub: nodes.get('k:bookie-1').sub.textContent, "
                          "edges: [...edges.keys()].filter(k => k.startsWith('w:')), hl: chips.get(0).g.classList.contains('hl')};")
        self.assertEqual(r["sub"], "in 1 newest-ledger ensembles")
        self.assertEqual(r["edges"], ["w:0:bookie-1"])
        self.assertTrue(r["hl"])

    def test_last_known_broker_keeps_its_partitions_colour_and_lookups(self):
        def relabel(f, c):
            c["brokers"] = ["broker-1 (last known)", "broker-2"]
            c["broker_errors"] = {"broker-1 (last known)": "owned-bundles: timed out"}
        r = self.run_page(with_frame(message(T0), relabel),
                          "return {keys: [...nodes.keys()].filter(k => k.startsWith('b:')), sub: nodes.get('b:broker-1').sub.textContent, "
                          "at: chips.get(0).owner, warn: nodes.get('b:broker-1').g.classList.contains('warn'), "
                          "c1: bc('broker-1 (last known)') === bc('broker-1'), n: num('broker-2 (last known)')};")
        self.assertEqual(r["keys"], ["b:broker-1", "b:broker-2"])
        self.assertTrue(r["sub"].startswith("1 partitions"), r["sub"])
        self.assertEqual(r["at"], "broker-1")
        self.assertTrue(r["warn"])
        self.assertTrue(r["c1"])
        self.assertEqual(r["n"], 2)
        # a label change is not a move: no ghost chip is left behind
        r = self.run_page(message(T0), "return document.querySelectorAll('#g-fx .ghost').length;",
                          advanced(message(T0), 1, lambda f, c: (fresh_ownership(f, c), c.update(brokers=["broker-1 (last known)", "broker-2"]),
                                                                 c["partitions"][0].update(owner="broker-1 (last known)"))))
        self.assertEqual(r, 0)

    def test_identity_helpers(self):
        self.assertTrue(js("return sameNode('bookie-1 (last known)', 'bookie-1');"))
        self.assertFalse(js("return sameNode('bookie-1', 'bookie-11');"))
        self.assertFalse(js("return sameNode(null, null);"))
        self.assertEqual(js("return nodeGet({'broker-1 (last known)': 5}, 'broker-1');"), 5)
        self.assertEqual(js("return nodeGet({'broker-1': 4, 'broker-1 (last known)': 5}, 'broker-1');"), 4)
        self.assertTrue(js("return hasNode(['bookie-2', 'bookie-1 (last known)'], 'bookie-1');"))

    # --- finding 4: an errored member keeps its own time; numbers are dated by stats_read_at
    def test_errored_member_is_not_dated_by_the_pass(self):
        """The audit's reproduction: read_at 1, serving, leader, error "srvr timeout", pass at 100: "serving"."""
        m = "{name: 'zk3', reachable: true, serving: true, state: 'leader', role: 'leader', read_at: 1, error: 'srvr timeout'}"
        zr = "{at: 100, maxAge: 3, frameT: 100}"
        t = js(f"return zkServing({m}, 100, null, {zr});")
        self.assertIn("not current", t)
        self.assertIn("srvr timeout", t)
        self.assertNotRegex(t, r"^serving$")
        q = js(f"return zkQuorumNow({{quorum: true, members: [{m}]}}, 100, null, {zr});")
        self.assertIsNone(q["q"])
        self.assertEqual(js(f"return zkCounts([{m}], 100, null, {zr}).yes;"), 0)
        # no read_at of its own: unknown, never the pass's time
        self.assertEqual(js(f"return zkCounts([{{serving: true, state: 'leader'}}], 100, null, {zr}).yes;"), 0)

    def test_fresh_mntr_failed_srvr_keeps_old_numbers_as_history(self):
        m = ("{name: 'zk1', reachable: true, serving: true, state: 'follower', role: 'follower', read_at: 99.5, stats_read_at: 50, "
             "zxid: '0x5', epoch: 1, counter: 5, connections: 7, ephemerals: 2, znodes: 40, error: 'srvr: timed out'}")
        zr = "{at: 99.5, maxAge: 3, frameT: 100}"
        line = page(f"return zkMemberLine({m}, 100, null, {zr});")
        self.assertIn("last good: follower", line)
        det = page(f"return zkMemberDetail({m}, 100, null, {zr});")
        self.assertIn("as of the last good read: last read 50s ago, older than 3s; not current", det)
        # both current: shown as now
        cur = m.replace("stats_read_at: 50", "stats_read_at: 99.5").replace(", error: 'srvr: timed out'", "")
        self.assertNotIn("last good", page(f"return zkMemberLine({cur}, 100, null, {zr});"))

    # --- finding 6: a stale fault list is history; chart bands say continuity is assumed
    def test_stale_fault_list_says_in_effect_as_history(self):
        """The audit's reproduction: a failed fault source still said "In effect ...: yes"."""
        def stale(f, c):
            c["faults"] = [{"label": "broker-1", "kind": "pause", "phase": "active", "since": T0 - 60, "until": T0 + 60,
                            "verified_at": T0 - 59, "verified": "paused", "errors": [],
                            "effective": {"ok": True, "age_s": 2.0, "why": None}}]
            c["sources"]["faults"].update(age=30.0, read_at=T0 - 30, stale=True, err="helper unreachable")
        r = self.run_page(with_frame(message(T0), stale), "return $('#bench').textContent;")
        self.assertNotIn("In effect, by the ops helper's latest read-back: yes", r)
        self.assertIn("In effect now: not known", r)
        self.assertIn("helper unreachable", r)
        self.assertIn("that read-back is 32s old now", r)
        self.assertIn("History: this is the fault list as last read successfully", r)
        # a current list still says it plainly
        def fresh(f, c):
            c["faults"] = [{"label": "broker-1", "kind": "pause", "phase": "active", "since": T0 - 60, "until": T0 + 60,
                            "verified_at": T0 - 59, "verified": "paused", "errors": [], "effective": {"ok": True, "age_s": 2.0}}]
        r = self.run_page(with_frame(message(T0), fresh), "return $('#bench').textContent;")
        self.assertIn("In effect, by the ops helper's latest read-back: yes", r)
        self.assertNotIn("History:", r)

    def test_band_says_continuity_is_assumed(self):
        x = {"since": 10, "phase": "active", "verified_at": 11, "checks": [{"at": 11, "ok": True}, {"at": 20, "ok": True}]}
        how = js(f"return faultSpan({json.dumps(x)}, 30).how;")
        self.assertIn("found in place by read-backs from", how)
        self.assertIn("in place between those read-backs is assumed, not observed", how)
        self.assertNotIn("verified in place", how)

    # --- finding 7: an unidentified consumer blocks zero and absence
    def test_unidentified_consumer_blocks_zero_and_absence(self):
        """The audit's reproduction: {name: null, error: "consumerName missing", unacked: 2} rendered
        consumer-1 as "0 unacked; in no partition's snapshot"."""
        def anon(f, c):
            c["partitions"][0]["subs"] = [{"name": None, "error": "consumerName missing", "permits": 50, "unacked": 2, "blocked": False}]
        r = self.run_page(with_frame(message(T0), anon), "const o = nodes.get('c:consumer-1'); "
                          "return {sub: o.sub.textContent, gl: o.gl.textContent, tip: o.tip.textContent, w: o.gfg.style.transform};")
        self.assertNotIn("0 unacked", r["sub"])
        self.assertIn("? unacked", r["sub"])
        self.assertNotIn("in no partition's snapshot", r["gl"])
        self.assertEqual(r["gl"], "permits unknown: a listed consumer is not identified")
        self.assertIn("consumerName missing", r["tip"])
        self.assertEqual(r["w"], "scaleX(0)")
        # the same rule as the assignment
        self.assertIn("not identified", js("return consumersWhy([{n: 0, subs: [{name: ''}], subs_read_at: 99}], 100, 4, "
                                           "{known: true, cur: true, count: 1, txt: ''});"))
        self.assertEqual(js("return consumersWhy([{n: 0, subs: [{name: 'consumer-1'}], subs_read_at: 99}], 100, 4, "
                            "{known: true, cur: true, count: 1, txt: ''});"), "")

    def test_stale_empty_wheel_list_is_not_none(self):
        m = with_frame(message(T0), lambda f, c: c["partitions"][0].update(subs=[], subs_read_at=T0 - 30))
        r = self.run_page(m, "return $('#wheel-legend').textContent;")
        self.assertIn("in the last snapshot, which is not current: unknown now", r)

    # --- finding 8: a stale ledger listing is no lower bound
    def test_stale_ledger_inventory_is_not_at_least(self):
        """The audit's reproduction: an old count of 20 rendered "at least 20"."""
        d = "{n: 0, read_at: 1, error: null, ledger_count: 20, ledgers_seen: 20, unresolved: 0, ledgers: [{id: 7, state: 'CLOSED', read_at: 1}]}"
        r = js(f"return ledgerCountTxt({d}, 1000, 10);")
        self.assertEqual(r["txt"], "20 at the last listing; current count unknown")
        self.assertTrue(r["hist"])
        def old(f, c):
            d = c["internals"]["ledgers"][0]
            d.update(read_at=T0 - 60, ledger_count=5, ledgers_seen=5)
        r = self.run_page(with_frame(message(T0), old), "return $('#ledgers').textContent;")
        self.assertIn("+4 older ledgers at the last listing; current count unknown", r)
        self.assertNotIn("at least", r)
        # a current but incomplete listing is a lower bound
        self.assertEqual(js("return ledgerCountTxt({read_at: 999, ledger_count: null, ledgers_seen: 3, unresolved: 2}, 1000, 10).txt;"), "at least 3")

    # --- finding 9 (C19): an unusable bundle mapping makes partition ownership unknown
    def test_failed_bundle_mapping_makes_ownership_unknown(self):
        def failed(f, c):
            c["partitions"][0].update(bundle_err="bundles: HTTP 500", bundle_read_at=T0 - 0.4)
        r = self.run_page(with_frame(message(T0), failed), "return {tip: chips.get(0).tip.textContent, at: chips.get(0).owner, "
                          "b: nodes.get('b:broker-1').sub.textContent, mark: $('#ring g.hlable title').textContent, pen: nodes.get('x:pen').title.textContent};")
        self.assertNotRegex(r["tip"], r"^p0: owned by")
        self.assertIn("owner unknown now", r["tip"])
        self.assertIn("bundles: HTTP 500", r["tip"])
        self.assertEqual(r["at"], "pen")
        self.assertNotIn("1 partitions", r["b"])
        self.assertNotIn("p0 is in bundle", r["mark"])
        self.assertIn("which bundle it is in now is not known", r["mark"])
        # an old mapping, the rest fresh: the same
        r = self.run_page(with_frame(message(T0), lambda f, c: c["partitions"][0].update(bundle_read_at=T0 - 60)),
                          "return {tip: chips.get(0).tip.textContent, at: chips.get(0).owner};")
        self.assertIn("its partition-to-bundle mapping: last read 60s ago", r["tip"])
        self.assertEqual(r["at"], "pen")
        # no mapping time reported: unknown
        ev = js("return ownEv({n: 0, bundle: 'b', state: 'owned', owner: 'broker-1', claim_read_at: 99, lock_known: true, lock_read_at: 99}, "
                "100, {admin: {stale: false, age: 1}, adminMax: 4});")
        self.assertFalse(ev["cur"])
        self.assertTrue(ev["mapUnk"])
        # bundles themselves need no mapping
        self.assertTrue(js("return ownEv({range: 'b', state: 'owned', owner: 'broker-1', claim_read_at: 99, lock_known: true, lock_read_at: 99}, "
                           "100, {admin: {stale: false, age: 1}, adminMax: 4}).cur;"))

    # --- finding 11 (C17): a failed connect is not a closed port
    def test_connect_error_is_said_not_closed(self):
        def timeout(f, c):
            c["bookie_facts"]["bookie-1"].update(reachable=None, reachable_err="timed out", port_err="timed out")
        r = self.run_page(with_frame(message(T0), timeout), "const o = nodes.get('k:bookie-1'); return {sub: o.sub.textContent, tip: o.tip.textContent};")
        self.assertNotIn("closed", r["sub"])
        self.assertIn("connect failed", r["sub"])
        self.assertIn("the connection from the lab failed: timed out", r["tip"])
        self.assertNotIn("data port closed", r["tip"])
        def refused(f, c):
            c["bookie_facts"]["bookie-1"].update(reachable=False, reachable_err="[Errno 111] Connection refused",
                                                 port_err="[Errno 111] Connection refused")
        r = self.run_page(with_frame(message(T0), refused), "return nodes.get('k:bookie-1').sub.textContent;")
        self.assertIn("refused the connection", r)
        self.assertEqual(js("return portView({reachable: null}).txt;"), "not checked yet")

    # --- finding 17 (C21): a backlog of unestablished precision is qualified
    def test_backlog_precision_qualifier(self):
        def est(f, c):
            c["backlog_precise"] = False
            c["partitions"][0]["backlog"] = 12
        r = self.run_page(with_frame(message(T0), est), "renderCharts(); return {bl: chips.get(0).bl.textContent, tip: chips.get(0).tip.textContent, "
                          "tot: $('#back-total').textContent};")
        self.assertEqual(r["bl"], "~12")
        self.assertIn("an estimate", r["tip"])
        self.assertIn("an estimate", r["tot"])
        r = self.run_page(with_frame(message(T0), lambda f, c: c.pop("backlog_precise")),
                          "renderCharts(); return {bl: chips.get(0).bl.textContent, tot: $('#back-total').textContent};")
        self.assertEqual(r["bl"], "~0")
        self.assertIn("precision unknown", r["tot"])
        r = self.run_page(message(T0), "renderCharts(); return {bl: chips.get(0).bl.textContent, tot: $('#back-total').textContent};")
        self.assertEqual(r["bl"], "")
        self.assertNotIn("precision", r["tot"])


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round7Test(unittest.TestCase):
    """Audit round 6, page side: nonzero rates, C18 facts on the page, the runner's read-back rules on the
    charts, one ownership policy (C26), refused connections, session timeout and connection provenance
    (C24, C25), backlog precision per point (C27), evidence-table qualifiers, stale teaching text."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 6: a nonzero rate never prints as 0
    def test_nonzero_rate_is_never_zero(self):
        """The audit's reproduction: one error over 201 s, rate 0.00497512, printed "0"."""
        self.assertEqual(js("return fmt(0.00497512);"), "<0.01")
        self.assertEqual(js("return [fmt(0), fmt(0.0497), fmt(0.5), fmt(0.996), fmt(12.34), fmt(1234), fmt(-0.004)];"),
                         ["0", "0.05", "0.5", "1", "12.3", "1.2k", ">-0.01"])
        self.assertEqual(js("return evRateTxt({errors: 0.00497512, counts: {errors: 1}, dt: 201}, 'errors');"), "1 in 201s (<0.01/s)")
        self.assertEqual(js("return evRateTxt({errors: 0.00497512, dt: 201}, 'errors');"), "<0.01/s")  # no counts: the rate, bounded
        pt = {"t": T0 - 1, "dt": 201.0, "acked": 5.0, "errors": 0.00497512, "recv": 5.0, "recv_errors": 0.0, "dups": 0.0, "ooo": 0.0,
              "reordered": 0.0, "dup_reordered": 0.0, "redelivered": 0.0, "inflight": 0, "backlog": 0, "backlog_precise": True,
              "counts": {"acked": 1005, "errors": 1, "recv": 1005, "recv_errors": 0, "dups": 0, "ooo": 0, "reordered": 0,
                         "dup_reordered": 0, "redelivered": 0}}
        m = message(T0)
        m["series"] = [pt]
        tip = self.run_page(m, f"CH.hoverT = {T0 - 1}; CH.hoverIn = 'c-lane'; renderLane(); return $('#c-lane .tip').textContent;")
        self.assertIn("publish errors1 in 201s (<0.01/s)", tip)
        self.assertNotIn("0/s", tip.replace("<0.01/s", "").replace("(0/s)", ""))
        tip = self.run_page(m, f"CH.hoverT = {T0 - 1}; CH.hoverIn = 'c-pub'; renderCharts(); return $('#c-pub .tip').textContent;")
        self.assertIn("1 in 201s (<0.01/s)", tip)

    # --- finding 8: a refusal is the outcome of the attempt, nothing about listeners
    def test_refused_is_only_refused(self):
        t = js("return portView({reachable: false, reachable_err: '[Errno 111] Connection refused'}).txt;")
        self.assertEqual(t, "the connection attempt was refused ([Errno 111] Connection refused)")
        def refused(f, c):
            c["bookie_facts"]["bookie-1"].update(reachable=False, reachable_err="[Errno 111] Connection refused",
                                                 port_err="[Errno 111] Connection refused")
        r = self.run_page(with_frame(message(T0), refused), "return nodes.get('k:bookie-1').tip.textContent;")
        self.assertIn("the connection attempt was refused", r)
        for bad in ("listen", "closed"):
            self.assertNotIn(bad, r.split("\nEnsembles")[0])

    # --- finding 4 (C18): every bookie fact by its own read and error
    def test_bookie_facts_by_their_own_read(self):
        """The audit's case: a registry read that failed keeps registered: true beside rw_err; it was shown
        as current."""
        def failed(f, c):
            c["bookie_facts"]["bookie-1"].update(registered=True, rw_err="registry: ZooKeeper timed out", rw_read_at=T0 - 2, rw_age_s=2.0)
        r = self.run_page(with_frame(message(T0), failed), "const o = nodes.get('k:bookie-1'); return {sub: o.sub.textContent, tip: o.tip.textContent, "
                          "stale: o.g.classList.contains('stale')};")
        self.assertIn("registration unknown", r["sub"])
        self.assertIn("unknown now: the latest registry read failed (registry: ZooKeeper timed out)", r["tip"])
        self.assertIn("the last good read (2.0s ago) had it listed", r["tip"])
        self.assertNotIn("writable registration: listed (", r["tip"])
        self.assertTrue(r["stale"])
        # an old registry read, no error: unknown with its age (bookie registry's limit, 6 s)
        def old(f, c):
            c["bookie_facts"]["bookie-1"].update(registered=False, rw_read_at=T0 - 30, rw_age_s=30.0)
        r = self.run_page(with_frame(message(T0), old), "const o = nodes.get('k:bookie-1'); return {sub: o.sub.textContent, tip: o.tip.textContent};")
        self.assertIn("registration unknown", r["sub"])
        self.assertNotIn("not registered writable", r["sub"])
        self.assertIn("the registry reading last read 30s ago, older than 6s", r["tip"])
        # an old probe that accepted, the ports source fresh: unknown, not "accepted"
        def oldport(f, c):
            c["bookie_facts"]["bookie-1"].update(port_read_at=T0 - 20, port_age_s=20.0)
        r = self.run_page(with_frame(message(T0), oldport), "const o = nodes.get('k:bookie-1'); return {sub: o.sub.textContent, tip: o.tip.textContent};")
        self.assertIn("data port unknown", r["sub"])
        self.assertIn("unknown now: the port probe last read 20s ago, older than 3s", r["tip"])
        # a port source error beside an accepted probe: unknown, with the error
        r = self.run_page(with_frame(message(T0), lambda f, c: c["bookie_facts"]["bookie-1"].update(port_err="probe thread stalled")),
                          "return nodes.get('k:bookie-1').tip.textContent;")
        self.assertIn("unknown now: probe thread stalled", r)
        # both clean and current: the plain facts with their ages
        r = self.run_page(message(T0), "const o = nodes.get('k:bookie-1'); return {sub: o.sub.textContent, tip: o.tip.textContent};")
        self.assertEqual(r["sub"], "in 1 newest-ledger ensembles")
        self.assertIn("data port: accepted the connection (read 0.3s ago)", r["tip"])
        self.assertIn("writable registration: listed (read 0.5s ago)", r["tip"])
        # no times at all: unknown, never current
        ev = js("return bookieFactsEv({registered: true, reachable: true}, 100, {rw: 6, port: 3});")
        self.assertFalse(ev["reg"]["cur"])
        self.assertFalse(ev["port"]["cur"])

    # --- finding 5: the runner's read-back admission and coverage, on the charts
    def test_chart_band_uses_the_runners_admission(self):
        """The audit's reproduction: checks spanning 101-102 and 120-145, restore at 140: the page drew
        a verified band 102-140; the runner rejects the second check (it spans the restore)."""
        x = {"since": 100, "phase": "active", "checks": [{"started_at": 101, "at": 102, "ok": True}, {"started_at": 120, "at": 145, "ok": True}]}
        sp = js(f"return faultSpan({json.dumps(x)}, 140);")
        self.assertIsNone(sp["verified"])
        self.assertEqual(sp["segs"], [])
        self.assertIn("1 not wholly inside the fault's lifetime", sp["how"])
        self.assertIn("never verified in place", sp["how"])
        # both inside: verified from the first one's completion to the last one's start
        x["checks"][1] = {"started_at": 120, "at": 121, "ok": True}
        self.assertEqual(js(f"return faultSpan({json.dumps(x)}, 140).verified;"), [102, 120])
        # further apart than FAULT_CHECK_FRESH_S (25 s, completion to start): not joined
        x["checks"][1] = {"started_at": 130, "at": 131, "ok": True}
        sp = js(f"return faultSpan({json.dumps(x)}, 140);")
        self.assertIsNone(sp["verified"])
        self.assertIn("no read-back for 28 s, more than 25 s", sp["how"])
        # dated after the list that showed it: not counted
        x["checks"][1] = {"started_at": 110, "at": 111, "ok": True}
        sp = js(f"return faultSpan({json.dumps(x)}, null, 110.5);")
        self.assertIsNone(sp["verified"])
        self.assertIn("1 dated after the list that showed it", sp["how"])
        self.assertEqual(js(f"return faultSpan({json.dumps(x)}, null, 112).verified;"), [102, 110])
        # the same rules as runs.label_cover, checked against it on the same input
        from pulsarlab import runs
        for checks, end in (([(101, 102, True), (120, 145, True)], 140), ([(101, 102, True), (110, 111, True), (120, 121, True)], 140),
                            ([(101, 102, True), (130, 131, True)], 140), ([(101, 102, True), (110, 111, None), (115, 116, True)], 140)):
            f = {"since": 100, "instance": "i:1", "phase": "active",
                 "checks": [{"started_at": a, "at": b, "ok": ok} for a, b, ok in checks]}
            hist = {"ended": [{**f, "label": "broker-1", "ended": "restored", "ended_at": end}], "read_at": end + 1}
            cov = runs.label_cover("broker-1", [], 100, end, 100, False, hist, {"instance": "i:1", "since": 100})
            want = None if cov["verified_from"] is None else [cov["verified_from"], cov["verified_to"]]
            self.assertEqual(js(f"return faultSpan({json.dumps(f)}, {end}, {end + 1}).verified;"), want, checks)

    def test_chart_draws_the_repro_without_a_verified_band(self):
        def hist(f, c):
            c["faults"] = []
        code = ("fHist = {at: now(), data: [{label: 'broker-1', instance: 'i:1', kind: 'pause', since: %s, ended_at: %s, ended: 'restored', "
                "checks: [{started_at: %s, at: %s, ok: true}, {started_at: %s, at: %s, ok: true}]}], readAt: %s, age: 0, stale: false, srvErr: null, err: null};"
                "renderCharts(); return {ver: document.querySelectorAll('#c-pub rect.fband.ver').length, req: document.querySelectorAll('#c-pub rect.fband.req').length};"
                % (T0 - 50, T0 - 10, T0 - 49, T0 - 48, T0 - 30, T0 - 5, T0))
        r = self.run_page(with_frame(message(T0), hist), code)
        self.assertEqual(r, {"ver": 0, "req": 1})

    def test_chart_faults_deduped_by_instance(self):
        act = {"label": "broker-1", "instance": "i:7", "kind": "pause", "phase": "active", "since": T0 - 20, "until": T0 + 40,
               "verified_at": T0 - 19, "verified": "paused", "errors": [], "checks": []}
        def active(f, c):
            c["faults"] = [act]
        code = ("fHist = {at: now(), data: [%s], readAt: %s, age: 0, stale: false, srvErr: null, err: null}; return faultSpans().length;")
        same = {**act, "ended_at": T0 - 1, "ended": "restored"}
        self.assertEqual(self.run_page(with_frame(message(T0), active), code % (json.dumps(same), T0)), 1)
        # the same label and start, another instance: another fault, drawn
        other = {**same, "instance": "i:8"}
        self.assertEqual(self.run_page(with_frame(message(T0), active), code % (json.dumps(other), T0)), 2)
        # no instance on the history entry: never joined on label and start
        anon = {k: v for k, v in same.items() if k != "instance"}
        self.assertEqual(self.run_page(with_frame(message(T0), active), code % (json.dumps(anon), T0)), 2)

    # --- finding 7 (C26): one ownership policy for the map and for recorded routes
    def test_one_ownership_policy(self):
        """The map's ownEv and a sample's recordedOwner agree on every constituent: claim, lock, mapping."""
        base = {"claim": 99, "lock": 99, "map": 99}
        variants = {"all current": {}, "old claim": {"claim": 91}, "old lock": {"lock": 92}, "old mapping": {"map": 90},
                    "lock error": {"lock_err": "dump: timed out"}, "mapping error": {"bundle_err": "bundles: HTTP 500"},
                    "lock not read": {"lock_known": False}}
        for name, v in variants.items():
            e = {**base, **v}
            part = {"n": 0, "bundle": "b", "state": "owned", "owner": "broker-1", "claim_read_at": e["claim"],
                    "lock_known": v.get("lock_known", True), "lock_read_at": e["lock"], "lock_err": v.get("lock_err"),
                    "bundle_read_at": e["map"], "bundle_err": v.get("bundle_err")}
            smp = {"owner": "broker-1", "owner_state": "owned", "t_ack": 100, "owner_read_at": e["claim"], "lock_known": v.get("lock_known", True),
                   "lock_at": e["lock"], "lock_err": v.get("lock_err"), "bundle": "b", "bundle_read_at": e["map"], "bundle_err": v.get("bundle_err")}
            m = js(f"return ownEv({json.dumps(part)}, 100, {{admin: {{stale: false, age: 1}}, adminMax: 4}});")
            s = js(f"return recordedOwner({json.dumps(smp)}, 4);")
            self.assertEqual(m["cur"], s["known"], name)
            self.assertEqual(s["known"], name == "all current", name)
            if name != "all current":
                self.assertEqual(m["why"], s["why"].split("(ages at the receipt): ")[1], name)
        # the audit's case: a fresh claim, but no lock or mapping evidence recorded with the sample
        r = js("return recordedOwner({owner: 'broker-1', owner_state: 'owned', owner_read_at: 99.5, t_ack: 100}, 4);")
        self.assertFalse(r["known"])
        self.assertIn("ZooKeeper's lock not read", r["why"])
        self.assertIn("partition-to-bundle mapping", r["why"])

    # --- finding 9 (C24): the session timeout is labelled by where it came from
    def test_session_timeout_provenance(self):
        tip = self.run_page(message(T0), "return nodes.get('x:zk').tip.textContent;")
        self.assertIn("Session timeout: 30s: assumed (lab setting), not read from the cluster", tip)
        self.assertIn("When a session expires is decided by ZooKeeper; it is not observed here", tip)
        for bad in ("a session silent for", "up to", "within 30"):
            self.assertNotIn(bad, tip)
        m = message(T0)
        m.update(session_timeout=18, session_timeout_source="broker", session_timeout_key="metadataStoreSessionTimeoutMillis",
                 session_timeout_read_at=T0 - 12, session_timeout_err=None)
        tip = self.run_page(m, "return nodes.get('x:zk').tip.textContent;")
        self.assertIn("18s: configured session timeout (broker config metadataStoreSessionTimeoutMillis, read 12s ago)", tip)
        self.assertNotIn("assumed", tip)
        m["session_timeout_err"] = "config read: HTTP 503"
        self.assertIn("the last read of it failed: config read: HTTP 503", self.run_page(m, "return nodes.get('x:zk').tip.textContent;"))

    # --- finding 14 (C25): connection state dated by the connection lists' own read
    def test_connection_state_by_its_own_read(self):
        def old_conns(f, c):
            # the lists and every listed session read 30 s ago (round 8: each session by its own connected_at)
            for x in (c["zk"], c["internals"]["zk_registry"]):
                x.update(conns_read_at=T0 - 30, conns_member=["zk2"], conns_err=None)
            for r in [*c["zk"]["regs"].values(), *c["internals"]["zk_registry"]["brokers"]]:
                r.update(connected_at=T0 - 30, connected_by="zk2")
        r = self.run_page(with_frame(message(T0), old_conns), "renderZkReg(current()); return {tip: nodes.get('x:zk').tip.textContent, reg: $('#zreg').textContent};")
        self.assertIn("connected or not from the connection lists (answered by zk2), last read 30s ago, older than 3s: not current", r["tip"])
        self.assertIn("as of then, not now", r["tip"])
        self.assertIn("connection unknown now; last observed connected (listed by zk2's connection list, last read 30s ago", r["tip"])
        self.assertIn("unknown now; last observed connected", r["reg"])
        self.assertIn("Connected: from the connection lists (answered by zk2)", r["reg"])
        # current: plain
        r = self.run_page(message(T0), "renderZkReg(current()); return $('#zreg').textContent;")
        self.assertNotIn("unknown now", r)
        # a silent broker's session: absence dated by the connection lists' earliest completion, not the dump
        st = js("return sessionState({expire: 130, connected: false}, 99, '', 100, regConnEv({connected: false}, "
                "{conns_read_at: 97, conns_started_at: 97, conns_member: ['zk1'], conns_err: null}, 100, 3)).text;")
        self.assertIn("session not listed in the connection lists read (zk1) over a span from", st)
        self.assertIn("whether it is connected now is not established", st)
        self.assertNotIn("disconnected", st)
        self.assertIn("dump read 1.0s ago", st)
        self.assertIn("read time is not reported", js("return zkConnEv({}, {}, 100, 3).txt;"))
        self.assertFalse(js("return zkConnEv({conns_read_at: 99.5, conns_err: 'cons: timed out'}, null, 100, 3).cur;"))

    # --- finding 3 (C27): each historical point keeps its own precision
    def test_backlog_precision_per_point(self):
        """Earlier estimates lost their qualification once the latest reading was precise."""
        def pt(t, prec):
            return {"t": t, "dt": 1.0, "acked": 5.0, "errors": 0.0, "inflight": 0, "backlog": 40, "backlog_precise": prec, "unconsumed": 0}
        m = message(T0)
        m["series"] = [pt(T0 - 3, False), pt(T0 - 2, False), pt(T0 - 1, True), pt(T0, True)]
        code = ("CH.hoverT = %s; CH.hoverIn = 'c-back'; renderCharts(); return {tip: $('#c-back .tip').textContent, "
                "est: [...document.querySelectorAll('#c-back path.ln.est')].map(e => e.textContent), "
                "plain: [...document.querySelectorAll('#c-back path.ln')].filter(e => !(e.getAttribute('class') || '').includes('est')).length, tot: $('#back-total').textContent};")
        r = self.run_page(m, code % (T0 - 3))
        self.assertIn("~40 (an estimate; read time not recorded", r["tip"])
        self.assertTrue(r["est"])
        self.assertIn("an estimate", r["est"][0])
        self.assertGreaterEqual(r["plain"], 1)
        self.assertIn("each point keeps its own precision", r["tot"])
        r = self.run_page(m, code % T0)
        self.assertNotIn("~", r["tip"].split("subscription backlog")[1].split("producer")[0])
        # a point without the field: precision unknown
        self.assertIn("precision unknown", js("return pointVal({backlog: 3}, {key: 'backlog', prec: true}, '');"))

    # --- finding 12: the evidence table keeps the backend's qualifiers
    def test_evidence_table_qualifiers(self):
        """The audit's reproduction: to=105, counted_to=103, ongoing at 103 rendered "10 (ongoing at the end)";
        a total rebuilt from rates rendered as an exact count."""
        m = {"from": 100.0, "to": 105.0, "counted_to": 103.0, "seconds": 3, "publish_stall_s": 10, "publish_stall_ongoing": True,
             "acked": 50, "errors": 0, "approx": True, "backlog_start": 5, "backlog_end": 7, "peak_backlog": 9, "backlog_precise": False,
             "edge": {"seconds": 1, "inside_s": 0.5, "acked": 3, "errors": 0, "recv": 3}}
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done", "measurements": {"during": m}}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("ongoing at the last counted interval", h)
        self.assertIn("2.0 s before the window&#39;s end", h.replace("'", "&#39;"))
        self.assertNotIn("(ongoing at the end)", h)
        self.assertIn("about 50", h)
        self.assertIn("about 3 acks", h)
        self.assertIn("about 5, estimated by the broker", h)
        self.assertIn("about 9, estimated by the broker", h)
        m2 = dict(m, counted_to=105.0, approx=False, backlog_precise=True, publish_stall_tail_s=10)  # C30: the longest is the tail
        h = page(f"return evidenceHtml({json.dumps(dict(rec, measurements={'during': m2}))});")
        self.assertIn("(ongoing at the end)", h)
        self.assertNotIn("about", h)
        m3 = {k: v for k, v in m2.items() if k != "backlog_precise"}
        self.assertIn("5 (precision not recorded)", page(f"return evidenceHtml({json.dumps(dict(rec, measurements={'during': m3}))});"))

    # --- stale teaching text
    def test_teaching_text(self):
        html = LAB_HTML.read_text()
        self.assertIn("cannot outlive the session that created it", html)
        self.assertIn("it can be deleted earlier", html)
        self.assertIn("the first 64 conversation IDs", html)
        for bad in ("lives exactly as long", "hottest keys", "nothing listens", "a session silent for"):
            self.assertNotIn(bad, html)


class EphemeralsDatingTest(unittest.TestCase):
    def test_ephemerals_dated_by_their_own_mntr_read(self):
        """Audit-7 #13, page side: ephemerals come from mntr, an earlier read than srvr; their age is their own."""
        got = js("""
          const zr = {at: 100, maxAge: 5, frameT: 100};
          const m = {name: 'zk1', serving: true, read_at: 100, stats_read_at: 100, ephemerals_read_at: 90};
          return {eph: zkEphEv(m, 100, zr), stats: zkStatsEv(m, 100, zr), none: zkEphEv({...m, ephemerals_read_at: null}, 100, zr)};""")
        self.assertTrue(got["stats"]["cur"])
        self.assertFalse(got["eph"]["cur"])
        self.assertIn("10", got["eph"]["txt"])
        self.assertFalse(got["none"]["cur"])
        self.assertIn("not reported", got["none"]["txt"])


def _pt(t, **kw):
    """A series point as the lab's tick produces it (C13 counts, C31 coverage, C33 endpoints), all fields set
    by the test."""
    p = {"t": t, "inc": INC, "seq": seq_of(t), "dt": 1.0, "t_from": t - 1.0, "t_to": t, "clock_step_s": 0.0, "acked": 5.0, "errors": 0.0, "recv": 5.0,
         "dups": 0.0, "reordered": 0.0, "dup_reordered": 0.0, "recv_errors": 0.0, "redelivered": 0.0, "inflight": 1, "unconsumed": 0,
         "backlog": None, "anomalies_lower_bound": False,
         "counts": {"acked": 5, "errors": 0, "recv": 5, "dups": 0, "reordered": 0, "dup_reordered": 0, "recv_errors": 0,
                    "redelivered": 0, "unclassified": 0}}
    for k, v in kw.items():
        if k == "counts":
            p["counts"].update(v)
        else:
            p[k] = v
    return p


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round9Test(unittest.TestCase):
    """Audit round 8, page side: frame age at send (C32), interval endpoints and clock steps (C33),
    classification coverage (C31), connection absence over a span (C34), ZooKeeper member-table dating
    (finding 6), refusals and lost replies (finding 9), the stale published-time comment."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 2 (C32): the present includes the frame's age when the lab sent it
    def test_publication_delay_ages_the_present(self):
        """The audit's reproduction: frame.t=1000 sent 4 s after its measurement, admin read 0.3 s before
        the frame: the page said live, admin fresh, now()=1000."""
        m = message(T0)
        m["age_s"] = 4.0
        r = self.run_page(m, "return {now: now(), mode: $('#mode').textContent, admin: srcs(current()).admin, title: $('#mode').title};")
        self.assertAlmostEqual(r["now"], T0 + 4.0)
        self.assertNotEqual(r["mode"], "live")
        self.assertIn("no new data for 4s", r["mode"])
        self.assertAlmostEqual(r["admin"]["age"], 4.3)
        self.assertTrue(r["admin"]["stale"])
        self.assertIn("network delay from the lab to this page is not measured", r["title"])
        # without age_s (an older lab): counted as 0, and the pill says so
        old = message(T0)
        del old["age_s"]
        r = self.run_page(old, "return {now: now(), mode: $('#mode').textContent};")
        self.assertAlmostEqual(r["now"], T0)
        self.assertIn("did not report this frame's age", r["mode"])

    def test_retained_frame_resent_with_its_true_age(self):
        """A retained frame re-sent on reconnect carries its true age: the present moves to it; a message
        reporting less age never moves the present back."""
        first, again, less = message(T0), message(T0), message(T0)
        first["age_s"], again["age_s"], less["age_s"] = 0.1, 9.0, 0.2
        r = self.run_page(first, "__clock.ms += 500; receive(" + json.dumps(json.dumps(again)) + "); const a = now();"
                          " receive(" + json.dumps(json.dumps(less)) + "); return {a, b: now(), live: streamNow().live};")
        self.assertAlmostEqual(r["a"], T0 + 9.0)
        self.assertAlmostEqual(r["b"], T0 + 9.0)
        self.assertFalse(r["live"])
        s = js("const s = advance({frameT: null}, 100, 2, 0); const s2 = advance(s, 101, 0, 500); "
               "return [presentT(s.frameT, s.advancedAt, 0, s.ageS), presentT(s2.frameT, s2.advancedAt, 500, s2.ageS), s2.ageKnown];")
        self.assertEqual(s[0], 102)
        # round 10 (C35): a newer frame anchors the present at its own t + age_s, not at the earlier
        # frame's wall-based estimate (the lab's wall clock may have stepped between them)
        self.assertAlmostEqual(s[1], 101)
        self.assertTrue(s[2])
        self.assertFalse(js("return advance({frameT: null}, 100, null, 0).ageKnown;"))
        self.assertIsNone(js("return msgAge({age_s: -1});"))

    # --- finding 3 (C33): interval endpoints and clock steps
    def test_interval_from_explicit_endpoints(self):
        """The audit's reproduction: t_from=100, t_to=t=110: the point covers 100-110, not t - dt. (A
        consistent point: dt=10; with dt=1 its wall clock stepped 9 s and it is placed nowhere, as in runs.)"""
        p = "{t: 110, t_from: 100, t_to: 110, dt: 10, v: 1}"
        self.assertTrue(js("return stepped({t: 110, t_from: 100, t_to: 110, dt: 1});"))
        self.assertEqual(js(f"return ptStart({p});"), 100)
        self.assertEqual(js(f"return coverGaps([{p}], 100, 110);"), [])
        self.assertEqual(js("return ptStart({t: 110, dt: 1});"), 109)  # an older point: t - dt
        # a point whose wall clock stepped is placed nowhere: it covers nothing and breaks the line
        pts = "[{t: 1, t_from: 0, t_to: 1, dt: 1, v: 1}, {t: 2, t_from: 1, t_to: 2, dt: 1, v: 1, clock_step_s: 0.8}, {t: 3, t_from: 2, t_to: 3, dt: 1, v: 1}]"
        self.assertEqual(js(f"return lineRuns({pts}, 'v').map(r => r.map(p => p.t));"), [[1], [3]])
        self.assertEqual(js(f"return coverGaps({pts}, 0, 3);"), [[1, 2]])
        self.assertFalse(js("return stepped({clock_step_s: 0.5});"))
        self.assertIn("stepped back by", js("return stepTxt({clock_step_s: -2});"))

    def test_lane_uses_endpoints_and_marks_clock_steps(self):
        m = message(T0)
        m["series"] = [_pt(T0 - 20 + i, dups=(1.0 if i == 10 else 0.0), counts={"dups": 1 if i == 10 else 0}) for i in range(20)]
        m["series"][5].update(clock_step_s=3.0, dups=2.0)
        m["series"][5]["counts"]["dups"] = 2
        r = self.run_page(m, "renderLane(); return {steps: [...document.querySelectorAll('#c-lane rect.clockstep title')].map(e => e.textContent),"
                             " hits: document.querySelectorAll('#c-lane rect.hit').length};")
        self.assertTrue(r["steps"])
        self.assertIn("stepped forward by 3.0s", r["steps"][0])
        self.assertEqual(r["hits"], 1)  # the stepped point's duplicates are not placed in time
        tip = self.run_page(m, f"CH.hoverT = {T0 - 15}; CH.hoverIn = 'c-lane'; renderLane(); return $('#c-lane .tip').textContent;")
        self.assertIn("not placed in time", tip)
        # the hit spans the point's own endpoints, not t - dt
        m2 = message(T0)
        m2["series"] = [_pt(T0 - 1, t_from=T0 - 11, dt=10, dups=1.0, counts={"dups": 1})]
        w = self.run_page(m2, "renderLane(); const r = $('#c-lane rect.hit'); return +r.getAttribute('width');")
        self.assertGreater(w, 5 * 1.5)

    # --- C31: anomaly counts without complete classification coverage are lower bounds
    def test_unclassified_deliveries_make_lower_bounds(self):
        """The audit's reproduction: untracked=2, dups/reordered 0: the lane and tooltips said 0."""
        p = _pt(T0, counts={"unclassified": 2}, anomalies_lower_bound=True)
        txt = js(f"return ['dups', 'reordered', 'dup_reordered'].map(k => rateTxt({json.dumps(p)}, k));")
        for t in txt:
            self.assertTrue(t.startswith("≥0"), t)
            self.assertIn("2 deliveries not checked", t)
        self.assertEqual(js(f"return rateTxt({json.dumps(_pt(T0))}, 'dups');"), "0 in 1.0s (0/s)")
        self.assertIn("not known", js(f"return rateTxt({json.dumps(_pt(T0, counts={'unclassified': None}))}, 'dups');"))
        nf = _pt(T0)
        del nf["counts"]["unclassified"]
        self.assertIn("coverage not reported", js(f"return rateTxt({json.dumps(nf)}, 'dups');"))
        self.assertEqual(js(f"return rateTxt({json.dumps(p)}, 'recv');"), "5 in 1.0s (5/s)")  # not a classifier output
        m = message(T0)
        m["series"] = [_pt(T0 - 2 + i, counts={"unclassified": 2}, anomalies_lower_bound=True) for i in range(3)]
        r = self.run_page(m, f"CH.hoverT = {T0 - 1}; CH.hoverIn = 'c-lane'; renderLane(); const lane = $('#c-lane .tip').textContent;"
                             f" CH.hoverIn = 'c-con'; renderCharts(); return {{lane, con: $('#c-con .tip').textContent, legend: $('#c-con .legend').textContent,"
                             " partial: [...document.querySelectorAll('#c-lane rect.partial title')].map(e => e.textContent),"
                             " est: [...document.querySelectorAll('#c-con path.ln.est title')].map(e => e.textContent)};")
        self.assertIn("duplicates≥0 in 1.0s (2 deliveries not checked)", r["lane"])
        self.assertNotIn("duplicates0", r["lane"])
        self.assertIn("≥0 in 1.0s (2 deliveries not checked)", r["con"])
        self.assertIn("duplicates/s ≥0", r["legend"])
        self.assertTrue(r["partial"])
        self.assertTrue(all("not checked" in x for x in r["partial"]))
        self.assertTrue(r["est"])
        self.assertIn("a lower bound", r["est"][0])

    # --- finding 5 (C34): not listed over a span, never "disconnected"
    def test_absence_is_not_listed_over_a_span(self):
        """The audit's case: a session that moved between members while their lists were read one after
        another is in none of them: the page said "disconnected"."""
        def absent(f, c):
            for r in [*c["zk"]["regs"].values(), *c["internals"]["zk_registry"]["brokers"]]:
                r.update(connected=False, connected_by=None, connected_at=None, conns_from=T0 - 1.4, conns_to=T0 - 0.4)
        r = self.run_page(with_frame(message(T0), absent), "renderZkReg(current()); return {reg: $('#zreg').textContent, html: $('#zreg').innerHTML,"
                          " tip: nodes.get('x:zk').tip.textContent};")
        note = "that does not establish that it is disconnected"
        self.assertIn(note, r["reg"])
        for k in ("reg", "tip"):
            self.assertNotIn("disconnected", r[k].replace(note, ""))
        self.assertIn("not listed; now not established", r["reg"])
        self.assertIn("whether it is connected now is not established", r["html"])
        self.assertIn("not listed in the connection lists read (zk3) over [", r["tip"])
        self.assertRegex(r["tip"], r"the last completing 0\.[45]s ago")  # conns_to (0.4 s before the frame) plus the message's age_s
        st = js("return regConnEv({connected: false, conns_from: 90, conns_to: 91}, {conns_member: ['zk1'], conns_err: null}, 100, 3);")
        self.assertFalse(st["cur"])
        self.assertTrue(st["txt"].startswith("connection unknown now; last read: not listed"))
        self.assertIn("unknown now; last read: not listed", page(f"return connHtml({json.dumps(st)});"))

    # --- finding 6: every srvr column dated by stats_read_at, ephemerals by their own read
    def test_member_table_dates_each_column(self):
        """The audit's reproduction: read_at 999.5, stats_read_at 500, srvr timed out, now 1000: the raw
        role and counts were shown next to "last good reading 0.5s ago"."""
        def old_srvr(f, c):
            for m in c["internals"]["zk_members"]:
                m.update(read_at=T0 - 0.45, stats_read_at=T0 - 500, ephemerals_read_at=T0 - 0.45, error="srvr: timed out")
        r = self.run_page(with_frame(message(T0), old_srvr), "renderZkReg(current()); const row = $('#zreg tbody tr');"
                          " return {cells: [...row.querySelectorAll('td')].map(td => ({txt: td.textContent, html: td.innerHTML}))};")
        cells = r["cells"]
        role, zxid, conns, eph, znodes, ans = cells[2], cells[3], cells[4], cells[5], cells[6], cells[7]
        for c in (role, zxid, conns, znodes):
            self.assertIn("(500s ago)", c["txt"])
            self.assertIn("from srvr: last read 500s ago", c["html"])
            self.assertIn("not current", c["html"])
        self.assertNotIn("ago)", eph["txt"])  # its own mntr read is current
        self.assertIn("from mntr: read 0.5s ago", eph["html"])
        self.assertIn("read 0.5s ago; its latest read failed: srvr: timed out", ans["txt"])
        self.assertNotIn("last good reading", ans["txt"])

    # --- finding 9: refusals only with mutated false; lost and unreadable replies are unknown
    def test_refusal_needs_mutated_false(self):
        """The audit's reproduction: {outcome: "refused", mutated missing} said "refused, nothing done"."""
        t = js("return interventionTxt({t: 1, path: '/api/fault', body: {}, outcome: 'refused', error: 'busy'}, 0);")
        self.assertNotIn("nothing done", t)
        self.assertIn("refused (whether anything changed is not recorded)", t)
        self.assertIn("refused (whether", js("return interventionTxt({outcome: 'refused', mutated: null, path: '/api/fault'}, 0);"))
        self.assertIn("refused, nothing done", js("return interventionTxt({outcome: 'refused', mutated: false, path: '/api/fault'}, 0);"))

    def test_lost_and_unreadable_replies(self):
        lost = page("globalThis.fetch = async () => { throw new TypeError('Failed to fetch'); };\n"
                    "return api('/api/fault', {kind: 'stop'}).then(() => null, e => ({msg: e.message, mutated: e.mutated, status: e.status}));")
        self.assertIsNone(lost["mutated"])
        self.assertIsNone(lost["status"])
        self.assertIn("no reply from the lab (Failed to fetch)", lost["msg"])
        self.assertIn("whether anything changed is not known", lost["msg"])
        get = page("globalThis.fetch = async () => { throw new TypeError('Failed to fetch'); };\n"
                   "return api('/api/runs').then(() => null, e => e.message);")
        self.assertNotIn("changed", get)
        bad = page("globalThis.fetch = async () => ({ok: true, status: 200, json: async () => { throw new Error('x'); }});\n"
                   "return api('/api/action', {action: 'x'}).then(() => null, e => ({msg: e.message, mutated: e.mutated}));")
        self.assertIsNone(bad["mutated"])
        self.assertIn("HTTP 200: the lab answered, but its reply could not be read, so whether anything changed is not known", bad["msg"])
        # the fault panel's own POST: an unreadable success is not "done"
        fp = page("globalThis.fetch = async () => ({ok: true, status: 200, json: async () => { throw new Error('x'); }});\n"
                  "return faultCall('/api/fault', {kind: 'stop'}, 'inject').then(() => ({txt: $('#f-msg').textContent, cls: $('#f-msg').className}));")
        self.assertIn("inject: the lab answered HTTP 200, but its reply could not be read, so whether anything changed is not known", fp["txt"])
        self.assertIn("bad", fp["cls"])
        self.assertNotIn("busy", fp["cls"])

    # --- stale text: a point's t is its measurement time, not its publication
    def test_point_time_is_measurement_time(self):
        html = LAB_HTML.read_text()
        self.assertNotIn("is when the lab published it", html)
        self.assertNotIn("only when the point was published", html)
        self.assertIn("is when the lab measured its tick", html)

    # --- C31 on the clients table, C32 on the lab-error event (the obs fixer's final shapes)
    def test_consumer_totals_are_lower_bounds_when_unchecked(self):
        def unchecked(f, c):
            f["clients"][1].update(unclassified=2, dups=0, ooo=0, reordered=0, dup_reordered=0)
        row = "return [...document.querySelectorAll('#clients tr')][1].innerHTML;"
        h = self.run_page(with_frame(message(T0), unchecked), row)
        self.assertIn("≥0", h)
        self.assertIn("2 deliveries not checked", h)
        self.assertNotIn("≥", self.run_page(message(T0), row))
        self.assertIn("not known", self.run_page(with_frame(message(T0), lambda f, c: f["clients"][1].update(unclassified=None)), row))
        self.assertIn("≥", js("return rateTxt({dt: 1, ooo: 0, counts: {ooo: 0, unclassified: 1}, anomalies_lower_bound: true}, 'ooo');"))

    def test_lab_error_event_age_moves_the_present(self):
        r = self.run_page(message(T0), "labError(JSON.stringify({error: 'x', age_s: 6})); return {now: now(), known: SS.ageKnown};")
        self.assertAlmostEqual(r["now"], T0 + 6)
        self.assertTrue(r["known"])
        self.assertAlmostEqual(self.run_page(message(T0), "labError(JSON.stringify({error: 'x', age_s: null})); return now();"), T0 + 0.05)


class StallUnknownWorkTest(unittest.TestCase):
    def test_unknown_work_is_never_a_zero_stall(self):
        """Audit-8 #8, page side: runs' null stall with unknown work, lower bounds, unknown ongoing and tail."""
        unk = page("return stallTxt({publish_stall_s: null, publish_stall_unknown_s: 4, publish_stall_tail_s: null}, 'publish');")
        self.assertIn("not known", unk)
        self.assertNotIn("0", unk.split("(")[0])
        lb = page("return stallTxt({publish_stall_s: 2, publish_stall_lower_bound: true, publish_stall_unknown_s: 3, "
                  "publish_stall_ongoing: null, publish_stall_tail_s: null}, 'publish');")
        self.assertTrue(lb.startswith("≥2"))
        self.assertIn("a lower bound", lb)
        self.assertIn("still going at the end is not known", lb)
        self.assertIn("at the last counted interval is not known", lb)
        self.assertIsNone(page("return stallTxt({}, 'publish');"))


class SteppedParityTest(unittest.TestCase):
    def test_stepped_matches_runs(self):
        """The page's stepped() follows runs.stepped on the same points."""
        from pulsarlab import runs
        pts = [{"t": 110, "dt": 1, "t_from": 109, "t_to": 110, "clock_step_s": 0.0},
               {"t": 110, "dt": 1, "t_from": 100, "t_to": 110, "clock_step_s": 0.0},
               {"t": 110, "dt": 1, "t_from": 109, "t_to": 110, "clock_step_s": 2.0},
               {"t": 110, "dt": 1, "t_from": 109, "t_to": 110},
               {"t": 110, "dt": 1, "t_from": 109},
               {"t": 110, "dt": 1, "clock_step_s": None},
               {"t": 110, "dt": 1}]
        got = js(f"return {json.dumps(pts)}.map(stepped);")
        self.assertEqual(got, [runs.stepped(p) for p in pts])


def _later(t, seq, **kw):
    """A non-full stream message carrying one new frame at wall time t with delivery cursor seq (C35), and
    the given series points, events and age_s."""
    m = message(t)
    m["full"] = False
    m["frames"][0]["seq"] = m["seq"] = m["age_seq"] = seq
    m["series"], m["events"] = kw.get("series", []), kw.get("events", [])
    if "inc" in kw:
        m["frames"][0]["inc"] = m["inc"] = kw["inc"]
    if "age_s" in kw:
        m["age_s"] = kw["age_s"]
    return m


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round10Test(unittest.TestCase):
    """Audit round 9, page side: anomaly totals under one coverage rule (finding 2, C31b), unknown frame age
    is unknown freshness (finding 4), counter-unknown stall seconds (finding 8, C36), delivery cursors
    (finding 10, C35), the clock-step marker (finding 15)."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 2: the saved-run evidence table
    def test_window_anomaly_totals_are_lower_bounds(self):
        """The audit's reproduction: totalQ({dups:0, unclassified:2, anomalies_lower_bound:true}, "dups") → 0."""
        self.assertEqual(page("return anomTotalQ({dups: 0, unclassified: 2, anomalies_lower_bound: true, counter_gap_s: 0, between_gap_s: 0, edge_gap_s: 0, span_wall_s: 100, covered_s: 100}, 'dups');"),
                         "≥0 (2 deliveries not checked)")
        # runs' C31 fields as it produces them, with seconds of unknown coverage (finding 1's fixture); C44 fields
        # with no holes (C56: complete)
        m = {"from": 100.0, "to": 200.0, "counted_to": 200.0, "seconds": 99, "acked": 4950, "recv": 4950, "dups": 0, "ooo": 0,
             "reordered": 0, "dup_reordered": 0, "unclassified": 0, "unclassified_unknown_s": 1, "reordered_unread_s": 1,
             "anomalies_lower_bound": True, "approx": False, **C56_FULL}
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done", "measurements": {"during": m}}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        rows = page(f"return MROWS.filter(([l]) => /order|duplicates/.test(l)).map(([l, k]) => [l, typeof k === 'function' ? k({json.dumps(m)}) : null]);")
        got = dict(rows)
        self.assertEqual(got["duplicates"], "≥0 (1 s whose classification coverage is not known)")
        self.assertEqual(got["out of order: first deliveries"],
                         "≥0 (1 s whose classification coverage is not known; 1 s whose order counters were not read)")
        self.assertIn("deliveries not checked for duplicates or order", h)
        self.assertIn("0, plus 1 s whose classification coverage is not known", h)
        self.assertNotIn("<td class=\"num\">0</td>", h.split("out of order (first")[1].split("</tr>")[0])
        # complete coverage: a 0 is a 0
        full = dict(m, unclassified_unknown_s=0, reordered_unread_s=0, anomalies_lower_bound=False)
        self.assertEqual(page(f"return anomTotalQ({json.dumps(full)}, 'dups');"), "0")
        # a record from before C31: not checked against coverage
        old = {k: v for k, v in full.items() if k not in ("unclassified", "unclassified_unknown_s", "anomalies_lower_bound")}
        self.assertEqual(page(f"return anomTotalQ({json.dumps(old)}, 'dups');"), "≥0 (classification coverage not reported)")
        self.assertEqual(page(f"return uncheckedQ({json.dumps(old)});"), "not recorded")
        # rebuilt from rates and not all checked
        self.assertIn("about 3, and a lower bound (2 deliveries not checked)",
                      page("return anomTotalQ({dups: 3, unclassified: 2, anomalies_lower_bound: true, approx: true, counter_gap_s: 0, between_gap_s: 0, edge_gap_s: 0, span_wall_s: 100, covered_s: 100}, 'dups');"))

    # --- finding 2, C31b: the delivery card's tiles
    def test_delivery_tiles_under_classification_coverage(self):
        """The audit's reproduction: accounting incomplete, two untracked deliveries: the card said "0 delivered
        again", "0 out of order: ..." as if checked. With C31b as obs produces it, each is "≥0 (2 deliveries not
        checked)"."""
        m = message(T0)
        m["delivery"].update(untracked=2, unclassified=2, classification_complete=False, dup_deliveries=0, reordered=0, dup_reordered=0,
                             coverage={"complete": False, "runs": 11, "max_runs": 10, "untracked_from_attempt": 8})
        tiles = "return [...document.querySelectorAll('#dc-tiles .tile')].map(e => e.textContent);"
        r = self.run_page(m, tiles)
        for label in ("delivered again", "out of order: first deliveries", "out of order: repeated deliveries"):
            self.assertIn(f"≥0 (2 deliveries not checked){label}", r)
            self.assertNotIn(f"0{label}", r)
        # complete: the bare count
        r = self.run_page(message(T0), tiles)
        self.assertIn("0delivered again", r)
        # incomplete without a count, and an older lab without the fields
        m2 = message(T0)
        m2["delivery"].update(unclassified=None, classification_complete=False)
        self.assertIn("≥0 (the lab marks these counts as lower bounds without saying how many deliveries it did not check)delivered again",
                      self.run_page(m2, tiles))
        m3 = message(T0)
        for k in ("unclassified", "classification_complete"):
            del m3["delivery"][k]
        self.assertIn("≥0 (classification coverage not reported)delivered again", self.run_page(m3, tiles))

    # --- finding 2: positive reconciliation findings
    def test_reconciliation_findings_under_coverage(self):
        rep = {"epoch": "e1", "verdict": "violated", "totals": {"attempted": 10, "unclassified": 2, "classification_complete": False},
               "workload": {}, "t": 1, "drained": True, "coverage": {"complete": True},
               "findings": [{"kind": "duplicates", "text": "3 deliveries repeated a message already delivered (at-least-once); 3 were processed again", "examples": []},
                            {"kind": "loss", "text": "1 acked messages were never delivered", "examples": []}]}
        h = page(f"return reportHtml({json.dumps(rep)}, false);")
        dup = h.split("<b>duplicates</b>")[1].split("</li>")[0]
        self.assertIn("(a lower bound: 2 deliveries not checked)", dup)
        self.assertNotIn("lower bound", h.split("<b>loss</b>")[1].split("</li>")[0])  # not a classifier output
        held = dict(rep, verdict="held", findings=[], window={"acked_not_received": 0})  # C41: held needs zero missing
        h = page(f"return reportHtml({json.dumps(held)}, false);")
        self.assertNotIn("in order, per conversation", h)
        self.assertIn("known only for the deliveries the classifier checked", h)
        # a report without its own fields: complete only when the same epoch's delivery coverage is complete now
        bare = dict(held, totals={"attempted": 10})
        self.assertIn("classification coverage not reported", page(f"return reportHtml({json.dumps(bare)}, false);"))
        d = message(T0)["delivery"]
        self.assertIn("in order, per conversation", page(f"return reportHtml({json.dumps(bare)}, false, {json.dumps(d)});"))
        self.assertNotIn("in order, per conversation", page(f"return reportHtml({json.dumps(bare)}, false, {json.dumps(dict(d, epoch='e9'))});"))
        acc = dict(bare, coverage={"complete": False})
        self.assertIn("the accounting limit was reached", page(f"return reportHtml({json.dumps(acc)}, false, {json.dumps(d)});"))
        # a saved run's reconciliation window: its duplicate and order counts under the same rule
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done",
               "reconcile": dict(rep, window={"from": "mark", "attempted": 10, "dup_messages": 0, "reordered": 0, "rejected_delivered": 0})}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("messages delivered more than once</td><td class=\"num\">≥0 (2 deliveries not checked)", h)
        self.assertIn("messages whose first delivery was out of order</td><td class=\"num\">≥0 (2 deliveries not checked)", h)
        self.assertIn("rejected, delivered anyway</td><td class=\"num\">0<", h)
        # on the card: the live report is qualified from the delivery reading
        m = message(T0)
        m["recon"] = {"report": rep}
        self.assertIn("(a lower bound: 2 deliveries not checked)", self.run_page(m, "return $('#dc-report').innerHTML;"))
        m["recon"] = {"report": bare}
        self.assertIn("in order, per conversation", self.run_page(m, "return $('#dc-report').innerHTML;"))
        m["delivery"].update(unclassified=4, classification_complete=False)
        self.assertNotIn("in order, per conversation", self.run_page(m, "return $('#dc-report').innerHTML;"))

    # --- finding 4: an unknown frame age is unknown freshness
    def test_missing_age_is_not_live_nor_current(self):
        """The audit's reproduction: a message with age_s null produced live=True, admin fresh=True."""
        code = ("const f = current(), T = tFor(f); let n = 0; effect = () => n++;"
                f"receive({json.dumps(json.dumps(_later(T0 + 1, seq_of(T0 + 1), age_s=None, events=[{'t': T0 + 1, 'kind': 'info', 'msg': 'partition 0 rolled to ledger 8'}])))});"
                "const g = current(), G = tFor(g);"
                "return {live: streamNow().live, stale: stale(), admin: srcs(g).admin, mode: $('#mode').textContent, effects: n,"
                " conn: connView(g.clients[1], G).state, fa: fieldAge(G - 0.1, G, 30), pill: $('#mode').className};")
        for age in (None, "missing"):
            m = message(T0)
            if age is None:
                m["age_s"] = None
            else:
                del m["age_s"]
            r = self.run_page(m, code)
            self.assertFalse(r["live"])
            self.assertTrue(r["stale"])
            self.assertTrue(r["admin"]["stale"])
            self.assertTrue(r["admin"]["age_lb"])
            self.assertNotEqual(r["mode"], "live")
            self.assertIn("freshness unknown", r["mode"])
            self.assertIn("did not report this frame's age", r["mode"])
            self.assertIn("stream connecting", r["mode"])  # the transport, said apart
            self.assertEqual(r["effects"], 0)
            self.assertIsNone(r["conn"])
            self.assertFalse(r["fa"]["fresh"])
            self.assertIn("read at least", r["fa"]["txt"])
            self.assertIn("bad", r["pill"])
        # the same frame re-sent with its age: known again, live, current
        again = _later(T0 + 1, seq_of(T0 + 1), age_s=0.1)
        m = message(T0)
        m["age_s"] = None
        r = self.run_page(m, "return {live: streamNow().live, admin: srcs(current()).admin.stale, known: SS.ageKnown};",
                          _later(T0 + 1, seq_of(T0 + 1), age_s=None), again)
        self.assertTrue(r["live"])
        self.assertFalse(r["admin"])
        self.assertTrue(r["known"])
        # replay of an older frame is aged to that frame's own time: not gated
        self.assertTrue(self.run_page(m, f"scrubT = {T0}; return fieldAge({T0} - 0.1, {T0}, 30).fresh;"))
        # pure helpers: unknown age never live; text says the transport separately
        st = js("return streamStatus({transport: 'open', advancedAt: 0, ageS: 0, ageKnown: false}, 100, 3000);")
        self.assertFalse(st["live"])
        self.assertIn("stream connected", js("return streamText(streamStatus({transport: 'open', advancedAt: 0, ageS: 0, ageKnown: false}, 100, 3000));"))
        self.assertFalse(js("return advance({frameT: null}, 100, null, 0).ageKnown;"))

    # --- finding 8, C36: unknown counter seconds
    def test_stall_counter_unknown(self):
        """The audit's fixture: three touching intervals, pending sends, no acks, the middle ack counter unknown:
        runs (C36) reports s=1, lower_bound true, counter_unknown_s 1; the page says ≥1 and why."""
        m = {"publish_stall_s": 1, "publish_stall_lower_bound": True, "publish_stall_unknown_s": 0, "publish_stall_counter_unknown_s": 1,
             "publish_stall_from": 100, "publish_stall_to": 101, "publish_stall_ongoing": None, "publish_stall_tail_s": None}
        t = page(f"return stallTxt({json.dumps(m)}, 'publish');")
        self.assertTrue(t.startswith("≥1"), t)
        self.assertIn("1 s of intervals whose acknowledgement count is not known", t)
        self.assertNotIn("pending work", t)
        self.assertIn("still going at the end is not known", t)
        # no stall established and only counter unknowns: not known, never 0
        u = page("return stallTxt({consume_stall_s: null, consume_stall_unknown_s: 0, consume_stall_counter_unknown_s: 3, consume_stall_tail_s: null}, 'consume');")
        self.assertTrue(u.startswith("not known"), u)
        self.assertIn("3 s of intervals whose receive count is not known", u)
        # both kinds together
        b = page("return stallTxt({publish_stall_s: 2, publish_stall_lower_bound: true, publish_stall_unknown_s: 1, publish_stall_counter_unknown_s: 2,"
                 " publish_stall_ongoing: false, publish_stall_tail_s: 0}, 'publish');")
        self.assertIn("1 s of intervals whose pending work was not read; 2 s of intervals whose acknowledgement count is not known", b)
        # unknown seconds without the flag still qualify the value
        self.assertTrue(page("return stallTxt({publish_stall_s: 0, publish_stall_counter_unknown_s: 2, publish_stall_tail_s: 0}, 'publish');").startswith("≥0"))

    # --- finding 10, C35: frames and points by (inc, seq), never by wall time
    def test_backward_wall_step_keeps_the_frame(self):
        """The audit's reproduction: after frame 1000, a newly produced frame 901 was ignored (current().t stayed 1000)."""
        step = _pt(T0 - 99, clock_step_s=-100.0, t_from=T0 - 100 + 1, t_to=T0 - 99)
        step["seq"] = seq_of(T0) + 1
        later = _later(T0 - 99, seq_of(T0) + 1, age_s=2.0, series=[step])
        r = self.run_page(message(T0), "return {t: current().t, n: frames.length, st: series[series.length - 1].t, now: now(),"
                          " marks: [...(renderLane(), document.querySelectorAll('#c-lane rect.clockstep title'))].map(e => e.textContent)};", later)
        self.assertEqual(r["t"], T0 - 99)
        self.assertEqual(r["n"], 2)
        self.assertEqual(r["st"], T0 - 99)
        # the present follows the newest frame's own age, never less than its age_s
        self.assertAlmostEqual(r["now"], T0 - 99 + 2.0)
        # an older seq (a re-sent retained frame) is not admitted; the same frame re-sent only adds age
        old = _later(T0 + 5, seq_of(T0) - 1, age_s=0.1)
        same = _later(T0 - 99, seq_of(T0) + 1, age_s=7.0)
        r = self.run_page(message(T0), "return {t: current().t, n: frames.length, now: now()};", later, old, same)
        self.assertEqual((r["t"], r["n"]), (T0 - 99, 2))
        self.assertAlmostEqual(r["now"], T0 - 99 + 7.0)
        # another incarnation resets frames and series
        p2 = _pt(T0 + 3)
        p2.update(inc="lab-2", seq=1)
        other = _later(T0 + 3, 1, inc="lab-2", age_s=0.1, series=[p2])
        r = self.run_page(message(T0), "return {incs: frames.map(f => f.inc), n: series.length, now: now()};", later, other)
        self.assertEqual(r["incs"], ["lab-2"])
        self.assertEqual(r["n"], 1)
        self.assertAlmostEqual(r["now"], T0 + 3.1)

    def test_cursor_helpers(self):
        self.assertEqual(js("return [cursorCmp(null, {t: 1}), cursorCmp({inc: 'a', seq: 2, t: 9}, {inc: 'a', seq: 3, t: 1}),"
                            " cursorCmp({inc: 'a', seq: 2}, {inc: 'a', seq: 2}), cursorCmp({inc: 'a', seq: 2}, {inc: 'a', seq: 1}),"
                            " cursorCmp({inc: 'a', seq: 2}, {inc: 'b', seq: 1}), cursorCmp({t: 5}, {inc: 'a', seq: 1}),"
                            " cursorCmp({t: 5}, {t: 6}), cursorCmp({t: 5}, {t: 4})];"),
                         ["newer", "newer", "same", "older", "reset", "reset", "newer", "older"])
        r = js("const l = [{inc: 'a', seq: 1}]; const x = admit(l, [{inc: 'a', seq: 3}, {inc: 'a', seq: 2}, {inc: 'b', seq: 1}, {inc: 'b', seq: 2}]);"
               " return {l: x.list.map(f => f.inc + f.seq), added: x.added.map(f => f.inc + f.seq), reset: x.reset};")
        self.assertEqual(r, {"l": ["b1", "b2"], "added": ["b1", "b2"], "reset": True})
        self.assertEqual(js("return newestOf([{t: 9, inc: 'a', seq: 1}, {t: 1, inc: 'a', seq: 2}]).t;"), 1)

    # --- finding 15: the clock-step marker formats clockStepOf(p)
    def test_step_marker_uses_the_worked_out_step(self):
        t = js("return stepTxt({t: 110, t_from: 100, t_to: 110, dt: 1, clock_step_s: 0});")
        self.assertIn("stepped forward by 9.0s", t)
        self.assertNotIn("back", t)
        u = js("return stepTxt({t: 110, t_from: 109});")
        self.assertIn("cannot be worked out", u)
        self.assertNotIn("forward", u)
        self.assertNotIn("back by", u)
        self.assertIn("stepped back by 2.0s", js("return stepTxt({t: 10, t_from: 9, t_to: 10, dt: 1, clock_step_s: -2});"))

    def test_age_describes_the_age_seq_frame(self):
        """obs's final C35 shape: an incremental message carries every frame after the last seq sent (earlier
        ones lite, the newest whole) and age_seq, the frame its age_s describes; a re-send keeps the seq."""
        s0 = seq_of(T0)
        m = _later(T0 + 2, s0 + 2, age_s=5.0)
        lite = {"t": T0 + 1, "inc": INC, "seq": s0 + 1}
        m["frames"].insert(0, lite)
        m["age_seq"] = s0 + 1  # the age is the earlier frame's
        r = self.run_page(message(T0), "return {n: frames.length, t: current().t, now: now(), known: SS.ageKnown};", m)
        self.assertEqual(r["n"], 3)
        self.assertEqual(r["t"], T0 + 2)
        self.assertAlmostEqual(r["now"], T0 + 1 + 5.0)  # anchored on the frame the age describes
        self.assertTrue(r["known"])
        # age_seq names a frame neither in the message nor the page's anchor: the newest's age is unknown
        m2 = _later(T0 + 2, s0 + 2, age_s=0.1)
        m2["age_seq"] = s0 + 7
        self.assertFalse(self.run_page(message(T0), "return streamNow().live;", m2))
        # age_seq naming the page's current anchor, with no frame carried: only adds age
        m3 = _later(T0, s0, age_s=4.0)
        m3["frames"] = []
        self.assertAlmostEqual(self.run_page(message(T0), "return now();", m3), T0 + 4.0)
        # the re-send of the newest frame and point with the same seq is not new data
        p = _pt(T0)
        again = _later(T0, s0, age_s=1.0, series=[p])
        r = self.run_page(dict(message(T0), series=[p]), "return {n: frames.length, s: series.length, now: now()};", again)
        self.assertEqual((r["n"], r["s"]), (1, 1))
        self.assertAlmostEqual(r["now"], T0 + 1.0)

    def test_finding_already_at_least_is_not_qualified_twice(self):
        rep = {"epoch": "e1", "verdict": "inconclusive", "totals": {"unclassified": 2, "classification_complete": False}, "workload": {}, "t": 1,
               "findings": [{"kind": "duplicates", "text": "at least 3 deliveries repeated a message already delivered", "examples": []},
                            {"kind": "classification", "text": "2 deliveries were not checked for duplicates or order", "examples": []}]}
        h = page(f"return reportHtml({json.dumps(rep)}, false);")
        self.assertNotIn("a lower bound", h)
        self.assertIn("<b>classification</b>: 2 deliveries were not checked", h)


@unittest.skipUnless(shutil.which("node"), "node not installed")
class ObligationsTest(unittest.TestCase):
    """The ops helper's unresolved cleanup obligations are shown with an acknowledge button, and resolved
    ones say how they were resolved: never as reverted."""

    def test_open_and_resolved(self):
        h = js("""return obligationsHtml({unresolved: [{id: 'u-0123456789ab', label: 'broker-1', kind: 'stop',
          problem: 'saved fault refused', since: 100, last_check: {at: 150, ok: false, detail: 'container exited'}}],
          unresolved_resolved: [{id: 'u-aaaaaaaaaaaa', label: 'bookie-2', problem: 'p', resolved_at: 140,
          resolved_how: 'acknowledged', note: 'n'}], unresolved_resolved_dropped: 2}, 155, 160);""")
        self.assertIn("1 unresolved cleanup obligation", h)
        self.assertIn('data-ack="u-0123456789ab"', h)
        self.assertIn("not resolved (container exited)", h)
        self.assertIn("acknowledged, not read back as resolved", h)
        self.assertIn("+2 older no longer kept", h)

    def test_absent_store_list_shows_nothing(self):
        self.assertEqual(js("return obligationsHtml({save_error: null}, 1, 2);"), "")
        self.assertEqual(js("return obligationsHtml({unresolved: []}, 1, 2);"), "")


def _frames_msg(walls, seq0=1):
    """A full stream message whose frames carry the given wall times in delivery order, with seqs seq0, seq0+1, ...
    (C35): e.g. a backward wall step between two of them."""
    m = message(walls[-1])
    f0 = m["frames"][0]
    m["frames"] = [dict(copy.deepcopy(f0), t=t, seq=seq0 + i) for i, t in enumerate(walls)]
    m["seq"] = m["age_seq"] = seq0 + len(walls) - 1
    return m


def _rep(**kw):
    rep = {"epoch": "e1", "verdict": "inconclusive", "drained": True, "t": 1, "workload": {}, "coverage": {"complete": True},
           "totals": {"attempted": 1, "unclassified": 1, "classification_complete": False, "unreadable": 1},
           "why_not": "1 deliveries had an unreadable payload: which messages they were is not known, so they may be any message of this epoch",
           "findings": [{"kind": "loss", "text": "1 acked messages were never delivered", "examples": ["c#1"]}]}
    rep.update(kw)
    return rep


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round11Test(unittest.TestCase):
    """Audit round 10, page side: why_not and identity completeness (finding 1, C37), lower-bound verdict
    measurements (finding 2, C38), tail-stall uncertainty (finding 3, C36b), replay by frame identity (finding 6),
    unknown or stale freshness cancels animation (finding 7), total command rendering (finding 10), the static
    fault explanations (finding 12)."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 1, C37
    def test_unreadable_delivery_keeps_why_not_and_no_definitive_loss(self):
        """The audit's reproduction: drained, inconclusive (an unreadable payload), a loss finding. The page hid
        why_not because drained was true, and showed the loss as established."""
        rep = _rep()  # as convo.py produced it before C37: no identity_complete, totals.unreadable 1
        h = page(f"return reportHtml({json.dumps(rep)}, true);")
        self.assertIn("<b>Not conclusive:</b> 1 deliveries had an unreadable payload", h)
        self.assertIn('"not observed delivered", not established as lost: 1 delivery could not be identified', h)
        loss = h.split("<b>loss</b>")[1].split("</li>")[0]
        self.assertIn("(not established as lost: 1 delivery could not be identified (unreadable payload), so it may be any of these)", loss)
        # C37 as obs produces it: identity_complete false, the finding is "missing"
        c37 = _rep(identity_complete=False, totals=dict(rep["totals"], identity_complete=False),
                   findings=[{"kind": "missing", "text": "1 acked messages not observed delivered; 1 deliveries could not be identified, so they may be any of these", "examples": []}])
        h = page(f"return reportHtml({json.dumps(c37)}, true);")
        self.assertIn("<b>Not conclusive:</b>", h)
        self.assertIn("not established as lost", h)
        self.assertNotIn("not received yet", h)
        self.assertIn('data-flag="unresolved"', h)
        self.assertNotIn('data-flag="lost"', h)
        # identity_complete on totals alone is read too, and wins over a count
        t_only = _rep(totals={"attempted": 1, "identity_complete": False})
        self.assertIn("some deliveries could not be identified", page(f"return reportHtml({json.dumps(t_only)}, true);"))
        # complete drain, every delivery identified, a violated verdict: the loss stands, no "not conclusive"
        ok = _rep(verdict="violated", why_not="", identity_complete=True,
                  totals={"attempted": 1, "unclassified": 0, "classification_complete": True, "unreadable": 0, "identity_complete": True})
        h = page(f"return reportHtml({json.dumps(ok)}, true);")
        self.assertNotIn("Not conclusive", h)
        self.assertNotIn("not established", h)
        # drained, identities complete, but inconclusive for another reason (the accounting limit): why_not shown
        acc = dict(ok, verdict="inconclusive", why_not="delivery accounting reached its limit", coverage={"complete": False}, findings=[])
        h = page(f"return reportHtml({json.dumps(acc)}, true);")
        self.assertIn("<b>Not conclusive:</b> delivery accounting reached its limit.", h)
        self.assertNotIn("not established as lost", h)
        # a report from before C37 without the unreadable count: identity unknown, a loss is not established
        old = _rep(verdict="violated", why_not="", totals={"attempted": 1})
        self.assertIn("whether every delivery was identified is not in this report", page(f"return reportHtml({json.dumps(old)}, true);"))
        # not drained: as before
        nd = _rep(drained=False, why_not="the drain timed out", findings=[])
        self.assertIn('the drain timed out. Missing messages are "not received yet", not lost.', page(f"return reportHtml({json.dumps(nd)}, true);"))

    def test_identity_on_the_card_and_the_saved_run(self):
        m = message(T0)
        m["recon"] = {"report": dict(_rep(), epoch=m["delivery"]["epoch"])}
        h = self.run_page(m, "return $('#dc-report').innerHTML;")
        self.assertIn("1 deliveries had an unreadable payload", h)
        self.assertIn("not established as lost", h)
        tiles = self.run_page(m, "return [...document.querySelectorAll('#dc-tiles .tile')].map(e => e.title).join(' | ');")
        self.assertIn("Loss only after a complete drain in which every delivery was identified", tiles)
        # obs's C37 shape on the card: meta.delivery.identity_complete false
        m["delivery"].update(identity_complete=False, unreadable=1)
        tiles = self.run_page(m, "return [...document.querySelectorAll('#dc-tiles .tile')].map(e => e.title).join(' | ');")
        self.assertIn("Some deliveries of this epoch could not be identified (unreadable payload), so loss cannot be established for this epoch (1 so far)", tiles)
        # identity_complete only on the report's window; and a loss named with the accounting incomplete
        w_only = _rep(totals={"attempted": 1}, window={"identity_complete": False})
        self.assertIn("some deliveries could not be identified", page(f"return reportHtml({json.dumps(w_only)}, true);"))
        acc = _rep(verdict="violated", why_not="", identity_complete=True, coverage={"complete": False})
        loss = page(f"return reportHtml({json.dumps(acc)}, true);").split("<b>loss</b>")[1].split("</li>")[0]
        self.assertIn("not established as lost: the accounting limit was reached", loss)
        # obs's exact C37 finding text
        c37 = _rep(identity_complete=False, findings=[{"kind": "missing", "text": "1 acked messages were not observed delivered; 1 deliveries could not be identified, so they may be any of these", "examples": []}])
        self.assertIn("<b>missing</b>: 1 acked messages were not observed delivered; 1 deliveries could not be identified", page(f"return reportHtml({json.dumps(c37)}, true);"))
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done", "reconcile": dict(_rep(), window={"from": "mark", "attempted": 1})}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("<b>Not conclusive:</b> 1 deliveries had an unreadable payload", h)
        self.assertIn("not established as lost", h)

    # --- finding 2, C38
    def test_verdict_measurements_keep_their_lower_bound(self):
        """The audit's reproduction: two unchecked deliveries, zero classified anomalies: the verdict table said
        <td>0</td> for out-of-order and duplicate messages."""
        span = "of the run window"
        items = [{"name": "out-of-order messages (first delivery)", "value": 0, "unit": "at least", "note": span, "lower_bound": True, "unchecked": 2},
                 {"name": "messages delivered more than once", "value": 0, "unit": "", "note": span, "lower_bound": True, "unchecked": 2},
                 {"name": "messages delivered again after a later message", "value": 3, "unit": "", "note": span, "lower_bound": True, "unchecked": None},
                 {"name": "messages processed more than once", "value": 0, "unit": "", "note": span, "lower_bound": False, "unchecked": 0},
                 {"name": "sends never answered", "value": 0, "unit": "", "note": ""}]
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done", "verdict": {"outcome": "inconclusive", "text": "x", "measurements": items}}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        def row(name):
            return h.split(f"<td>{name}</td><td>")[1].split("</td>")[0]
        self.assertIn("≥0 (2 deliveries not checked)", row("out-of-order messages (first delivery)"))
        self.assertNotIn("at least", row("out-of-order messages (first delivery)"))  # not repeated after "≥"
        self.assertIn("≥0 (2 deliveries not checked)", row("messages delivered more than once"))
        self.assertIn("≥3 (coverage not known)", row("messages delivered again after a later message"))
        self.assertEqual(row("messages processed more than once"), "0")
        self.assertEqual(row("sends never answered"), "0")
        # the run panel's measure list uses the same rule
        r = page(f"Run.sel = 0; return Run.resultHtml({json.dumps(rec)});")
        self.assertIn("≥0 (2 deliveries not checked)", r)
        # a record from before C38 (no lower_bound): the four reconciliation rows take the report's coverage
        old = [{k: v for k, v in i.items() if k not in ("lower_bound", "unchecked")} for i in items]
        rep = {"epoch": "e1", "verdict": "held", "drained": True, "t": 1, "workload": {}, "findings": [],
               "totals": {"attempted": 5, "unclassified": 2, "classification_complete": False}}
        rec2 = dict(rec, verdict={"outcome": "held", "text": "x", "measurements": old}, reconcile=dict(rep, window={"from": "mark"}))
        h = page(f"return evidenceHtml({json.dumps(rec2)});")
        self.assertIn("<td>messages processed more than once</td><td><span class=\"warn-t\" title=\"a lower bound: 2 deliveries not checked\">≥0 (2 deliveries not checked)", h)
        self.assertIn("<td>sends never answered</td><td>0</td>", h)

    # --- finding 3, C36b
    def test_tail_stall_is_not_compared_across_uncertainty(self):
        """The audit's reproduction: s=2 lower_bound, ongoing false, tail_s=1 with an unknown counter interval
        inside it: "a shorter one of 1.0 s" / "a different, 1 s stall" was said, though the tail may be longer."""
        m = {"publish_stall_s": 2, "publish_stall_lower_bound": True, "publish_stall_unknown_s": 0, "publish_stall_counter_unknown_s": 1,
             "publish_stall_from": 100, "publish_stall_to": 102, "publish_stall_ongoing": False, "publish_stall_tail_s": 1,
             "publish_stall_tail_lower_bound": True, "counted_to": 110, "to": 110}
        t = page(f"return stallTxt({json.dumps(m)}, 'publish');")
        self.assertNotIn("shorter", t)
        self.assertNotIn("different", t)
        self.assertIn("a stall of at least 1 s was ongoing at the end", t)
        self.assertIn("may be longer", t)
        # the longest a lower bound, the tail counted exactly: still no comparison
        t = page(f"return stallTxt({json.dumps(dict(m, publish_stall_tail_lower_bound=False, publish_stall_tail_separate=True))}, 'publish');")
        self.assertNotIn("different", t)
        self.assertIn("how it compares with the one above is not known", t)
        # both exact and separated by a measurement (C40): the tail is another stall
        ex = dict(m, publish_stall_lower_bound=False, publish_stall_counter_unknown_s=0, publish_stall_tail_lower_bound=False,
                  publish_stall_tail_separate=True, publish_stall_ended=True)
        self.assertIn("a different, 1 s stall was ongoing at the end", page(f"return stallTxt({json.dumps(ex)}, 'publish');"))
        # the longest is the tail and the tail is a lower bound
        on = dict(ex, publish_stall_ongoing=True, publish_stall_tail_s=2, publish_stall_tail_lower_bound=True)
        self.assertIn("so it may be longer", page(f"return stallTxt({json.dumps(on)}, 'publish');"))
        # every counter unknown (C36b): s null, counter_unknown_s their sum: not known, never 0
        u = page("return stallTxt({consume_stall_s: null, consume_stall_unknown_s: 0, consume_stall_counter_unknown_s: 4, consume_stall_tail_s: null, consume_stall_tail_lower_bound: true}, 'consume');")
        self.assertTrue(u.startswith("not known (4 s of intervals whose receive count is not known)"), u)

    # --- finding 6: replay by frame identity
    def test_replay_selects_the_frame_itself(self):
        """The audit's reproduction: seqs 1..4 at wall 1000, 1001, 1000, 1001; goTo(2) showed seq 1."""
        m = _frames_msg([T0, T0 + 1, T0, T0 + 1])
        r = self.run_page(m, "goTo(2); return {seq: current().seq, pos: Number(scrub.value), label: $('#scrub-label').textContent};")
        self.assertEqual(r["seq"], 3)
        self.assertEqual(r["pos"], 2)
        self.assertIn("1 frame back", r["label"])
        # a newer frame arrives (another backward step): the replay stays on seq 3
        nxt = _later(T0 - 5, 5, age_s=0.1)
        r = self.run_page(m, "goTo(2); " + feed(nxt) + "return {seq: current().seq, pos: Number(scrub.value), n: frames.length};")
        self.assertEqual(r, {"seq": 3, "pos": 2, "n": 5})
        # a full message replaces the objects: the selection follows the cursor, not the wall time
        r = self.run_page(m, "goTo(0); " + feed(_frames_msg([T0, T0 + 1, T0, T0 + 1])) + "return current().seq;")
        self.assertEqual(r, 1)
        # the selected frame dropped from the front: the earliest kept frame after it, never one by wall time
        self.assertEqual(js("return frameIndex([{inc: 'a', seq: 5, t: 1}, {inc: 'a', seq: 6, t: 9}], {inc: 'a', seq: 3, t: 9});"), {"i": 0, "same": False})
        self.assertEqual(js("return frameIndex([{inc: 'a', seq: 5, t: 1}, {inc: 'a', seq: 6, t: 9}], {inc: 'a', seq: 6, t: 1});"), {"i": 1, "same": True})

    def test_chart_click_and_legend_by_cursor(self):
        # points of the same ticks as the frames (one counter, C35)
        self.assertEqual(js("const fs = [{inc: 'a', seq: 1, t: 1000}, {inc: 'a', seq: 2, t: 1001}, {inc: 'a', seq: 3, t: 1000}];"
                            " return [frameIndexForPoint(fs, {inc: 'a', seq: 3, t: 1000}), frameIndexForPoint(fs, {inc: 'a', seq: 1, t: 1000}),"
                            " frameIndexForPoint(fs, {inc: 'b', seq: 1, t: 1000})];"), [2, 0, -1])
        self.assertEqual(js("const ps = [{inc: 'a', seq: 1, t: 1000, v: 'p1'}, {inc: 'a', seq: 3, t: 1000, v: 'p3'}];"
                            " return [pointOfFrame(ps, {inc: 'a', seq: 3, t: 1000}).v, pointOfFrame(ps, {inc: 'a', seq: 2, t: 1001}).v];"), ["p3", "p1"])
        # older lab without cursors: the wall time is all there is
        self.assertEqual(js("return frameIndexForPoint([{t: 1}, {t: 2}, {t: 3}], {t: 2.5});"), 1)
        m = _frames_msg([T0, T0 + 1, T0, T0 + 1])
        r = self.run_page(m, "chartGo({inc: INC_, seq: 3, t: 1000}); return current().seq;".replace("INC_", json.dumps(INC)))
        self.assertEqual(r, 3)

    def test_recent_nodes_by_delivery_order(self):
        """recent(): the frames up to the drawn one by delivery order: after a backward step an earlier frame with
        a later wall time is still the past, and a later frame with an earlier wall time is not."""
        m = _frames_msg([T0, T0 + 1, T0, T0 + 1])
        m["frames"][1]["cluster"] = dict(m["frames"][1]["cluster"], brokers=["broker-1", "broker-7"])
        m["frames"][3]["cluster"] = dict(m["frames"][3]["cluster"], brokers=["broker-1", "broker-9"])
        r = self.run_page(m, "return recent(frames[2], 'brokers').map(b => b.name);")
        self.assertIn("broker-7", r)  # delivered before frame 3 (seq 3), though its wall time is later
        self.assertNotIn("broker-9", r)  # delivered after it, though its wall time is not later

    # --- finding 7: unknown or stale freshness cancels animation
    def _sample(self):
        return {"id": "s1", "t_send": T0 - 1, "producer": "producer-1", "key": "k", "mode": "direct", "partition": 0,
                "ledger": 7, "entry": 1, "owner": "broker-1", "owner_state": "owned", "owner_read_at": T0 - 1.2, **OWN_FIELDS,
                "t_ack": T0 - 0.99, "result": "Ok", "t_recv": None, "consumer": None, "status": "complete", "ensemble": ["bookie-1"],
                "ack_ms": 3, "recv_ms": None}

    def test_unknown_age_cancels_running_animation(self):
        """The audit's reproduction: a known-age frame starts an animation; a newer frame with age_s null left
        live=false, dotsAfter=1, callbackAllowed=true."""
        s = json.dumps(self._sample())
        code = (f"playSample({s}); floatText(10, 10, 'x'); const gen = liveGen, before = dots.length;"
                f" playSamples([{s}]); const pend = __held.timeouts.slice(-1);"
                + feed(_later(T0 + 1, seq_of(T0 + 1), age_s=None)) +
                "pend.forEach(x => x.fn()); const afterTimers = dots.length;"
                " for (let i = 0; i < 5; i++) { __clock.ms += 50; loop(__clock.ms); }"
                " return {before, live: streamNow().live, known: SS.ageKnown, dots: dots.length, afterTimers, fx: G.fx.childNodes.length,"
                " callbackAllowed: liveOk(gen), nowAllowed: liveOk(liveGen)};")
        r = self.run_page(message(T0), code)
        self.assertGreater(r["before"], 0)
        self.assertFalse(r["live"])
        self.assertFalse(r["known"])
        self.assertEqual(r["dots"], 0)
        self.assertEqual(r["afterTimers"], 0)
        self.assertEqual(r["fx"], 0)
        self.assertFalse(r["callbackAllowed"])
        self.assertFalse(r["nowAllowed"])

    def test_stale_data_cancels_animation(self):
        s = json.dumps(self._sample())
        r = self.run_page(message(T0), f"playSample({s}); const gen = liveGen, before = dots.length;"
                          " __clock.ms += 4000; loop(__clock.ms); return {before, dots: dots.length, ok: liveOk(gen), live: streamNow().live};")
        self.assertGreater(r["before"], 0)
        self.assertEqual((r["dots"], r["ok"], r["live"]), (0, False, False))
        # live again: new work runs
        r = self.run_page(message(T0), f"__clock.ms += 4000; loop(__clock.ms); SS.advancedAt = __clock.ms; loop(__clock.ms); playSample({s}); return dots.length;")
        self.assertGreater(r, 0)

    # --- finding 10: command rendering is total
    def test_command_rendering_never_throws(self):
        """The audit's reproduction: {"commands": [{"cmd": "docker ps"}]} made evidenceHtml throw."""
        shapes = [[{"cmd": "docker ps"}], [{"cmd": 5}], [None], [["docker", "ps"]], ["docker ps"], [7],
                  [{"cmd": ["a b"], "env": {"X": 1}, "state": {"x": 1}}], [{"cmd": ["docker", "ps"], "state": "done", "rc": 0}],
                  [{"line": 3, "cmd": None}], [{"env": [1, 2], "cmd": [1, None, {"a": 1}]}]]
        out = page(f"return {json.dumps(shapes)}.map(l => cmdsHtml(l));")
        self.assertIn("$ docker ps", out[0])
        self.assertIn("unreadable command: 5", out[1])
        self.assertIn("unreadable command entry: null", out[2])
        self.assertIn("$ docker ps", out[3])
        self.assertIn("outcome was not recorded", out[3])
        self.assertIn("$ docker ps", out[4])
        self.assertIn("X=1 &#39;a b&#39;".replace("&#39;", "'"), out[6])
        self.assertIn('state {&quot;x&quot;:1}', out[6])
        self.assertIn("exit 0", out[7])
        self.assertIn("command not recorded", out[8])
        # the run store's normalized shapes (runs, round 11)
        norm = page("return cmdsHtml([{cmd: ['docker', 'ps'], line: null, state: null, rc: null, legacy: 'a bare argv list'},"
                    " {cmd: null, line: null, state: null, rc: null, unreadable: 'cmd is not a list', raw: '{\\\"cmd\\\": 5}'}]);")
        self.assertIn("$ docker ps", norm)
        self.assertIn("an older record&#39;s command (a bare argv list)".replace("&#39;", "'"), norm)
        self.assertIn("(unreadable command entry: cmd is not a list; as recorded: {", norm)
        self.assertNotIn("$ \n", norm)
        self.assertIn("unreadable result entry: null", page("return resultsHtml([null, {ok: true, message: 'm'}]);"))
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done",
               "actions": [{"phase": "inject", "via": "ops", "t": 100, "ok": True, "commands": [{"cmd": "docker ps"}]}],
               "fault_commands": {"labels": ["broker-1"], "read_at": 101, "active": [{"label": "broker-1", "kind": "stop", "commands": [{"cmd": "docker ps"}, None]}], "ended": []},
               "interventions": [{"t": 100, "path": "/api/ops", "outcome": "ok", "commands": [["docker", "ps"]]}]}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("$ docker ps", h)
        self.assertNotIn("could not be shown", h)
        # a section that cannot be drawn says so; the rest of the evidence is still shown
        bad = dict(rec, fault_effect={"labels": "broker-1", "requested": [100, 110]})
        h = page(f"return evidenceHtml({json.dumps(bad)});")
        self.assertIn("Fault lifetime: this part of the record could not be shown", h)
        self.assertIn("<h3>Fault commands</h3>", h)
        self.assertIn("<h3>Delivery reconciliation</h3>", h)

    # --- finding 12: the switches' explanations
    def test_switch_explanations_state_mechanisms_only(self):
        txt = page("return [...document.querySelectorAll('details.cheat .note')].map(e => e.textContent).join(' ');")
        for claim in ("closes its sessions and connections", "every round trip", "thinks it is fine", "connects still succeed",
                      "others find out from timeouts", "(timeouts)", "(fast failure)"):
            self.assertNotIn(claim, txt)
        self.assertIn("not assumed here", txt)
        self.assertIn("A clean shutdown is asked for, not established", txt)
        self.assertIn("The process itself is not touched", txt)


def _series_msg(walls, seq0=1):
    """_frames_msg with a series point of the same tick (same inc and seq, C35) for each frame."""
    m = _frames_msg(walls, seq0)
    m["series"] = [_pt(t, seq=seq0 + i) for i, t in enumerate(walls)]
    return m


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round12Test(unittest.TestCase):
    """Audit round 11, page side: saved verdicts reassessed (finding 1, C39), loss needs all three predicates
    explicitly true (finding 2), coverage for every legacy anomaly row (finding 4), chart clicks pick by cursor
    (finding 5), no invented departure ages (finding 6), fault strings state mechanisms only (finding 8), stall
    continuity across gaps (C40)."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 1 (page), C39
    def _saved(self, **ra):
        reassessed = {"loss": "not_supported", "processing": None,
                      "why": ["1 delivery could not be identified (unreadable payload), so it may be any of these"], "rules": "C37"}
        reassessed.update(ra)
        return {"id": "r1", "title": "t", "started": 99.0, "ended": 120.0, "state": "done",
                "verdict": {"outcome": "measured", "text": "After a complete drain, 1 acknowledged messages were not delivered.", "measurements": []},
                "reassessed": reassessed}

    def test_saved_verdict_is_qualified_where_it_is_shown(self):
        """The audit's reproduction: a saved result with an unreadable delivery still displayed "After a complete
        drain, 1 acknowledged messages were not delivered." unqualified, in the main verdict and run history."""
        rec = self._saved()
        for code in (f"return verdictHtml({json.dumps(rec)});", f"return evidenceHtml({json.dumps(rec)});",
                     f"Run.sel = 0; return Run.resultHtml({json.dumps(rec)});"):
            h = page(code)
            self.assertIn("This saved verdict&#39;s loss claim is not supported under the current rules: 1 delivery could not be identified".replace("&#39;", "'"),
                          h.replace("&#39;", "'"))
            # the historical text is kept as it was saved, after the qualifier
            self.assertIn("After a complete drain, 1 acknowledged messages were not delivered.", h)
            self.assertLess(h.index("not supported under the current rules"), h.index("After a complete drain"))
        unk = page(f"return verdictHtml({json.dumps(self._saved(loss='unknown', why=['the record keeps no reconciliation']))});")
        self.assertIn("loss claim cannot be checked under the current rules: the record keeps no reconciliation", unk.replace("&#39;", "'"))
        proc = page(f"return verdictHtml({json.dumps(self._saved(loss='supported', processing='not_supported'))});")
        self.assertIn("claim that every received message was processed is not supported", proc.replace("&#39;", "'"))
        self.assertNotIn("loss claim", proc)
        ok = page(f"return verdictHtml({json.dumps(self._saved(loss='supported', processing=None))});")
        self.assertNotIn("qualified", ok)
        self.assertNotIn("not supported", ok)
        # a record from a run store without C39: not taken as supported
        old = {k: v for k, v in rec.items() if k != "reassessed"}
        self.assertIn("was not reassessed under the current accounting rules", page(f"return verdictHtml({json.dumps(old)});"))
        # the run history row, through refreshRuns as the page calls it
        summ = {"id": "r1", "title": "t", "experiment": "e", "started": 99.0, "state": "done", "outcome": "measured",
                "verdict": rec["verdict"]["text"], "reassessed": rec["reassessed"]}
        row = page("globalThis.fetch = async () => ({ok: true, status: 200, json: async () => ("
                   + json.dumps({"runs": [summ], "store": {"dir": "/data"}}) + ")});\n"
                   "return refreshRuns().then(() => $('#runs').innerHTML);")
        self.assertIn("loss claim not supported under the current rules", row)
        self.assertIn("After a complete drain", row)

    def test_processing_statement_needs_identity(self):
        """The audit's reproduction: processing.complete true plus totals.unreadable 1 still said "every received
        message was processed"."""
        rep = _rep(verdict="inconclusive", processing={"complete": True, "unprocessed": 0}, findings=[])
        h = page(f"return reportHtml({json.dumps(rep)}, true);")
        self.assertNotIn("Processing: every received message was processed", h)
        self.assertIn("whether every received message was processed is not established", h)
        full = _rep(verdict="held", why_not="", identity_complete=True, processing={"complete": True, "unprocessed": 0}, findings=[],
                    totals={"attempted": 1, "unclassified": 0, "classification_complete": True, "unreadable": 0, "identity_complete": True})
        self.assertIn("Processing: every received message was processed", page(f"return reportHtml({json.dumps(full)}, true);"))

    # --- finding 2: loss needs drained, coverage.complete and identity_complete, each explicitly true
    def test_missing_coverage_is_not_complete_accounting(self):
        """The audit's reproduction: drained, identity_complete, no coverage, a violated loss finding: shown as an
        unqualified loss with a violated badge beside "accounting coverage not reported"."""
        rep = {"drained": True, "identity_complete": True, "totals": {"unreadable": 0}, "verdict": "violated",
               "findings": [{"kind": "loss", "text": "1 acked messages were never delivered"}]}
        h = page(f"return reportHtml({json.dumps(rep)}, true);")
        loss = h.split("<b>loss</b>")[1].split("</li>")[0]
        self.assertIn("not established as lost: accounting coverage is not reported", loss)
        self.assertNotIn('class="verdict violated"', h)
        self.assertIn("? loss not established", h)
        self.assertIn("<b>Loss not established:</b> accounting coverage is not reported", h)
        for cov in (None, {}, {"complete": None}):
            r = dict(rep, coverage=cov)
            self.assertNotIn('class="verdict violated"', page(f"return reportHtml({json.dumps(r)}, true);"))
        # drained missing, identity missing: each is a reason, not a pass
        nd = dict(rep, coverage={"complete": True})
        del nd["drained"]
        self.assertIn("whether the drain completed is not reported", page(f"return reportHtml({json.dumps(nd)}, true);"))
        # all three explicitly true: the loss and the violated verdict stand
        ok = dict(rep, coverage={"complete": True})
        h = page(f"return reportHtml({json.dumps(ok)}, true);")
        self.assertIn('class="verdict violated"', h)
        self.assertNotIn("not established", h)
        # another violating finding keeps the violated badge, qualified about the loss
        both = dict(rep, findings=rep["findings"] + [{"kind": "order", "text": "2 messages were first delivered after a later message"}])
        h = page(f"return reportHtml({json.dumps(both)}, true);")
        self.assertIn('class="verdict violated"', h)
        self.assertIn("its loss finding is not established: accounting coverage is not reported", h)
        # held without coverage: "every acked message was delivered" is not established either
        held = dict(rep, verdict="held", findings=[])
        h = page(f"return reportHtml({json.dumps(held)}, true);")
        self.assertNotIn("every acked message was delivered and processed", h)
        self.assertIn("? held not established", h)

    # --- finding 4: every legacy anomaly row gets its own coverage
    def test_legacy_order_rows_take_the_window_coverage(self):
        """The audit's reproduction: an old {name: "duplicate deliveries", value: 0} with incomplete coverage and
        measurements.during.unclassified 2 rendered "0"."""
        items = [{"name": "duplicate deliveries", "value": 0, "unit": ""},
                 {"name": "first deliveries after a later message of the same conversation", "value": 0, "unit": ""},
                 {"name": "repeat deliveries after a later message of the same conversation", "value": 0, "unit": ""},
                 {"name": "sends never answered", "value": 0, "unit": ""}]
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done", "verdict": {"outcome": "measured", "text": "x", "measurements": items},
               "measurements": {"during": {"dups": 0, "reordered": 0, "dup_reordered": 0, "unclassified": 2, "anomalies_lower_bound": True, **C56_FULL}},
               "reconcile": {"skipped": "no reconciliation in this experiment"}, "reassessed": {"loss": None, "processing": None, "why": [], "rules": "C37"}}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        def row(name):
            return h.split(f"<td>{name}</td><td>")[1].split("</td>")[0]
        for name in ("duplicate deliveries", "first deliveries after a later message of the same conversation",
                     "repeat deliveries after a later message of the same conversation"):
            self.assertIn("≥0 (2 deliveries not checked)", row(name))
        self.assertEqual(row("sends never answered"), "0")
        r = page(f"Run.sel = 0; return Run.resultHtml({json.dumps(rec)});")
        self.assertIn("≥0 (2 deliveries not checked)", r)
        # complete window coverage: a 0 is a 0 when the window says so under the current rule (C44's fields, no
        # holes); round 16 (finding 1): the same window without them is whole-window completeness not known
        full = dict(rec, measurements={"during": {"dups": 0, "unclassified": 0, "anomalies_lower_bound": False,
                                                  **C56_FULL}})
        h = page(f"return evidenceHtml({json.dumps(full)});")
        self.assertIn("<td>duplicate deliveries</td><td>0</td>", h)
        old = dict(rec, measurements={"during": {"dups": 0, "unclassified": 0, "anomalies_lower_bound": False}})
        h = page(f"return evidenceHtml({json.dumps(old)});")
        self.assertIn("≥0 (whole-window completeness is not known for this older record",
                      h.split("<td>duplicate deliveries</td><td>")[1].split("</td>")[0])
        # no window measurements, or no reconciliation, in the record: coverage not reported, never a bare 0
        nod = dict(rec, measurements={})
        h = page(f"return evidenceHtml({json.dumps(nod)});")
        self.assertIn("≥0 (coverage not reported)", h.split("<td>duplicate deliveries</td><td>")[1].split("</td>")[0])
        rc = dict(rec, verdict={"outcome": "held", "text": "x", "measurements": [{"name": "messages delivered more than once", "value": 0, "unit": ""},
                                                                                {"name": "out-of-order deliveries", "value": 0, "unit": ""},
                                                                                {"name": "duplicate deliveries", "value": 0, "unit": ""}]})
        h = page(f"return evidenceHtml({json.dumps(rc)});")
        for name in ("messages delivered more than once", "out-of-order deliveries", "duplicate deliveries"):
            self.assertIn("≥0 (coverage not reported)", h.split(f"<td>{name}</td><td>")[1].split("</td>")[0])
        # the older reconciliation judge's "duplicate deliveries" (beside its "out-of-order deliveries") takes the
        # reconciliation's coverage, not the window's
        rp = {"epoch": "e1", "verdict": "held", "drained": True, "t": 1, "workload": {}, "findings": [],
              "totals": {"attempted": 5, "unclassified": 0, "classification_complete": True}}
        h = page(f"return evidenceHtml({json.dumps(dict(rc, reconcile=dict(rp, window={'from': 'mark'})))});")
        self.assertIn("<td>duplicate deliveries</td><td>0</td>", h)
        self.assertIn("<td>out-of-order deliveries</td><td>0</td>", h)

    # --- finding 5: a chart click picks by delivery cursor, through the real pointer path
    def _click(self, plot_id, t, times=1):
        return ("renderCharts();"
                f" const g = CH.geo[{json.dumps(plot_id)}], plot = document.querySelector('#{plot_id} .plot');"
                f" const cx = g.L + (g.w - g.L - g.R) * (1 - (g.t1 - {t}) / g.span), seqs = [];"
                f" for (let i = 0; i < {times}; i++) {{ plot.dispatch('pointermove', {{clientX: cx, clientY: 20}}); renderCharts();"
                " plot.dispatch('click'); seqs.push(current().seq); }"
                " plot.dispatch('pointermove', {clientX: cx, clientY: 20}); renderCharts();"
                f" return {{seqs, tip: document.querySelector('#{plot_id} .tip').textContent}};")

    def test_chart_click_picks_by_cursor(self):
        """The audit's reproduction: points with seqs 1..4 at wall 1000, 1001, 1000, 1001: a click at 1000 always
        picked seq 1, never the later point at the same coordinate."""
        m = _series_msg([T0, T0 + 1, T0, T0 + 1])
        r = self.run_page(m, self._click("c-pub", T0, times=3))
        self.assertEqual(r["seqs"], [1, 3, 1])
        self.assertIn("2 points share this position on the time axis", r["tip"])
        self.assertIn("by delivery order", r["tip"])
        r = self.run_page(m, self._click("c-pub", T0 + 1, times=2))
        self.assertEqual(r["seqs"], [2, 4])
        # the anomaly lane's click goes the same way
        r = self.run_page(m, self._click("c-lane", T0, times=2))
        self.assertEqual(r["seqs"], [1, 3])
        # one point at the coordinate: no ambiguity said, the point itself picked
        one = _series_msg([T0, T0 + 1, T0 + 2])
        r = self.run_page(one, self._click("c-pub", T0 + 1))
        self.assertEqual(r["seqs"], [2])
        self.assertNotIn("share this position", r["tip"])

    # --- finding 6: no departure age from wall differences
    def test_gone_node_says_when_it_was_last_listed(self):
        """The audit's reproduction: a broker listed in seq 1 at wall 1001 and absent in seq 2 at wall 1000: "left
        brokers list -1s ago"."""
        m = _frames_msg([T0 + 1, T0])
        m["frames"][1]["cluster"] = dict(m["frames"][1]["cluster"], brokers=["broker-1"])
        r = self.run_page(m, "loop(__clock.ms); return nodes.get('b:broker-2').sub.textContent;")
        self.assertNotIn("ago", r)
        self.assertNotIn("-1", r)
        self.assertIn("last listed at", r)
        self.assertIn(page("return clock(1001);"), r)
        # bookies the same way
        m = _frames_msg([T0 + 1, T0])
        m["frames"][0]["cluster"] = dict(m["frames"][0]["cluster"], bookies=["bookie-1", "bookie-2"])
        r = self.run_page(m, "loop(__clock.ms); return nodes.get('k:bookie-2').sub.textContent;")
        self.assertNotIn("ago", r)
        self.assertIn("last listed at", r)
        # a chart point's age is not clamped to "now" when its wall time is after the present
        self.assertIn("time since not known", page("return ptAgo({t: now() + 5});"))

    # --- finding 8: fault strings
    def test_fault_strings_state_mechanisms_only(self):
        txt = page("return [FAULTS.map(f => f[2]).join(' '), DROP_NOTE, REJECT_NOTE,"
                   " partDesc({label: 'broker-1', kind: 'partition', partition: {action: 'DROP', cut: {brokers: ['192.0.2.2']}, skipped: {}}}),"
                   " partDesc({label: 'broker-1', kind: 'partition', partition: {action: 'REJECT', cut: {brokers: ['192.0.2.2']}, skipped: {}}})].join(' ');")
        for claim in ("Normal shutdown", "no clean close", "sockets stay open", "neither end is told", "finds out", "timeouts expire",
                      "both ends see", "instead of waiting", "silently dropped", "connections reset", "Two-way cut", "reach both ends",
                      "untouched"):
            self.assertNotIn(claim, txt)
        self.assertIn("SIGTERM, then SIGKILL", txt)
        self.assertIn("is not set by the rules", txt)
        # the rendered bench: tooltips and the partition controls' note
        b = self.run_page(message(T0), "renderPartOpts(); return document.body.innerHTML;")
        for claim in ("Normal shutdown", "no clean close", "neither end is told", "cuts the target off"):
            self.assertNotIn(claim, b)

    # --- C40: stall continuity across evidence gaps
    def test_stall_not_ended_across_a_gap(self):
        """The audit's reproduction (runs, finding 3): 100–102 no acks with work pending, 102–103 counter unknown,
        103–104 no acks: s=2, ongoing false, tail_s 1 (lower bound) was said as "that stall ended; another stall"."""
        m = {"publish_stall_s": 2, "publish_stall_lower_bound": True, "publish_stall_unknown_s": 0, "publish_stall_counter_unknown_s": 1,
             "publish_stall_from": 100, "publish_stall_to": 102, "publish_stall_ongoing": False, "publish_stall_tail_s": 1,
             "publish_stall_tail_lower_bound": True, "publish_stall_tail_separate": None, "publish_stall_ended": None,
             "counted_to": 104, "to": 104}
        t = page(f"return stallTxt({json.dumps(m)}, 'publish');")
        for claim in ("ended;", "another", "different", "separate stall"):
            self.assertNotIn(claim, t)
        self.assertIn("whether it ended or continued through the unknown interval is not known", t)
        self.assertIn("a stall of at least 1 s was ongoing at the end", t)
        # separated by a measurement: another stall may be said
        sep = dict(m, publish_stall_tail_separate=True, publish_stall_ended=True)
        self.assertIn("another, separate stall", page(f"return stallTxt({json.dumps(sep)}, 'publish');"))
        # no tail, only a gap after the longest
        g = dict(m, publish_stall_tail_s=0, publish_stall_tail_separate=False, publish_stall_ongoing=None)
        t = page(f"return stallTxt({json.dumps(g)}, 'publish');")
        self.assertIn("whether it ended or continued through the unknown interval is not known", t)
        # a record from before C40: separation is not said
        old = {k: v for k, v in m.items() if k not in ("publish_stall_tail_separate", "publish_stall_ended")}
        t = page(f"return stallTxt({json.dumps(old)}, 'publish');")
        self.assertNotIn("different", t)
        self.assertIn("does not say whether it is separate", t)


@unittest.skipUnless(shutil.which("node"), "node not installed")
class UnknownLengthStallTest(unittest.TestCase):
    """Round 12 seam: runs gives counter_unknown_s null and unknown_len_n when an interval has no measured length."""

    def test_unknown_length_is_a_lower_bound(self):
        t = page("""return stallTxt({publish_stall_s: 2, publish_stall_lower_bound: true, publish_stall_unknown_s: 0,
          publish_stall_counter_unknown_s: null, publish_stall_unknown_len_n: 1}, 'publish');""")
        self.assertIn("≥2", t)
        self.assertIn("1 interval of unmeasured length", t)

    def test_null_without_count_still_said(self):
        t = page("""return stallTxt({publish_stall_s: null, publish_stall_counter_unknown_s: null}, 'publish');""")
        self.assertIn("not known (intervals whose acknowledgement count is not known, of a total length not known)", t)


C41_CASES = Path(__file__).resolve().parent / "c41_cases.json"


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round13Test(unittest.TestCase):
    """Audit round 12, page side: one delivery-evidence rule (finding 1, C41), legacy duplicate-row provenance
    (finding 2), window holes in every anomaly total (finding 3, C42), the fault countdown from monotonic `left`
    (finding 5), no wall-clock zero clamps (finding 6), per-path counted cutoffs (finding 7, C43), no nominal
    one-second interval on charts (finding 8)."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 1, C41
    def test_c41_fixture_table(self):
        """The shared table (tests/c41_cases.json, also run against runs.delivery_evidence): the page's one
        function gives every case's identity and loss / held / processing establishment."""
        cases = json.loads(C41_CASES.read_text())
        got = js(f"return {json.dumps(cases)}.map(c => {{ const e = deliveryEvidence(c.report);"
                 " return {identity: e.identity, loss: e.loss.established, held: e.held.established, processing: e.processing.established}; });")
        for c, g in zip(cases, got):
            self.assertEqual({k: c["expect"][k] for k in ("identity", "loss", "held", "processing")}, g, c["name"])
        # every case that is not established carries a reason; contradictions are named
        why = js(f"return {json.dumps(cases)}.map(c => {{ const e = deliveryEvidence(c.report);"
                 " return [e.loss, e.held, e.processing].every(x => x.established === (x.why.length === 0)); });")
        self.assertTrue(all(why))
        con = js("return deliveryEvidence({identity_complete: true, totals: {unreadable: 1}}).contradictory;")
        self.assertEqual(len(con), 1)
        self.assertIn("yet counts 1 delivery with an unreadable payload", con[0])

    def test_contradictory_identity_is_not_loss_or_processing(self):
        """The audit's reproduction: identity_complete true, totals.unreadable 1, complete accounting,
        processing.complete true and a loss finding gave an unqualified "violated", the loss as established and
        "every received message was processed"."""
        rep = _rep(verdict="violated", why_not="", identity_complete=True, processing={"complete": True, "unprocessed": 0},
                   totals={"attempted": 1, "unclassified": 0, "classification_complete": True, "unreadable": 1})
        h = page(f"return reportHtml({json.dumps(rep)}, true);")
        self.assertNotIn('class="verdict violated"', h)
        self.assertIn("? loss not established", h)
        self.assertNotIn("Processing: every received message was processed", h)
        self.assertIn("whether every received message was processed is not established", h)
        self.assertIn("Contradictory evidence:", h)
        loss = h.split("<b>loss</b>")[1].split("</li>")[0]
        self.assertIn("not established as lost: the evidence is contradictory", loss)
        # the same report on a saved run and on the live delivery card
        rec = {"id": "r1", "title": "t", "started": 99.0, "state": "done", "reconcile": dict(rep, window={"from": "mark", "attempted": 1})}
        self.assertIn("? loss not established", page(f"return evidenceHtml({json.dumps(rec)});"))
        m = message(T0)
        m["recon"] = {"report": dict(rep, epoch=m["delivery"]["epoch"])}
        self.assertIn("? loss not established", self.run_page(m, "return $('#dc-report').innerHTML;"))
        # draining: the producers were asked to pause, not said to hold
        dm = copy.deepcopy(m)
        dm["delivery"]["draining"] = True
        st = self.run_page(dm, "return $('#dc-state').textContent;")
        self.assertIn("the producers were asked to pause their sends", st)
        self.assertNotIn("hold their sends", st)
        # the card's tile: an affirmative flag beside an unreadable count is not identity
        m["delivery"].update(identity_complete=True, unreadable=2)
        tiles = self.run_page(m, "return [...document.querySelectorAll('#dc-tiles .tile')].map(e => e.title).join(' | ');")
        self.assertIn("could not be identified (unreadable payload), so loss cannot be established for this epoch (2 so far)", tiles)
        self.assertIn("Contradictory", tiles)

    def test_held_needs_zero_missing(self):
        """The audit's reproduction: a saved held report with identity_complete false, unreadable 1 and
        window.acked_not_received 1 showed "✓ held" and "every acked message was delivered"."""
        rep = _rep(verdict="held", why_not="", identity_complete=False, findings=[],
                   totals={"attempted": 1, "unclassified": 0, "classification_complete": True, "unreadable": 1},
                   window={"acked_not_received": 1})
        h = page(f"return reportHtml({json.dumps(rep)}, true);")
        self.assertNotIn("✓ held", h)
        self.assertIn("? held not established", h)
        self.assertNotIn("No findings: every acked message was delivered", h)
        self.assertIn("1 acked message was not received in the report", h)
        # zero missing: held stands even though a delivery could not be identified (the only identity exemption)
        ok = dict(rep, window={"acked_not_received": 0})
        h = page(f"return reportHtml({json.dumps(ok)}, true);")
        self.assertIn("✓ held", h)
        self.assertIn("No findings: every acked message was delivered", h)
        self.assertNotIn("delivered and processed", h)
        # zero unreadable without a flag is not identity: processing is not established from it
        old = _rep(verdict="held", why_not="", findings=[], processing={"complete": True},
                   totals={"attempted": 1, "unclassified": 0, "classification_complete": True, "unreadable": 0}, window={"acked_not_received": 0})
        h = page(f"return reportHtml({json.dumps(old)}, true);")
        self.assertNotIn("Processing: every received message was processed", h)
        self.assertIn("whether every delivery was identified is not in this report", h)

    # --- finding 2: legacy duplicate-row provenance
    def _legacy(self, items, **kw):
        rec = {"id": "r1", "title": "t", "experiment": "order", "started": 99.0, "state": "done",
               "verdict": {"outcome": "measured", "text": "x", "measurements": [{"name": n, "value": 0, "unit": ""} for n in items]},
               "measurements": {"during": {"dups": 0, "reordered": 0, "dup_reordered": 0, "unclassified": 0, "unclassified_unknown_s": 1.0,
                                           "anomalies_lower_bound": True}},
               "reconcile": {"epoch": "e1", "verdict": "held", "drained": True, "t": 1, "workload": {}, "findings": [],
                             "totals": {"attempted": 5, "unclassified": 0, "classification_complete": True}, "window": {"from": "mark"}},
               "reassessed": {"loss": None, "processing": None, "why": [], "rules": "C37"}}
        rec.update(kw)
        return rec

    def test_order_duplicate_row_keeps_the_window_coverage(self):
        """The audit's reproduction: a legacy order run (judge_order's rows, then add_delivery's, which include
        "rejected sends delivered anyway" and "ambiguous sends ...") with one second of unknown classification
        coverage and a complete reconciliation rendered its "duplicate deliveries" as 0."""
        items = ["first deliveries after a later message of the same conversation", "repeat deliveries after a later message of the same conversation",
                 "duplicate deliveries", "reconciliation drain complete", "sends never answered",
                 "ambiguous sends delivered / not observed delivered", "rejected sends delivered anyway",
                 "out-of-order messages (first delivery)", "messages delivered more than once"]
        h = page(f"return evidenceHtml({json.dumps(self._legacy(items))});")
        dup = h.split("<td>duplicate deliveries</td><td>")[1].split("</td>")[0]
        self.assertIn("≥0", dup)
        self.assertIn("classification coverage is not known", dup)
        # the reconciliation's own rows keep its complete coverage
        self.assertIn("<td>messages delivered more than once</td><td>0</td>", h)
        # before 892ea35 an order run had both judges' "duplicate deliveries": each takes its own judge's coverage
        both = ["delivered after a later message of the same conversation", "duplicate deliveries", "reconciliation drain complete",
                "rejected sends delivered anyway", "out-of-order deliveries", "duplicate deliveries"]
        h = page(f"return evidenceHtml({json.dumps(self._legacy(both))});")
        cells = [c.split("</td>")[0] for c in h.split("<td>duplicate deliveries</td><td>")[1:]]
        self.assertEqual(len(cells), 2)
        self.assertIn("≥0", cells[0])
        self.assertEqual(cells[1], "0")
        # provenance not established (no adjacent judge row, experiment not recorded): the less complete coverage,
        # never the reconciliation's complete one
        amb = self._legacy(["sends never answered", "duplicate deliveries"])
        del amb["experiment"]
        dup = page(f"return evidenceHtml({json.dumps(amb)});").split("<td>duplicate deliveries</td><td>")[1].split("</td>")[0]
        self.assertIn("≥0", dup)
        self.assertIn("which judge wrote this row is not clear", dup)

    # --- finding 3, C42: holes in the window
    def test_window_holes_make_anomaly_totals_lower_bounds(self):
        """The audit's reproduction: two complete counter intervals separated by an uncounted second: counter_gap_s
        1, anomalies_lower_bound false, dups 0 shown as an exact 0."""
        w = {"from": 100, "to": 103, "seconds": 2, "dups": 0, "reordered": 0, "dup_reordered": 0, "ooo": 0, "acked": 10, "recv": 10,
             "unclassified": 0, "unclassified_unknown_s": 0, "anomalies_lower_bound": False, "counter_gap_s": 1.0,
             "unplaced": 0, "clock_step_unattributed_s": 0}
        r = page(f"const m = {json.dumps(w)}; return [anomTotalQ(m, 'dups'), anomTotalQ(m, 'reordered'), totalQ(m, 'acked'), uncheckedQ(m), winCover(m, 'dups').full];")
        self.assertTrue(r[0].startswith("≥0 ("))
        self.assertIn("between counter intervals that no interval counted", r[0])
        self.assertTrue(r[1].startswith("≥0 ("))
        self.assertIn("at least", r[2])
        self.assertIn("between counter intervals", r[3])
        self.assertFalse(r[4])
        for k, v, said in (("unplaced", 2, "2 measured intervals placed in no window"),
                           ("clock_step_unattributed_s", 1.5, "across clock steps attributed to no window"),
                           ("clock_step_unattributed_s", None, "of a total length not known"),
                           ("unclassified_unknown_s", None, "of a total length not known whose classification coverage is not known")):
            m = dict(w, counter_gap_s=0, **{k: v})
            self.assertIn(said, page(f"return anomTotalQ({json.dumps(m)}, 'dups');"))
        # no holes, and C44's fields establishing it (C56): a 0 is a 0
        clean = dict(w, **C56_FULL)
        self.assertEqual(page(f"return anomTotalQ({json.dumps(clean)}, 'dups');"), "0")
        # round 17: without them, whole-window completeness is not known (never an exact 0)
        self.assertIn("not known for this older record", page(f"return anomTotalQ({json.dumps(dict(w, counter_gap_s=0))}, 'dups');"))
        # through the saved run's measurement table and a legacy verdict row
        rec = {"id": "r1", "title": "t", "experiment": "order", "started": 99.0, "state": "done", "measurements": {"during": w},
               "verdict": {"outcome": "measured", "text": "x", "measurements": [{"name": "delivered after a later message of the same conversation", "value": 0, "unit": ""},
                                                                                {"name": "duplicate deliveries", "value": 0, "unit": ""}]},
               "reconcile": {"skipped": "no reconciliation"}, "reassessed": {"loss": None, "processing": None, "why": [], "rules": "C37"}}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("≥0", h.split("<td>duplicate deliveries</td><td>")[1].split("</td>")[0])
        self.assertIn("between counter intervals that no interval counted", h)

    # --- finding 5: the fault countdown
    def test_fault_countdown_from_monotonic_left(self):
        """The audit's reproduction: left 10, until 1100, the page's present 1000: "100 seconds left"."""
        def faulted(f, c):
            c["faults"] = [{"label": "broker-2", "kind": "stop", "phase": "active", "since": T0 - 5, "until": T0 + 100, "left": 10, "seconds": 60,
                            "verified_at": T0 - 4, "verified": "container exited", "errors": []}]
        r = self.run_page(with_frame(message(T0), faulted), "loop(__clock.ms); return {sub: nodes.get('b:broker-2').ft.textContent, bench: $('#bench').textContent};")
        self.assertIn("10s left", r["sub"])
        self.assertNotIn("100s", r["sub"])
        self.assertNotIn("100s", r["bench"])
        self.assertIn("until " + page(f"return clock({T0 + 100});"), r["bench"])
        # no `left`: time remaining unknown, never derived from the wall-clock `until`
        def no_left(f, c):
            faulted(f, c)
            del c["faults"][0]["left"]
        r = self.run_page(with_frame(message(T0), no_left), "loop(__clock.ms); return nodes.get('b:broker-2').ft.textContent;")
        self.assertIn("time left unknown", r)
        # no age for the list: unknown too
        self.assertIsNone(page("return faultLeft({left: 10, until: 1100}, true, {age: null});"))
        # the frame's faults_age_s (obs round 13) ages the list: 10 - (4 + the frame's present age)
        # round 15 (C50): deadline_in_s is what is aged, never the rounded `left`
        def aged(f, c):
            faulted(f, c)
            c["faults"][0]["deadline_in_s"] = 9.5
            c["faults_age_s"] = 4.0
        r = self.run_page(with_frame(message(T0), aged), "loop(__clock.ms); return nodes.get('b:broker-2').ft.textContent;")
        self.assertIn("5.5 s left", r)
        # round 15 (C50): `left` is rounded up by ops and never aged: a bound as listed; deadline_in_s is aged instead
        self.assertEqual(page("return faultLeftTxt(faultLeft({left: 10}, true, {age: 12}), true);"), "at most 10s left as listed")
        self.assertEqual(page("return faultLeftTxt(faultLeft({left: 10, deadline_in_s: 9.6}, true, {age: 12}), true);"), "timer due 2.4 s ago; removal not listed yet")

    # --- finding 6: no wall-clock zero clamps
    def test_ages_are_not_clamped_to_zero(self):
        """The audit's reproduction: readTxt({read_at: 1001, error: "read failed"}, 1000, 3) said "last good reading
        0.0s ago"."""
        t = page("return readTxt({read_at: 1001, error: 'read failed'}, 1000, 3);")
        self.assertNotIn("0.0s ago", t)
        self.assertIn("the clocks disagree", t)
        # the producer's monotonic age wins over the wall stamps
        self.assertIn("last good reading 2.5s ago", page("return readTxt({read_at: 1001, read_age_s: 2, error: 'read failed'}, 1000.5, 3, 1000);"))
        self.assertIn("read 0.5s ago", page("return readTxt({read_at: 1001, read_age_s: 0.5}, 1000, 3, 1000);"))
        for code in ("return sessionState(null, 1001, '', 1000).text;",
                     "return zkQuorumTxt({quorum: false, down_since: 1005}, 1000).txt;",
                     "return zkQuorumTxt({quorum: null, unknown_since: 1005}, 1000).txt;",
                     "return faultPhase({phase: 'active', check: {ok: true, at: 1001, detail: 'd'}}, 1000).check;"):
            r = page(code)
            self.assertNotIn(" 0s", r, code)
            self.assertNotIn("0.0s ago", r, code)
            self.assertIn("clocks disagree", r, code)
        # a fault's verified_at has no age: shown as the helper's timestamp; a read-back's age from its monotonic
        # check.age_s plus the list's lab-monotonic age
        self.assertIn("at " + page("return clock(1003);"), page("return faultPhase({phase: 'active', verified_at: 1003}, 1000).check;"))
        self.assertIn("read-back, 5.0s ago", page("return faultPhase({phase: 'active', check: {ok: true, at: 1001, age_s: 2, detail: 'd'}}, 1000, 3).check;"))
        # bookie node readings by their read_age_s (obs round 13)
        self.assertIn("read 1.0s ago", page("return bookieDetail({state: {mode: 'RW', read_at: 1005, read_age_s: 1}, adds: {}, disk: {}}, 1000, '/d', 15, 1000);"))
        self.assertIn("for 4.0s", page("return zkQuorumTxt({quorum: false, down_since: 1005, down_since_age_s: 3}, 1000, 999).txt;"))
        self.assertIn("1.5s ago", page("return sessionState(null, 1001, '', 1000, null, {age_s: 1.5, frameT: 1000}).text;"))
        # through the renderers: a registration dump, a quorum reading and a retained failed read dated after the frame
        def ahead(f, c):
            c["zk"].update(regs_at=T0 + 5)
            c["readings"]["bundle_ranges"] = {"read_at": T0 + 5, "error": "timeout"}
            f["quorum"] = {"ledger": 7, "E": 2, "Qw": 2, "Qa": 2, "read_at": T0 + 5}
            f["clients"][0]["conn_read_at"] = T0 + 5
        r = self.run_page(with_frame(message(T0), ahead), "return {zk: nodes.get('x:zk').tip.textContent, ring: $('#ring-n').textContent, lane: $('#lane-k').textContent};")
        for k, v in r.items():
            self.assertNotIn("0.0s ago", v, k)
            self.assertIn("clocks disagree", v, k)
        # the registry table's failed dump: its last good one aged by read_age_s, or the disagreement said
        def failed(f, c):
            c["internals"]["zk_registry"] = dict(c["internals"]["zk_registry"], error="timeout", read_at=T0 + 5)
        z = self.run_page(with_frame(message(T0), failed), "renderZkReg(current()); return $('#zreg').innerHTML;")
        self.assertIn("The last dump failed (timeout)", z)
        self.assertIn("clocks disagree", z)
        def failed_aged(f, c):
            failed(f, c)
            c["internals"]["zk_registry"]["read_age_s"] = 2.0
        z = self.run_page(with_frame(message(T0), failed_aged), "renderZkReg(current()); return $('#zreg').innerHTML;")
        self.assertIn("read 2.0s ago", z)
        st = page("return startedAgo(new Date((now() + 60) * 1000).toISOString());")
        self.assertIn("clocks disagree", st)

    # --- finding 7, C43
    def test_consume_stall_dated_by_the_receive_cutoff(self):
        """The audit's reproduction: receive counted through 104, acknowledgements only through 102; the consume
        stall 100–104 was said "ongoing at the last counted interval … 2.0 s before the window's end"."""
        m = {"from": 99, "to": 104, "counted_to": 102, "publish_counted_to": 102, "consume_counted_to": 104,
             "consume_stall_s": 4, "consume_stall_from": 100, "consume_stall_to": 104, "consume_stall_ongoing": True,
             "consume_stall_tail_s": 4, "consume_stall_tail_separate": False, "consume_stall_ended": False}
        t = page(f"return stallTxt({json.dumps(m)}, 'consume');")
        self.assertIn("(ongoing at the end)", t)
        self.assertNotIn("before the window", t)
        pub = dict(m, publish_stall_s=2, publish_stall_from=100, publish_stall_to=102, publish_stall_ongoing=True, publish_stall_tail_s=2,
                   publish_stall_tail_separate=False, publish_stall_ended=False)
        self.assertIn("2.0 s before the window's end", page(f"return stallTxt({json.dumps(pub)}, 'publish');"))
        # a record from before C43: its one cutoff is the acknowledgement counter's, never a consume stall's date
        old = {k: v for k, v in m.items() if k not in ("publish_counted_to", "consume_counted_to")}
        t = page(f"return stallTxt({json.dumps(old)}, 'consume');")
        self.assertNotIn("before the window", t)
        self.assertIn("this record does not say when that was", t)

    # --- finding 8: no nominal one-second interval
    def test_point_without_interval_is_unplaced(self):
        """The audit's reproduction: {t: 102, acked: 10, dt: null} was given start 101, drawn, and removed the unknown
        band over 101–102."""
        pts = [{"t": 101, "dt": 1, "acked": 5}, {"t": 102, "dt": None, "acked": 10}, {"t": 103, "dt": 1, "acked": 5}]
        r = js(f"const pts = {json.dumps(pts)}; return {{gaps: coverGaps(pts, 100, 103), runs: lineRuns(pts, 'acked').map(r => r.map(p => p.t)), start: ptStart(pts[1])}};")
        self.assertIn([101, 102], r["gaps"])
        self.assertEqual(r["runs"], [[101], [103]])
        self.assertIsNone(r["start"])
        # through the drawn chart: the band over 101–102 is uncovered
        m = _series_msg([T0 - 2, T0 - 1, T0])
        m["series"][1].update(dt=None)
        for k in ("t_from", "t_to", "clock_step_s"):
            del m["series"][1][k]
        h = self.run_page(m, "renderCharts(); return $('#c-pub').innerHTML;")
        self.assertIn(f"no series point {page(f'return clock({T0 - 2});')}–{page(f'return clock({T0 - 1});')}", h)

class HoleRuleTest(unittest.TestCase):
    """The page's window holes follow runs.window_holes (C42) exactly."""

    def test_winholes_matches_runs(self):
        from pulsarlab import runs
        cases = [{"counter_gap_s": None, "counter_gaps_n": 0}, {"counter_gap_s": None, "counter_gaps_n": 2},
                 {"counter_gap_s": 3.0}, {"clock_step_unattributed_s": 0, "clock_step_intervals": 3},
                 {"clock_step_unattributed_s": None, "clock_step_intervals": 0},
                 {"clock_step_unattributed_s": 0, "clock_step_intervals": 0}, {"unplaced": 2}, {"unplaced": 0}, {}]
        got = js(f"return {json.dumps(cases)}.map(m => winHoles(m).length > 0);")
        self.assertEqual(got, [bool(runs.window_holes(m)) for m in cases])


C42_CASES = Path(__file__).resolve().parent / "c42_cases.json"


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round14Test(unittest.TestCase):
    """Audit round 13, page side: one age and freshness rule (finding 2, C45), C41's processing reasons rendered and
    its contradictions equal to runs' (finding 3), hover and legend admission (finding 4), overdue wording from
    overdue_s (finding 6, C47), fault-history freshness on the page's monotonic clock (finding 9), the ZooKeeper box
    clear of the consumer column (finding 11), C42/C44 hole parity (tests/c42_cases.json) and the client-log health
    (C48)."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    # --- finding 2, C45: a supplied monotonic age wins for labels, colours and admission
    def test_connection_admitted_by_its_monotonic_age(self):
        """The audit's fixture: conn_read_at 999.9 at t 1000 with conn_read_age_s 100 said "connected · read 0.1s ago"."""
        v = js("return connView({connected: true, conn_read_at: 999.9, conn_read_age_s: 100}, 1000);")
        self.assertIsNone(v["state"])
        self.assertNotIn("0.1s", v["why"])
        self.assertIn("connected at the last read, which is not current (last read at least 100.0s ago, older than 3s)", v["why"])
        # with the frame it came in: the age is the producer's plus the frame's own age on the page
        v = js("return connView({connected: true, conn_read_at: 999.9, conn_read_age_s: 100}, 1002, CONN_MAX_AGE, 1000);")
        self.assertIsNone(v["state"])
        self.assertIn("older than 3s", v["why"])
        self.assertTrue(js("return connView({connected: true, conn_read_at: 1, conn_read_age_s: 1}, 1000.5, CONN_MAX_AGE, 1000).state;"))
        # through the stream: the map's client and its title
        def old(f, c):
            f["clients"][1].update(conn_read_at=T0 - 0.1, conn_read_age_s=100.0)
        r = self.run_page(with_frame(message(T0), old), "const o = nodes.get('c:consumer-1'); return {unk: o.g.classList.contains('cunk'), tip: o.tip.textContent};")
        self.assertTrue(r["unk"])
        self.assertIn("connected at the last read, which is not current", r["tip"])
        self.assertNotIn("read 0.1s ago", r["tip"])

    def test_one_rule_for_label_colour_and_admission(self):
        """The audit's fixture: readTxt said "last read 100s ago ... not current" while subCur said current."""
        x = "{read_at: 999.9, read_age_s: 100}"
        r = page(f"const x = {x}; return {{txt: readTxt(x, 1000, 15, 1000), cur: subCur(x, 1000, 15, 1000), html: readHtml(x, 1000, 15, 1000),"
               f" line: bookieLine({{state: {{...x, mode: 'RW'}}, adds: {{...x, total: 1}}, disk: {{...x}}}}, 1000, 15, 1000)}};")
        self.assertIn("not current", r["txt"])
        self.assertFalse(r["cur"])
        self.assertIn("warn-t", r["html"])
        self.assertIn("⚠", r["line"])
        # without the frame's time the producer's age is only a lower bound: never admitted
        self.assertFalse(page(f"return subCur({x}, 1000, 150);"))
        self.assertFalse(page("return subCur({read_at: 999.9, read_age_s: 1}, 1000, 15);"))
        # inventory and admin lists (cluster.inventory / readings read_age_s) by the same rule
        iv = js("return invState({partitions_known: true, count: 1, read_at: 999.9, read_age_s: 100}, 1000, 10, 1000);")
        self.assertFalse(iv["cur"])
        self.assertFalse(js("return listState({read_at: 999.9, read_age_s: 100}, 1000, 10, 1000).cur;"))
        # through the stream: a bookie node reading 100 s old by its producer age is greyed on the map
        def old(f, c):
            for k in ("state", "adds", "disk"):
                c["internals"]["bookies"][0][k].update(read_age_s=100.0)
        r = self.run_page(with_frame(message(T0), old), "return nodes.get('k:bookie-1').gl.textContent;")
        self.assertIn("⚠", r)

    def test_wall_age_never_clamped_and_a_negative_one_is_a_disagreement(self):
        fa = js("return fieldAge(1005, 1000, 10);")
        self.assertFalse(fa["fresh"])
        self.assertIn("the clocks disagree", fa["txt"])
        self.assertIn("not current", fa["txt"])
        # no producer age: the wall difference, as before
        self.assertTrue(js("return fieldAge(999, 1000, 10).fresh;"))
        # a producer age wins over a wall stamp that a backward step put in the future
        fo = js("return freshOf({read_at: 1005, read_age_s: 2}, 'read_at', 1001, 10, 1000);")
        self.assertTrue(fo["fresh"])
        self.assertEqual(fo["age"], 3)
        # bookie facts (rw_age_s, port_age_s)
        ev = js("return bookieFactsEv({registered: true, reachable: true, rw_read_at: 999.9, rw_age_s: 100, port_read_at: 999.9, port_age_s: 100},"
                " 1000, {rw: 6, port: 3}, 1000);")
        self.assertFalse(ev["reg"]["cur"])
        self.assertFalse(ev["port"]["cur"])

    # --- finding 3: processing renders C41's reasons; contradictions equal runs'
    def test_c41_contradictions_and_processing_statement_for_every_case(self):
        import html as htmllib

        from pulsarlab import runs
        cases = json.loads(C41_CASES.read_text())
        got = page(f"return {json.dumps(cases)}.map(c => {{ const e = deliveryEvidence(c.report); return {{n: e.contradictory.length,"
                 " est: e.processing.established, why: e.processing.why,"
                 " h: c.report && typeof c.report === 'object' && !Array.isArray(c.report) ? reportHtml({epoch: 'e1', verdict: 'held', t: 1, workload: {}, findings: [], ...c.report}, true) : null}; });")
        for c, g in zip(cases, got):
            py = runs.delivery_evidence(c["report"])
            self.assertEqual(g["n"], len(py["contradictions"]), (c["name"], py["contradictions"]))
            self.assertEqual(g["est"], py["processing"], c["name"])
            if g["h"] is None:
                continue
            text = htmllib.unescape(g["h"])
            self.assertNotIn("every identified delivery", text, c["name"])
            pc = c["report"].get("processing")
            if not pc:
                self.assertNotIn("Processing:", text, c["name"])
                continue
            stmt = text.split("Processing: ")[1].split(" Accounting:")[0]
            if g["est"]:
                self.assertIn("every received message was processed", stmt, c["name"])
            elif isinstance(pc, dict) and pc.get("complete") is False:
                self.assertIn("received messages were not processed", stmt, c["name"])
            else:
                self.assertIn("is not established", stmt, c["name"])
                self.assertNotIn("every received message was processed;", stmt, c["name"])
                for w in g["why"]:
                    self.assertIn(w, stmt, c["name"])

    def test_processing_with_incomplete_accounting(self):
        """The audit's fixture: identity_complete true, coverage.complete false, processing.complete true rendered
        "every identified delivery was processed ... every delivery was identified"."""
        rep = _rep(verdict="held", why_not="", findings=[], identity_complete=True, coverage={"complete": False},
                   processing={"complete": True, "unprocessed": 0},
                   totals={"attempted": 1, "unclassified": 0, "classification_complete": True, "unreadable": 0}, window={"acked_not_received": 0})
        h = page(f"return reportHtml({json.dumps(rep)}, true);")
        self.assertNotIn("every identified delivery was processed", h)
        self.assertIn("whether every received message was processed is not established: the accounting limit was reached", h)
        self.assertIn("Contradictory evidence:", h)
        self.assertEqual(len(js(f"return deliveryEvidence({json.dumps(rep)}).contradictory;")), 1)

    # --- finding 4: hover dots and legend values obey placement
    def test_hover_does_not_place_an_unplaced_point(self):
        """The audit's fixture: a point with no endpoints and dt null drew two hover dots and "acked/s 123/s"."""
        m = _series_msg([T0 - 2, T0 - 1, T0])
        m["series"][2].update(dt=None, acked=123.0, errors=0.0)
        for k in ("t_from", "t_to", "clock_step_s"):
            del m["series"][2][k]
        r = self.run_page(m, f"CH.hoverT = {T0}; CH.hoverIn = 'c-pub'; renderCharts(); return {{svg: $('#c-pub svg').innerHTML, tip: $('#c-pub .tip').textContent,"
                             " legend: $('#c-pub .legend').textContent};")
        self.assertNotIn('class="hdot"', r["svg"])
        self.assertIn("unplaced: interval not known: 123/s", r["tip"])
        self.assertIn("so it is not drawn", r["tip"])
        self.assertIn("unplaced: interval not known", r["legend"])
        # the legend without hover (the newest point is the unplaced one): labelled too
        leg = self.run_page(m, "renderCharts(); return $('#c-pub .legend').textContent;")
        self.assertIn("123 (unplaced: interval not known)", leg)
        # the lane's values the same
        tip = self.run_page(m, f"CH.hoverT = {T0}; CH.hoverIn = 'c-lane'; renderLane(); return $('#c-lane .tip').textContent;")
        self.assertIn("unplaced: interval not known", tip)
        # a placed point keeps its dots and bare values
        r = self.run_page(m, f"CH.hoverT = {T0 - 1}; CH.hoverIn = 'c-pub'; renderCharts(); return {{svg: $('#c-pub svg').innerHTML, tip: $('#c-pub .tip').textContent}};")
        self.assertIn('class="hdot"', r["svg"])
        self.assertNotIn("unplaced", r["tip"])
        # a stepped point: no dots, its values labelled
        s = _series_msg([T0 - 2, T0 - 1, T0])
        s["series"][1].update(clock_step_s=-5.0)
        r = self.run_page(s, f"CH.hoverT = {T0 - 1}; CH.hoverIn = 'c-pub'; renderCharts(); return {{svg: $('#c-pub svg').innerHTML, tip: $('#c-pub .tip').textContent}};")
        self.assertNotIn('class="hdot"', r["svg"])
        self.assertIn("not placed in time", r["tip"])

    # --- finding 6, C47: overdue from overdue_s
    def test_overdue_from_overdue_s(self):
        """The audit's fixture: left 0, overdue_s 120, list age 0 rendered "timer due 0s ago"."""
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 0, overdue_s: 120}, true, {age: 0}), true);"), "timer due 120.0 s ago; removal not listed yet")
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 0, overdue_s: 120}, true, {age: 5}), true);"), "timer due 125.0 s ago; removal not listed yet")
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 0, overdue_s: 120}, true, {age: 5, age_lb: true}), true);"),
                         "timer due at least 125.0 s ago; removal not listed yet")
        # without overdue_s (an older ops helper): due, how long ago not known
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 0}, true, {age: 3}), true);"), "timer due; how long ago is not known; removal not listed yet")
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 0, overdue_s: null}, true, {age: 3}), true);"), "timer due; how long ago is not known; removal not listed yet")
        # through the stream: the frame's faults_age_s ages the list
        def due(f, c):
            c["faults"] = [{"label": "broker-2", "kind": "stop", "phase": "reverting", "since": T0 - 200, "until": T0 - 120, "left": 0, "overdue_s": 120,
                            "seconds": 80, "verified_at": T0 - 199, "verified": "container exited", "errors": []}]
            c["faults_age_s"] = 3.0
        r = self.run_page(with_frame(message(T0), due), "loop(__clock.ms); return nodes.get('b:broker-2').ft.textContent;")
        self.assertIn("timer due 123.0 s ago", r)
        self.assertNotIn("due 0s", r)

    # --- finding 9: fault-history freshness on the page's own clock, a bounded request
    def test_history_ages_locally_and_requests_are_bounded(self):
        answer = ("fetch = () => Promise.resolve({ok: true, status: 200, json: async () => ({history: [], read_at: %s, age: 0.5, stale: false, error: null})});"
                  % (T0 - 0.5))
        code = (answer + "histReq = null; return (async () => { await pollHistory(); const a = {age: histAge(fHist), doubt: histDoubt(fHist)};"
                " __clock.ms += 100000; const b = {age: histAge(fHist), doubt: histDoubt(fHist)}; return {a, b}; })();")
        r = self.run_page(message(T0), code)
        self.assertEqual(r["a"]["doubt"], "")
        self.assertAlmostEqual(r["b"]["age"], 100.5)
        self.assertEqual(r["b"]["doubt"], "not current: last good read 101s ago, older than 13s")
        # a wall step never makes the age negative: no lab age and a read_at after the present is not known
        self.assertIsNone(self.run_page(message(T0), f"fHist = {{atMs: performance.now(), data: [], readAt: {T0 + 50}, age: null, stale: false, srvErr: null, err: null}}; return histAge(fHist);"))
        # a request that never answers: bounded; no second request while it waits
        code = ("let calls = 0; fetch = () => { calls++; return new Promise(() => {}); }; histReq = null; __held.timeouts.length = 0; pollHistory(); pollHistory();"
                " __clock.ms += 5000; const waiting = histDoubt(fHist); __held.timeouts.forEach(x => x.ms === 4000 && x.fn());"
                " return {calls, waiting, after: histDoubt(fHist), pending: histReq};")
        r = self.run_page(message(T0), code)
        self.assertEqual(r["calls"], 1)
        self.assertIn("with no answer", r["waiting"])
        self.assertIn("the lab did not answer the history request: no answer within 4s", r["after"])
        self.assertIsNone(r["pending"])

    # --- finding 11: the ZooKeeper box and the consumer column
    def test_zookeeper_box_clear_of_eight_consumers(self):
        def long_state(f, c):
            zk = c["zk"]
            zk.update(quorum=None, up=None, unknown_since=T0 + 50)
            for mbr in zk["members"]:
                mbr.update(serving=None, reachable=False, state="unreachable", error="connection refused")
            base = f["clients"][1]
            f["clients"] = [f["clients"][0]] + [dict(copy.deepcopy(base), name=f"consumer-{i}", conn_err="a long error " * 4)
                                                 for i in range(1, 9)]
        r = self.run_page(with_frame(message(T0), long_state),
                          "const z = nodes.get('x:zk'); return {z: {x: z.tx, y: z.ty, w: z.w, h: z.h, lines: z.sub.childElementCount},"
                          " c: [...Array(8).keys()].map(i => { const o = nodes.get('c:consumer-' + (i + 1)); return {x: o.tx, y: o.ty, w: o.w, h: o.h}; })};")
        z = r["z"]
        self.assertGreater(z["lines"], 3, "the fixture must wrap the box to several lines")
        zb = (z["x"] - z["w"] / 2, z["y"] - z["h"] / 2, z["x"] + z["w"] / 2, z["y"] + z["h"] / 2)
        for o in r["c"]:
            cb = (o["x"] - o["w"] / 2, o["y"] - o["h"] / 2, o["x"] + o["w"] / 2, o["y"] + o["h"] / 2)
            overlap = cb[0] < zb[2] and zb[0] < cb[2] and cb[1] < zb[3] and zb[1] < cb[3]
            self.assertFalse(overlap, (zb, cb))
        # the column stays in order and inside the map
        ys = [o["y"] for o in r["c"]]
        self.assertEqual(ys, sorted(ys))
        h = self.run_page(with_frame(message(T0), long_state), "return Number($('#map').getAttribute('viewBox').split(' ')[3]);")
        self.assertLessEqual(ys[-1] + 35, h - 78)

    # --- C42 / C44 parity: the shared hole table
    def test_winholes_shared_table(self):
        cases = json.loads(C42_CASES.read_text())
        got = js(f"return {json.dumps(cases)}.map(c => winHoles(c.window).length > 0);")
        for c, g in zip(cases, got):
            self.assertEqual(g, c["holes"], c["name"])
        from pulsarlab import runs
        if hasattr(runs, "gap_holes"):  # runs with C44 (round 14): the same answers from Python
            self.assertEqual(got, [bool(runs.window_holes(c["window"])) for c in cases])
        # the window ends are said as such (C44)
        new = js("return winHoles({counter_gap_s: 19, counter_gaps_n: 1, between_gap_s: 0, edge_gap_s: 19});")
        self.assertEqual(len(new), 1)
        self.assertIn("uncounted time in the window (between counter intervals and at its ends), 19 s in all", new[0])
        self.assertIn("none between counter intervals; 19 s at the window's ends", new[0])
        self.assertNotIn("19 s between counter intervals", new[0])
        # an older record (no edge_gap_s): the between-only wording
        self.assertEqual(js("return winHoles({counter_gap_s: 3, counter_gaps_n: 1});"), ["3 s between counter intervals that no interval counted"])
        # edge_gap_s > 0 beside counter_gap_s 0 (malformed): still a hole
        self.assertTrue(js("return winHoles({counter_gap_s: 0, edge_gap_s: 2}).length > 0;"))

    # --- C48: the client-library log reader's health
    def test_client_log_health(self):
        ok = js("return clientLogTxt({path: '/tmp/x', reader_alive: true, lines: 12, dropped: 0, handler_errors: 0, suppressed: 4, partial_lines: 0, error: null});")
        self.assertFalse(ok["warn"])
        self.assertIn("0 of 12 lines dropped", ok["txt"])
        lost = js("return clientLogTxt({reader_alive: true, lines: 12, dropped: 3, handler_errors: 1, suppressed: 0, partial_lines: 2, error: null});")
        self.assertTrue(lost["warn"])
        self.assertIn("3 of 12 lines dropped, 1 failed in handling, 2 over-long fragments", lost["txt"])
        self.assertIn("may be missing", lost["txt"])
        dead = js("return clientLogTxt({reader_alive: false, lines: 5, dropped: 0, handler_errors: 0, suppressed: 0, partial_lines: 0, error: 'OSError: EIO'});")
        self.assertIn("reader stopped: OSError: EIO; later library lines are lost and not counted", dead["txt"])
        self.assertTrue(dead["warn"])
        self.assertIn("not reported", js("return clientLogTxt(undefined).txt;"))
        self.assertIn("unknown of 1 lines dropped", js("return clientLogTxt({reader_alive: true, lines: 1}).txt;"))
        # obs' final shape: no reader (counts null), a stopped hand-on thread, the last handler error
        none = js("return clientLogTxt({path: null, reader_alive: false, hand_on_alive: false, lines: null, dropped: null, queued: null, handler_errors: null,"
                  " last_handler_error: null, partial_lines: null, error: 'not started', filtered: null, suppressed: null, shown: null});")
        self.assertIn("reader stopped: not started", none["txt"])
        self.assertIn("unknown of unknown lines dropped", none["txt"])
        self.assertNotIn("never wait", none["txt"])
        ho = js("return clientLogTxt({reader_alive: true, hand_on_alive: false, lines: 5, dropped: 0, queued: 5, handler_errors: 1,"
                " last_handler_error: 'KeyError: x', partial_lines: 0, error: null, filtered: 0, suppressed: 0, shown: 0});")
        self.assertIn("hand-on thread stopped", ho["txt"])
        self.assertIn("(last: KeyError: x)", ho["txt"])
        self.assertTrue(ho["warn"])
        # an action event refused or unanswered is never shown as done (C46)
        m = message(T0)
        m["events"] = [{"id": 1, "t": T0, "kind": "action", "msg": "unload of namespace x requested", "action": {"kind": "unload", "scope": "namespace", "target": "x", "accepted": None, "status": None}},
                       {"id": 2, "t": T0, "kind": "action", "msg": "unload of partition 0 requested", "action": {"kind": "unload", "scope": "partition", "target": "0", "accepted": False, "status": 409}},
                       {"id": 3, "t": T0, "kind": "action", "msg": "unload accepted", "action": {"kind": "unload", "scope": "namespace", "target": "x", "accepted": True, "status": 204}}]
        log = self.run_page(m, "return $('#log').textContent;")
        self.assertIn("outcome not known (no answer): unload of namespace x requested", log)
        self.assertIn("refused (HTTP 409): unload of partition 0 requested", log)
        self.assertIn("unload accepted", log)
        self.assertNotIn("refused (HTTP 204)", log)
        # a fault ending is an observation: its null accepted is not a missing answer
        m = message(T0)
        m["events"] = [{"id": 1, "t": T0, "kind": "cluster", "msg": "broker-1 kill ended (expired)",
                        "action": {"kind": "fault_ended", "scope": "fault", "target": "broker-1", "accepted": None, "status": None}}]
        log = self.run_page(m, "return $('#log').textContent;")
        self.assertIn("broker-1 kill ended (expired)", log)
        self.assertNotIn("outcome not known", log)
        # through the stream when the lab puts it there
        m = message(T0)
        m["client_log"] = {"path": "/run/clog", "reader_alive": True, "lines": 7, "dropped": 2, "handler_errors": 0, "suppressed": 1, "partial_lines": 0, "error": None}
        r = self.run_page(m, "return {t: $('#clog').textContent, c: $('#clog').className};")
        self.assertIn("2 of 7 lines dropped", r["t"])
        self.assertIn("warn-t", r["c"])
        # from /api/state's top level when the stream does not carry it; an older lab: not reported
        code = ("fetch = () => Promise.resolve({ok: true, status: 200, json: async () => ({client_log: {reader_alive: false, lines: 1, dropped: 0,"
                " handler_errors: 0, suppressed: 0, partial_lines: 0, error: 'read failed'}})});"
                "clogReq = null; return (async () => { await pollClientLog(); return $('#clog').textContent; })();")
        self.assertIn("reader stopped: read failed", self.run_page(message(T0), code))
        code = ("fetch = () => Promise.resolve({ok: true, status: 200, json: async () => ({})});"
                "clogReq = null; return (async () => { await pollClientLog(); return $('#clog').textContent; })();")
        self.assertIn("not reported by this lab", self.run_page(message(T0), code))


ORDER_ROW = "first deliveries after a later message of the same conversation"
ORDER_TEXT = ("Measured: 4050 messages with a Shared subscription, none first delivered after a later message of the "
              "same conversation.")


def _order_rec(during, **kw):
    """A saved order run as the round-13 runner wrote it (C38 rows saved exact)."""
    rec = {"id": "r1", "title": "Order", "experiment": "order", "started": 99.0, "state": "done",
           "verdict": {"outcome": "measured", "text": ORDER_TEXT,
                       "measurements": [{"name": ORDER_ROW, "value": 0, "unit": "", "lower_bound": False, "unchecked": 0},
                                        {"name": "messages delivered more than once", "value": 0, "unit": "", "lower_bound": False, "unchecked": 0}]},
           "measurements": {"during": during},
           "reconcile": {"skipped": "no reconciliation in this experiment"},
           "reassessed": {"loss": None, "processing": None, "why": [], "rules": "C37"}}
    rec.update(kw)
    return rec


AUDIT_WINDOW = {"covered_s": 81, "span_s": 100, "counter_gap_s": 0, "counter_gaps_n": 0, "anomalies_lower_bound": False,
                "unclassified": 0, "reordered": 0, "dups": 0, "dup_reordered": 0}


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round15Test(unittest.TestCase):
    """Audit round 14, page side: saved order claims and exact rows held to retained coverage (finding 1, C49),
    partition and other readings aged by the lab's monotonic ages (finding 2, C51), client-log health aged
    (finding 9, C48), fault countdowns from monotonic distances (finding 11, C50), docker pause is no signal
    (finding 12), saturated counts as lower bounds (finding 14), the CONSUMERS heading clear of the ZooKeeper box
    (finding 15)."""

    def run_page(self, msg, code, *later):
        return page(feed(msg) + "".join(feed(x) for x in later) + code)

    @staticmethod
    def _cell(h, name):
        return h.split(f"<td>{name}</td><td>")[1].split("</td>")[0]

    # --- finding 1, C49
    def test_old_exact_order_row_does_not_override_retained_holes(self):
        """The audit's fixture: covered_s 81 of span_s 100, counter_gap_s 0, lower_bound false rendered a bare 0."""
        rec = _order_rec(AUDIT_WINDOW)
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        cell = self._cell(h, ORDER_ROW)
        self.assertIn("≥0", cell)
        self.assertIn("cover 81.0 s of the window's 100.0 s", cell)
        # the reconciliation judge's row keeps its saved exact value (it counts no window)
        self.assertEqual(self._cell(h, "messages delivered more than once"), "0")
        r = page(f"Run.sel = 0; return Run.resultHtml({json.dumps(rec)});")
        self.assertIn("≥0", r)
        # a store that does not report reassessed.order: the order claim is said not reassessed beside the saved text
        v = page(f"return verdictHtml({json.dumps(rec)});")
        self.assertIn("order claim was not reassessed under the current coverage rules", v)
        self.assertIn("As saved:", v)
        # an older window with no edge_gap_s and no visible shortfall: whole-window completeness not known
        rec2 = _order_rec(dict(AUDIT_WINDOW, covered_s=100))
        cell = self._cell(page(f"return evidenceHtml({json.dumps(rec2)});"), ORDER_ROW)
        self.assertIn("≥0 (whole-window completeness is not known for this older record", cell)
        # a C44 window with no holes and no shortfall: the 0 stands
        rec3 = _order_rec(dict(AUDIT_WINDOW, covered_s=100, edge_gap_s=0, between_gap_s=0),
                          reassessed={"loss": None, "processing": None, "order": "supported", "why": [], "rules": "C49"})
        self.assertEqual(self._cell(page(f"return evidenceHtml({json.dumps(rec3)});"), ORDER_ROW), "0")
        self.assertNotIn("qualified", page(f"return verdictHtml({json.dumps(rec3)});"))
        # a C44 window whose edge holes are recorded: a lower bound by the window's own holes
        rec4 = _order_rec(dict(AUDIT_WINDOW, covered_s=100, counter_gap_s=19, edge_gap_s=19, between_gap_s=0))
        self.assertIn("19 s at the window's ends", self._cell(page(f"return evidenceHtml({json.dumps(rec4)});"), ORDER_ROW))
        # the run store's reassessment says not supported (e.g. a 0.2 s internal hole it reconstructed): the row and
        # the verdict say so
        why = ["0.2 s of the window between counted intervals was not counted"]
        rec5 = _order_rec(dict(AUDIT_WINDOW, covered_s=100, edge_gap_s=0, between_gap_s=0),
                          reassessed={"loss": None, "processing": None, "order": "not_supported", "why": why, "rules": "C49"})
        self.assertIn("not supported (0.2 s of the window", self._cell(page(f"return evidenceHtml({json.dumps(rec5)});"), ORDER_ROW))
        v = page(f"return verdictHtml({json.dumps(rec5)});")
        self.assertIn("order claim (about deliveries after a later message of the same conversation) is not supported under the current rules: 0.2 s", v)
        self.assertIn("qualified:", v)
        unk = _order_rec(AUDIT_WINDOW, reassessed={"loss": None, "processing": None, "order": "unknown", "why": ["no intervals retained"], "rules": "C49"})
        self.assertIn("cannot be checked under the current rules: no intervals retained", page(f"return verdictHtml({json.dumps(unk)});"))
        # the history row, through refreshRuns
        summ = {"id": "r1", "title": "Order", "experiment": "order", "started": 99.0, "state": "done", "outcome": "measured",
                "verdict": ORDER_TEXT, "reassessed": rec5["reassessed"]}
        row = page("globalThis.fetch = async () => ({ok: true, status: 200, json: async () => ("
                   + json.dumps({"runs": [summ], "store": {"dir": "/data"}}) + ")});\n"
                   "return refreshRuns().then(() => $('#runs').innerHTML);")
        self.assertIn("not supported under the current rules", row)
        old = dict(summ, reassessed={"loss": None, "processing": None, "why": [], "rules": "C37"})
        row = page("globalThis.fetch = async () => ({ok: true, status: 200, json: async () => ("
                   + json.dumps({"runs": [old], "store": {"dir": "/data"}}) + ")});\n"
                   "return refreshRuns().then(() => $('#runs').innerHTML);")
        self.assertIn("order claim not reassessed", row)
        # another experiment's record without the field is not flagged for an order claim it never made
        other = dict(summ, experiment="kill", reassessed={"loss": None, "processing": None, "why": [], "rules": "C37"})
        self.assertEqual(page(f"return reassessed({json.dumps(other)}).short;"), "")

    # --- finding 2, C51
    def test_partition_readings_aged_by_their_monotonic_ages(self):
        """A fresh frame carrying partition stats and a consumer snapshot whose wall stamps look 0.1 s old but whose
        monotonic ages are 100 s: neither is current anywhere (chip, backlog, permits, wheel)."""
        def old(f, c):
            c["partitions"][0].update(stats_read_at=T0 - 0.1, stats_read_age_s=100.0, subs_read_at=T0 - 0.1, subs_read_age_s=100.0, backlog=3)
        r = self.run_page(with_frame(message(T0), old),
                          "return {chip: chips.get(0).tip.textContent, bl: chips.get(0).bl.textContent, cons: nodes.get('c:consumer-1').gl.textContent,"
                          " wheel: $('#wheel-legend').innerHTML, total: backlogTotal(frames[0].cluster.partitions, frames[0].cluster.inventory, now(), 4, frames[0].t).value};")
        self.assertIn("NOT current", r["chip"])
        self.assertIn("100", r["chip"])
        self.assertNotIn("0.1s", r["chip"])
        self.assertIn("⚠", r["bl"])
        self.assertIn("permits unknown", r["cons"])
        self.assertIn("not current", r["wheel"])
        self.assertIsNone(r["total"])
        # the same readings with small monotonic ages are current
        def ok(f, c):
            c["partitions"][0].update(stats_read_age_s=0.4, subs_read_age_s=0.4)
        r = self.run_page(with_frame(message(T0), ok), "return {chip: chips.get(0).tip.textContent, cons: nodes.get('c:consumer-1').gl.textContent};")
        self.assertIn("from broker-1's /metrics", r["chip"])
        self.assertEqual(r["cons"], "permits 90/100")

    def test_other_readings_take_a_producer_age_when_given(self):
        """Sites the round-13 fixer left on wall stamps take the lab's <key>_age_s the moment it is sent."""
        # ZooKeeper members: their answer, srvr numbers and ephemerals
        m = "{serving: true, read_at: 999.9, read_age_s: 100, stats_read_at: 999.9, stats_read_age_s: 100, ephemerals_read_at: 999.9, ephemerals_read_age_s: 100}"
        r = js(f"const m = {m}, zr = {{maxAge: 3, frameT: 1000}}; return {{a: zkAnswer(m, 1000, zr), s: zkStatsEv(m, 1000, zr), e: zkEphEv(m, 1000, zr)}};")
        for k in ("a", "s", "e"):
            self.assertFalse(r[k]["cur"], k)
        self.assertIn("100s", r["a"]["txt"])
        self.assertTrue(js("return zkAnswer({serving: true, read_at: 900, read_age_s: 1}, 1000, {maxAge: 3, frameT: 1000}).cur;"))
        # the ownership evidence: the pass, the claim, the lock and the bundle mapping
        base = "{n: 0, state: 'owned', owner: 'broker-1', bundle: 'b', bundle_read_at: 999.9, ownership_read_at: 999.9, claim_read_at: 999.9, lock_known: true, lock_read_at: 999.9}"
        ctx = "{admin: {stale: false, age: 0.1}, adminMax: 4, frameT: 1000}"
        self.assertTrue(js(f"return ownEv({base}, 1000, {ctx}).cur;"))
        for k in ("ownership_read_age_s", "claim_read_age_s", "lock_read_age_s", "bundle_read_age_s"):
            ev = js(f"return ownEv({{...{base}, {k}: 100}}, 1000, {ctx});")
            self.assertFalse(ev["cur"], k)
            self.assertIn("100s", ev["why"], k)
        self.assertIn("read 100s ago", js(f"return lockText({{...{base}, lock_read_age_s: 100}}, 1000, 1000);"))
        # ledger metadata, ZooKeeper connection lists and a session's connection
        self.assertFalse(js("return ledgerEv({ledger: 7, ensemble: ['b'], ledger_read_at: 999.9, ledger_read_age_s: 100}, 1000, 10, 1000).cur;"))
        self.assertFalse(js("return zkConnEv({conns_read_at: 999.9, conns_read_age_s: 100}, null, 1000, 3, 1000).cur;"))
        self.assertFalse(js("return regConnEv({connected: true, connected_at: 999.9, connected_age_s: 100}, {}, 1000, 3, 1000).cur;"))
        # through the stream: a member answer 100 s old by its monotonic age is not "serving" now
        def zk_old(f, c):
            for mbr in c["zk"]["members"]:
                mbr["read_age_s"] = 100.0
        r = self.run_page(with_frame(message(T0), zk_old), "return nodes.get('x:zk').sub.textContent;")
        self.assertNotIn("3/3 serving", r)

    # --- finding 9, C48 freshness
    def test_client_log_health_aged_when_the_stream_stalls(self):
        m = message(T0)
        m["client_log"] = {"path": "/run/clog", "reader_alive": True, "lines": 7, "dropped": 0, "handler_errors": 0, "suppressed": 0,
                           "partial_lines": 0, "error": None}
        r = self.run_page(m, "const a = {t: $('#clog').textContent, c: $('#clog').className}; __clock.ms += 12000; loop(__clock.ms);"
                             " __held.intervals.forEach(x => x.ms === 1000 && x.fn()); return {a, b: {t: $('#clog').textContent, c: $('#clog').className}};")
        self.assertIn("reader running", r["a"]["t"])
        self.assertNotIn("not current", r["a"]["t"])
        self.assertNotIn("warn-t", r["a"]["c"])
        self.assertIn("at its last report", r["b"]["t"])
        self.assertIn("this is as of 12s ago, not current: the stream has had no newer message", r["b"]["t"])
        self.assertIn("warn-t", r["b"]["c"])
        # the polled copy past the poll interval and the request bound
        t = js("return clientLogTxt({reader_alive: true, lines: 1, dropped: 0, handler_errors: 0, partial_lines: 0}, {age: 30, stale: 'no newer answer for 30s, longer than 14s'});")
        self.assertTrue(t["warn"])
        self.assertIn("not current: no newer answer for 30s", t["txt"])

    # --- finding 11, C50
    def test_fault_countdowns_from_monotonic_distances(self):
        """The audit's fixtures: left rounded up to 1 with 0.1 s actually left and a list age of 0.5 said "1s left";
        a retry timed from the wall next_try."""
        # C50: deadline_in_s 0.1, list age 0.5: due 0.4 s ago, never "1s left"
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 1, deadline_in_s: 0.1}, true, {age: 0.5}), true);"), "timer due <1 s ago; removal not listed yet")
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 5, deadline_in_s: 4.2}, true, {age: 1}), true);"), "3.2 s left")
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 0, deadline_in_s: -20.5, overdue_s: 20.5}, true, {age: 3}), true);"), "timer due 23.5 s ago; removal not listed yet")
        # only the rounded-up left: a bound, and which side of the deadline is not asserted
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 1}, true, {age: 0.5}), true);"), "at most 1s left as listed")
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 10}, true, {age: 2}), true);"), "at most 10s left as listed")
        self.assertIn("how much is left now is not known", js("return faultLeftTxt(faultLeft({left: 10}, true, {age: 2}), false);"))
        # retry timing: from next_try_in_s less the list's age, never from the wall next_try
        self.assertEqual(js("return nextTryTxt({next_try: 5000, next_try_in_s: 7.5}, {age: 2});"), "next try in 5.5 s")
        self.assertEqual(js("return nextTryTxt({next_try: 5000, next_try_in_s: 1}, {age: 3});"), "next try due 2.0 s ago")
        # null: no retry scheduled by this ops process (a saved wall next_try after a restart is not a schedule)
        n = js("return nextTryTxt({next_try: 5000, next_try_in_s: null}, {age: 0});")
        self.assertIn("no retry scheduled by this ops helper process", n)
        self.assertNotIn("next try in", n)
        old = js("return nextTryTxt({next_try: 1}, {age: 0});")
        self.assertIn("how long from now is not known", old)
        self.assertNotIn("due now", old)
        # through the bench: a wall step that put next_try in the past says nothing about the monotonic backoff
        def failing(f, c):
            c["faults"] = [{"label": "broker-2", "kind": "stop", "phase": "failed", "since": T0 - 5, "until": T0 - 1, "seconds": 4, "left": 0,
                            "deadline_in_s": -1.0, "overdue_s": 1.0, "verified_at": T0 - 4, "verified": "exited", "errors": [],
                            "error": "docker timed out", "next_try": T0 - 100, "next_try_in_s": 20.0, "fails": 3}]
            c["faults_age_s"] = 2.0
        r = self.run_page(with_frame(message(T0), failing), "return $('#bench').textContent;")
        self.assertIn("next try in 18.0 s", r)
        self.assertNotIn("next try due now", r)

    # --- finding 12
    def test_pause_is_the_cgroup_freezer_not_a_signal(self):
        html = LAB_HTML.read_text()
        self.assertNotIn("SIGSTOP", html)
        self.assertIn("cgroup freezer", page("return FAULTS.find(f => f[0] === 'pause')[2];"))
        self.assertIn("no signal is sent", page("return document.body.innerHTML;"))

    # --- finding 14
    def test_saturated_counts_are_lower_bounds(self):
        x = {"label": "broker-2", "kind": "stop", "phase": "failed", "since": T0 - 5, "until": T0 - 1, "seconds": 4, "left": 0,
             "verified_at": T0 - 4, "verified": "exited", "errors": ["e"], "error": "docker timed out", "next_try_in_s": 1.0,
             "fails": 99, "fails_saturated": True, "errors_dropped": 50, "errors_dropped_saturated": True,
             "commands_dropped": 70, "commands_dropped_saturated": True, "checks": [], "checks_dropped": 30, "checks_dropped_saturated": True}
        h = page(f"return faultDet({json.dumps(x)}, {T0}, {{fresh: true, age: 0}});")
        for s in ("at least 99 failed rounds", "at least 50 older ones dropped", "at least 70 older ones dropped", "at least 30 older ones dropped"):
            self.assertIn(s, h)
        # unsaturated: exact
        plain = {k: v for k, v in x.items() if not k.endswith("_saturated")}
        self.assertNotIn("at least", page(f"return faultDet({json.dumps(plain)}, {T0}, {{fresh: true, age: 0}});"))
        # the ops helper's history, journal and resolved-obligation counts
        m = message(T0)
        m["fault_options"].update(history_dropped=1000, history_dropped_saturated=True, journal_dropped=500, journal_dropped_saturated=True, journal_seq=9,
                                  store={"unresolved": [], "unresolved_resolved": [{"label": "broker-1", "problem": "p", "resolved_at": T0, "resolved_how": "read back"}],
                                         "unresolved_resolved_dropped": 40, "unresolved_resolved_dropped_saturated": True})
        r = self.run_page(m, "renderFaultHist(); return $('#f-hist').textContent;")
        self.assertIn("at least 1000 older ended faults dropped", r)
        self.assertIn("at least 500 older journal entries", r)
        self.assertIn("+at least 40 older no longer kept", r)
        # an ended fault's commands in the history and in a run's evidence
        self.assertIn("+at least 70 dropped", page(f"fHist = {{atMs: performance.now(), data: [{json.dumps(dict(x, ended='expired', ended_at=T0))}], readAt: {T0}, age: 0}};"
                                                   " renderFaultHist(); return $('#f-hist').textContent;"))
        self.assertIn("+at least 70 dropped by the helper", page(f"return faultCommandsHtml({{labels: ['broker-2'], read_at: {T0}, active: [], ended: [{json.dumps(dict(x, ended='expired', ended_at=T0, commands=[]))}]}});"))

    # --- finding 15
    def test_consumers_heading_clear_of_the_zookeeper_box(self):
        def long_state(f, c):
            zk = c["zk"]
            zk.update(quorum=None, up=None, unknown_since=T0 + 50)
            for mbr in zk["members"]:
                mbr.update(serving=None, reachable=False, state="unreachable", error="connection refused")
            base = f["clients"][1]
            f["clients"] = [f["clients"][0]] + [dict(copy.deepcopy(base), name=f"consumer-{i}", conn_err="a long error " * 4) for i in range(1, 9)]
        code = ("const box = o => ({x0: o.tx - o.w / 2, x1: o.tx + o.w / 2, y0: o.ty - o.h / 2, y1: o.ty + o.h / 2}), z = nodes.get('x:zk');"
                " return {z: box(z), lines: z.sub.childElementCount, head: laneLabelBox($('#lane-c')), prod: laneLabelBox($('#lane-p')),"
                " c: [...nodes.values()].filter(o => o.kind === 'consumer').map(box), p: [box(nodes.get('p:producer-1'))]};")
        def overlap(a, b):
            return a["x0"] < b["x1"] and b["x0"] < a["x1"] and a["y0"] < b["y1"] and b["y0"] < a["y1"]
        for fix in (with_frame(message(T0), long_state), message(T0)):
            r = self.run_page(fix, code)
            self.assertFalse(overlap(r["head"], r["z"]), (r["head"], r["z"]))
            self.assertTrue(r["c"])
            for b in r["c"]:
                self.assertFalse(overlap(r["head"], b), (r["head"], b))
                self.assertFalse(overlap(r["z"], b), (r["z"], b))
            for b in r["p"]:
                self.assertFalse(overlap(r["prod"], b), (r["prod"], b))
        self.assertGreater(r["lines"], 0)
        # the default layout keeps its heading where it was
        self.assertEqual(self.run_page(message(T0), "return Number($('#lane-c').getAttribute('y'));"), 150)
        # many producers: their heading is not inside the first producer box either
        many = with_frame(message(T0), lambda f, c: f["clients"].extend(dict(copy.deepcopy(f["clients"][0]), name=f"producer-{i}") for i in range(2, 7)))
        r = self.run_page(many, "const o = nodes.get('p:producer-1'); return {h: laneLabelBox($('#lane-p')), b: {x0: o.tx - o.w / 2, x1: o.tx + o.w / 2, y0: o.ty - o.h / 2, y1: o.ty + o.h / 2}};")
        self.assertFalse(overlap(r["h"], r["b"]), r)

    def test_runs_rows_and_unknown_ages(self):
        """C49 reassessed.rows (fx15-runs) and C51's null/negative age rule."""
        ra = {"loss": None, "processing": None, "order": "not_supported", "why": ["0.2 s hole"], "rules": "C49",
              "rows": [{"name": ORDER_ROW, "value": 0, "lower_bound": True, "completeness": "holes", "note": "at least 0: 0.2 s of the window was not counted"}]}
        rec = _order_rec(dict(AUDIT_WINDOW, covered_s=100, edge_gap_s=0, between_gap_s=0), reassessed=ra)
        cell = self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), ORDER_ROW)
        self.assertIn("≥0", cell)
        self.assertIn("0.2 s of the window was not counted", cell)
        # a null producer age is unknown, never rebuilt from the wall stamp; a negative one is never fresh; absent: wall
        self.assertFalse(js("return freshOf({read_at: 999.9, read_age_s: null}, 'read_at', 1000, 10, 1000).fresh;"))
        self.assertIn("unknown", js("return freshOf({read_at: 999.9, read_age_s: null}, 'read_at', 1000, 10, 1000).txt;"))
        self.assertFalse(js("return freshOf({read_at: 999.9, read_age_s: -1}, 'read_at', 1000, 10, 1000).fresh;"))
        self.assertTrue(js("return freshOf({read_at: 999.9}, 'read_at', 1000, 10, 1000).fresh;"))
        self.assertFalse(js("return connView({connected: true, conn_read_at: 999.9, conn_read_age_s: null}, 1000, CONN_MAX_AGE, 1000).state;"))

    def test_client_log_says_where_new_clients_log(self):
        t = js("return clientLogTxt({reader_alive: false, error: 'EIO', lines: 1, dropped: 0, handler_errors: 0, partial_lines: 0, new_clients_log_to: 'container log'});")
        self.assertIn("new clients log to the lab container's own log", t["txt"])
        self.assertTrue(t["warn"])
        self.assertIn("new clients log to this reader", js("return clientLogTxt({reader_alive: true, lines: 1, dropped: 0, handler_errors: 0, partial_lines: 0, new_clients_log_to: 'fifo'}).txt;"))


C55_CASES = json.loads((Path(__file__).resolve().parent / "c55_cases.json").read_text())
RECON_DUP_ROWS = [{"name": "messages delivered more than once", "value": 0, "unit": ""},
                  {"name": "out-of-order deliveries", "value": 0, "unit": ""},
                  {"name": "duplicate deliveries", "value": 0, "unit": ""}]
RECON_REPORT = {"epoch": "e1", "verdict": "held", "drained": True, "t": 1, "workload": {}, "findings": [], "window": {"from": "mark"},
                "totals": {"attempted": 5, "unclassified": 0, "classification_complete": True}}


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round16Test(unittest.TestCase):
    """Audit round 15, page side: older rows without an exactness flag reassessed (finding 1), one coverage-shortfall
    rule and the window's own counters (finding 2, C55), registration and ledger-catalog ages (finding 3, C54), the
    map's znode count by its own age (finding 8), run phase distances from the runner's monotonic clock (finding 9,
    C53), reconciliation rows keep their exact value (finding 10), rounded distances as bounds (finding 12, C52),
    client_log.age_s (finding 13, C54)."""

    @staticmethod
    def _cell(h, name):
        return h.split(f"<td>{name}</td><td>")[1].split("</td>")[0]

    # --- finding 1
    def test_absent_flag_rows_take_the_reassessment(self):
        """The audit's fixture: the round-14 81-of-100 s record with the row's lower_bound absent rendered a bare 0,
        though runs returned a reassessed lower-bound row."""
        rec = _order_rec(AUDIT_WINDOW)
        for m in rec["verdict"]["measurements"]:
            del m["lower_bound"]
        rec["reassessed"] = {"loss": None, "processing": None, "order": "not_supported", "why": ["81 of 100 s counted"], "rules": "C49",
                             "rows": [{"name": ORDER_ROW, "value": 0, "lower_bound": True, "completeness": "holes",
                                       "note": "at least 0: the window has 18.9 s not counted"}]}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        cell = self._cell(h, ORDER_ROW)
        self.assertIn("≥0", cell)
        self.assertIn("the run store's reassessment: the window has 18.9 s not counted", cell)
        self.assertIn("≥0", page(f"Run.sel = 0; return Run.resultHtml({json.dumps(rec)});"))
        # without the store's rows, the current coverage rule still applies to the absent flag
        rec["reassessed"] = {"loss": None, "processing": None, "why": [], "rules": "C37"}
        self.assertIn("cover 81.0 s of the window's 100.0 s", self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), ORDER_ROW))
        # the reconciliation row of the same record keeps its value (its coverage is the reconciliation's: skipped)
        self.assertIn("coverage not reported", self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), "messages delivered more than once"))

    # --- finding 2, C55
    def test_c55_cases(self):
        """tests/c55_cases.json, the table runs tests too (runs.window_completeness): each window's tri-state, and
        whether a row saved exact (or saved before the flag existed) over it is only a lower bound."""
        if not any(isinstance(c.get("window"), dict) and "span_wall_s" in c["window"] for c in C55_CASES):
            self.skipTest("tests/c55_cases.json predates C56 (no span_wall_s case); runs' C56 table is taken at merge, and "
                          "Round17Test.test_c56_page_cases holds the page's own C56 cases until then")
        cls = {"reordered": 0, "unclassified": 0, "unclassified_unknown_s": 0, "anomalies_lower_bound": False}
        for case in C55_CASES:
            with self.subTest(case["name"]):
                case = dict(case, **C56B_SUPERSEDED.get(case["name"], {}))
                self.assertEqual(page(f"return c56Window({json.dumps(case['window'])}).state;"), case["state"])
                for flag in (False, None):
                    rec = _order_rec(dict(case["window"], **cls))
                    if flag is None:
                        del rec["verdict"]["measurements"][0]["lower_bound"]
                    cell = self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), ORDER_ROW)
                    if case["lower_bound"]:
                        self.assertTrue(cell.startswith('<span class="warn-t"') and "≥0" in cell, (flag, cell))
                    else:
                        self.assertEqual(cell, "0", flag)

    def test_c55_notes(self):
        """Page-only wording of the C55 reasons."""
        def n(w):
            return page(f"return c56Window({json.dumps(w)}).txt;")
        c44 = {"counter_gap_s": 0, "between_gap_s": 0, "edge_gap_s": 0}
        self.assertIn("cover 81.0 s of the window's 100.0 s, so 19.0 s of it was not counted although its hole fields do not show it",
                      n(dict(c44, span_s=100, covered_s=81)))
        self.assertIn("so 19.0 s of it was not counted", n({"counter_gap_s": 0, "span_s": 100, "covered_s": 81}))
        self.assertIn("not known for this older record", n({"counter_gap_s": 0, "span_s": 100, "covered_s": 100}))
        self.assertIn("at the window's ends", n(dict(c44, counter_gap_s=19, edge_gap_s=19, span_s=100, covered_s=81)))
        self.assertNotIn("not counted although", n(dict(c44, counter_gap_s=5, edge_gap_s=5, span_s=100, covered_s=95)))
        self.assertIn("ordering window is not in the record", n(None))
        # a record without a window: the row is no exact count
        rec = _order_rec(None)
        rec["measurements"] = {}
        self.assertIn("≥0", self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), ORDER_ROW))

    def test_window_counters_contradicting_an_exact_row(self):
        """Audit 2c: a "none" row beside a window that counts 12 first deliveries, or whose count was not read, or whose
        order counters were unread for 10 s, is no exact 0."""
        c44 = dict(AUDIT_WINDOW, covered_s=100, counter_gap_s=0, between_gap_s=0, edge_gap_s=0)
        for during, words in ((dict(c44, reordered=12), "its window counts 12, not 0"),
                              (dict(c44, reordered=None), "its window's own count of these was not read"),
                              (dict(c44, reordered=0, reordered_unread_s=10), "10 s whose order counters were not read")):
            with self.subTest(words):
                cell = self._cell(page(f"return evidenceHtml({json.dumps(_order_rec(during))});"), ORDER_ROW)
                # round 17: a contradiction is neither exact nor a lower bound ("0? (not established: ...)"); round 18
                # (C58): nor is a row whose window count was not read (runs.count_check: disputed)
                self.assertIn("≥0" if "10 s" in words else "0?", cell)
                if "10 s" not in words:
                    self.assertNotIn("≥", cell)
                self.assertIn(words, cell)
        # audit 2b: the window's own unclassified count leaves the row a lower bound, whatever the store's "supported"
        rec = _order_rec(dict(c44, unclassified=1), reassessed={"loss": None, "processing": None, "order": "supported", "why": [], "rules": "C49"})
        self.assertIn("≥0 (1 delivery not checked", self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), ORDER_ROW))

    # --- finding 10
    def test_reconciliation_duplicate_row_keeps_its_exact_value(self):
        """The audit's fixture: the historical adjacent rows "out-of-order deliveries" and "duplicate deliveries", the
        page's provenance "recon", yet the store's reassessed row made it "≥0 (... not known for this older record)"."""
        rows = [{"name": "duplicate deliveries", "value": 0, "lower_bound": True, "completeness": "unknown",
                 "note": "at least 0: whole-window completeness is not known for this older record"}]
        for flag in (False, None):
            vm = [dict(m) if flag is None else dict(m, lower_bound=flag, unchecked=0) for m in RECON_DUP_ROWS]
            rec = {"id": "r1", "title": "t", "experiment": "kill", "started": 99.0, "state": "done",
                   "verdict": {"outcome": "held", "text": "x", "measurements": vm}, "measurements": {"during": dict(AUDIT_WINDOW, covered_s=100)},
                   "reconcile": RECON_REPORT, "reassessed": {"loss": None, "processing": None, "why": [], "rules": "C49", "rows": rows}}
            with self.subTest(flag=flag):
                self.assertEqual(page(f"const r = {json.dumps(rec)}; return dupProvenance(r, r.verdict.measurements, r.verdict.measurements[2]);"), "recon")
                h = page(f"return evidenceHtml({json.dumps(rec)});")
                self.assertEqual(self._cell(h, "duplicate deliveries"), "0")
                self.assertEqual(self._cell(h, "out-of-order deliveries"), "0")
        # the order judge's own "duplicate deliveries" (after its order rows) does take the store's row
        vm = [{"name": ORDER_ROW, "value": 0, "unit": "", "lower_bound": False, "unchecked": 0},
              {"name": "duplicate deliveries", "value": 0, "unit": "", "lower_bound": False, "unchecked": 0}]
        rec = _order_rec(dict(AUDIT_WINDOW, covered_s=100, edge_gap_s=0, between_gap_s=0), verdict={"outcome": "measured", "text": ORDER_TEXT, "measurements": vm})
        rec["reassessed"] = {"loss": None, "processing": None, "order": "supported", "why": [], "rules": "C49",
                             "rows": [dict(rows[0], provenance="order")]}
        self.assertIn("the run store's reassessment", self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), "duplicate deliveries"))

    # --- finding 3, C54
    def test_registration_and_ledger_ages(self):
        """The audit's fixtures: a registration listed by zk1 1.0 s ago by its wall stamps, and ledger 7 OPEN read 1.0 s
        ago, both admitted on wall differences. With the lab's ages they are dated by them alone."""
        # connected, its connected_age_s 100: not current, never "read 1.0s ago"
        r = js("return regConnEv({connected: true, connected_by: 'zk1', connected_at: 999, connected_age_s: 100}, {}, 1000, 3, 1000);")
        self.assertFalse(r["cur"])
        self.assertNotIn("1.0s ago", r["txt"])
        # a lab that publishes these ages but has none for this observation: not known, no wall fallback
        r = js("return regConnEv({connected: true, connected_by: 'zk1', connected_at: 999, conns_from_age_s: 0.5}, {}, 1000, 3, 1000);")
        self.assertFalse(r["cur"])
        self.assertIn("unknown", r["txt"])
        # an older lab (no age at all): the wall fallback stands
        self.assertTrue(js("return regConnEv({connected: true, connected_by: 'zk1', connected_at: 999}, {}, 1000, 3, 1000).cur;"))
        # not listed: the span's start and end are aged by conns_from_age_s / conns_to_age_s
        r = js("return regConnEv({connected: false, conns_from: 999, conns_to: 999.5, conns_from_age_s: 100, conns_to_age_s: 90}, {}, 1000, 3, 1000);")
        self.assertFalse(r["cur"])
        self.assertIn("the last completing 90s ago", r["txt"])
        self.assertTrue(js("return regConnEv({connected: false, conns_from: 999, conns_to: 999.5, conns_from_age_s: 0.5, conns_to_age_s: 0.4}, {}, 1000, 3, 1000).cur;"))
        # the ledger chain: an entry aged 100 s by its read_age_s is not OPEN now; one without an age from a lab that
        # publishes them is not known; with a small age it is
        d = "{n: 0, current_ledger: 7, read_at: 999, read_age_s: 0.5, ledger_count: 1, unresolved: 0, ledgers: [{id: 7, state: 'OPEN', open: true, read_at: 999, %s}]}"
        self.assertIn("not established now", js(f"return openLedgerTxt({d % 'read_age_s: 100'}, 1000, 10, 1000).txt;"))
        self.assertIn("not established now", js(f"return openLedgerTxt({d % 'x: 1'}, 1000, 10, 1000).txt;"))
        self.assertEqual(js(f"return openLedgerTxt({d % 'read_age_s: 0.5'}, 1000, 10, 1000).txt;"), "7 (OPEN in its metadata, read 0.5s ago)")
        # the membership list by its own read_age_s
        self.assertFalse(js("return ledgerCover({read_at: 999.9, read_age_s: 100, ledger_count: 1, unresolved: 0, ledgers: []}, 1000, 10, 1000).cur;"))
        # the catalog listing by listed_age_s
        self.assertIn("100s ago", js("return ledgerCoverageTxt({listed: 3, unresolved: 0, listed_at: 999.9, listed_age_s: 100}, 1000, 10, 1000).txt;"))

    # --- finding 8
    def test_zookeeper_map_number_by_its_own_age(self):
        """A fresh quorum beside a leader mntr 100 s old: the znode number is shown with its age, not as current."""
        def old(f, c):
            c["zk"]["leader_stats_read_age_s"] = 100.0
        r = page(feed(with_frame(message(T0), old)) + "return nodes.get('x:zk').sub.textContent;")
        self.assertIn("3/3 serving", r)
        self.assertIn("100 znodes (last read 100s ago; not current)", r)
        r = page(feed(message(T0)) + "return nodes.get('x:zk').sub.textContent;")
        self.assertIn("100 znodes", r)
        self.assertNotIn("not current", r)
        self.assertIn("not current", js("return zkZnodesTxt({znodes: 5, leader_stats_read_at: 999, leader_stats_read_age_s: null}, 1000, {maxAge: 3, frameT: 1000});"))

    # --- finding 9, C53
    def test_run_phase_distances_are_monotonic(self):
        """A wall step on the lab: phase_started in the future and a deadline in the past by the wall stamps. The page
        shows the runner's monotonic distances aged by the snapshot's and the frame's age."""
        # C53b (round 17): a frame's snapshot is aged by the frame's age only; its snap_age_s is not added again
        r = js("return runPhaseDist({phase_started: 5000, deadline: 10, phase_elapsed_s: 5, deadline_in_s: 25, snap_age_s: 0.5}, 1000, 1001);")
        self.assertEqual(r, {"elapsed": "for 6.0 s", "deadline": "deadline in 24.0 s"})
        r = js("return runPhaseDist({phase_elapsed_s: 30, deadline_in_s: 0.2, snap_age_s: 0.5}, 1000, 1000.7);")
        self.assertEqual(r["deadline"], "past its deadline by <1 s")
        r = js("return runPhaseDist({phase_elapsed_s: 30, deadline_in_s: 5.2, snap_age_s: 0}, 1000, 1004.5);")
        self.assertEqual(r["deadline"], "deadline in <1 s")
        self.assertEqual(js("return runPhaseDist({phase_elapsed_s: 3, deadline_in_s: null, snap_age_s: 0}, 1000, 1000).deadline;"), "no deadline in this phase")
        self.assertEqual(js("return runPhaseDist({phase_elapsed_s: null, deadline_in_s: null, snap_age_s: 0}, 1000, 1000);"), {"elapsed": "", "deadline": "no deadline in this phase"})
        # no snap_age_s: a frame's snapshot needs none (C53b)
        self.assertEqual(js("return runPhaseDist({phase_elapsed_s: 3, deadline_in_s: 10}, 1000, 1001);"),
                         {"elapsed": "for 4.0 s", "deadline": "deadline in 9.0 s"})
        # invalid: not known
        self.assertIn("not known", js("return runPhaseDist({phase_elapsed_s: -1, deadline_in_s: 'x', snap_age_s: 0}, 1000, 1000).elapsed;"))
        self.assertIn("not known", js("return runPhaseDist({phase_elapsed_s: 1, deadline_in_s: 'x', snap_age_s: 0}, 1000, 1000).deadline;"))
        # an older runner: clock times only, never t - phase_started or deadline - t
        r = js("return runPhaseDist({phase_started: 990, deadline: 1030}, 1000, 1000);")
        self.assertNotIn("deadline in", r["deadline"])
        self.assertIn("wall clock", r["deadline"])
        self.assertNotIn("for 10", r["elapsed"])
        # through the stream: the frame's run snapshot
        def running(f, c):
            f["run"] = {"id": "r9", "experiment": "kill", "title": "Kill", "phase": "observe", "phase_started": T0 + 500,
                        "deadline": T0 - 300, "phase_elapsed_s": 12.0, "deadline_in_s": 48.0, "snap_age_s": 0.0, "started": T0 - 30,
                        "target": "broker-1", "stopping": False, "preconditions": []}
        h = page(feed(with_frame(message(T0), running)) + "return $('#exp').innerHTML;")
        self.assertIn("observe</b> for 12", h)
        self.assertIn("deadline in 4", h)
        self.assertNotIn("past its deadline", h)

    # --- finding 12, C52
    def test_rounded_distances_are_bounds(self):
        self.assertEqual(js("return faultLeftTxt(faultLeft({left: 1, deadline_in_s: 0.1}, true, {age: 0}), true);"), "<1 s left")
        self.assertEqual(js("return nextTryTxt({next_try_in_s: 0.1}, {age: 0});"), "next try in <1 s")
        # C52b (round 17): an upper bound is rounded up to a tenth, never "<1 s"
        self.assertEqual(js("return faultLeftTxt(faultLeft({deadline_in_s: 0.1}, true, {age: 0, age_lb: true}), true);"), "at most 0.1 s left")
        self.assertEqual(js("return faultLeftTxt(faultLeft({deadline_in_s: 4.26}, true, {age: 0}), true);"), "4.3 s left")
        self.assertIn("recorded expiry in <1 s", js("return sessionState({expire: 100.3, connected: null}, 99, '', 100).text;"))

    # --- finding 13, C54
    def test_client_log_age_from_the_lab(self):
        def clog(age):
            m = message(T0)
            m["client_log"] = {"path": "/run/clog", "reader_alive": True, "lines": 7, "dropped": 0, "handler_errors": 0, "suppressed": 0,
                               "partial_lines": 0, "error": None}
            if age != "absent":
                m["client_log"]["age_s"] = age
            return page(feed(m) + "return {t: $('#clog').textContent, c: $('#clog').className};")
        ok = clog(0.2)
        self.assertNotIn("not current", ok["t"])
        # captured 5 s before the response was written: old on arrival
        old = clog(5.0)
        self.assertIn("not current: its stream message is old", old["t"])
        self.assertIn("as of 5.0s ago", old["t"])
        for bad in (None, -1, "x"):
            r = clog(bad)
            self.assertIn("not current: the lab reports its age as", r["t"])
            self.assertIn("warn-t", r["c"])
        self.assertNotIn("not current", clog("absent")["t"])

    # --- finding 7 (obs: at_receipt)
    def test_recorded_route_by_ages_at_the_receipt(self):
        """A recorded owner whose wall stamps all sit 0.1 s before the receipt (a wall step can make them so) but whose
        ages at the receipt are 100 s: not current. With small ages it is, whatever the wall stamps say."""
        base = {"owner_state": "owned", "owner": "broker-1", "t_send": 1000, "t_ack": 1000.1, "owner_read_at": 1000,
                "lock_known": True, "lock_read_at": 1000, "bundle_read_at": 1000, "bundle": "b"}
        ok = {"basis": "receipt", "owner_age_s": 0.3, "claim_read_age_s": 0.3, "ownership_read_age_s": 0.3, "bundle_read_age_s": 0.3,
              "bundle_lookup_age_s": 0.3, "lock_read_age_s": 0.5}
        self.assertTrue(page(f"return recordedOwner({json.dumps(base)}, 4).known;"))  # older record: wall comparison
        self.assertTrue(page(f"return recordedOwner({json.dumps(dict(base, at_receipt=ok))}, 4).known;"))
        # the bundle lookup is repeated only every BUNDLE_REFRESH ticks; the mapping is dated by bundle_read_age_s
        # (the later of the lookup and the pass's bundle-ranges read), so an old lookup alone is no doubt
        self.assertTrue(page(f"return recordedOwner({json.dumps(dict(base, at_receipt=dict(ok, bundle_lookup_age_s=9)))}, 4).known;"))
        for k in ok:
            if k in ("basis", "bundle_lookup_age_s"):
                continue
            with self.subTest(k):
                for v in (100, None):
                    r = page(f"return recordedOwner({json.dumps(dict(base, at_receipt=dict(ok, **{k: v})))}, 4);")
                    self.assertFalse(r["known"], (k, v))
                    self.assertIn("not current at the receipt", r["why"])
        # wall stamps far off (a wall step) do not matter once the ages are there
        far = dict(base, owner_read_at=1, lock_read_at=1, bundle_read_at=1)
        self.assertFalse(page(f"return recordedOwner({json.dumps(far)}, 4).known;"))
        self.assertTrue(page(f"return recordedOwner({json.dumps(dict(far, at_receipt=ok))}, 4).known;"))

    def test_floating_notes_do_not_cover_each_other(self):
        """Two notes at one anchor (route unknown for two partitions on one broker) stack a line apart; a note
        elsewhere keeps its place."""
        ys = page('floatText(100, 50, "p1 route unknown: a long reason"); floatText(110, 50, "p3 route unknown: '
                  'another long reason"); floatText(900, 50, "far away"); return floats.map(f => f.y);')
        self.assertEqual(ys, [50, 64, 50])

    def test_conns_started_age_on_the_aggregate(self):
        """C54: the zk view's conns_started_age_s dates a not-listed session's span when it has no conns_from."""
        self.assertFalse(js("return regConnEv({connected: false}, {conns_started_at: 999.9, conns_started_age_s: 100}, 1000, 3, 1000).cur;"))
        self.assertTrue(js("return regConnEv({connected: false}, {conns_started_at: 999.9, conns_started_age_s: 0.5}, 1000, 3, 1000).cur;"))
        # a lab publishing the aggregate's ages but not this one: not known, no wall fallback
        self.assertFalse(js("return regConnEv({connected: false}, {conns_started_at: 999.9, conns_to_age_s: 0.4}, 1000, 3, 1000).cur;"))


# C56b (round 18): rows of tests/c55_cases.json (owned by runs) whose expectation C56b changes. runs' extended table is
# taken at merge; until then these override it here, each to the C56b answer (and stay harmless once it agrees):
# unusable coverage is "unknown", never "complete"; an interval count must be a whole number
C56B_SUPERSEDED = {
    "C44, covered_s not kept: its holes decide": {"state": "unknown", "lower_bound": True},
    "C56: a fractional unplaced is a number >= 0, so valid and above 0: a hole (the page's c56Valid)": {"state": "unknown", "lower_bound": True},
    "C56: span_wall_s present and null (bounds out of order): its holes decide": {"state": "unknown", "lower_bound": True},
}


# C56 (round 17): the page's own cases, until runs' updated tests/c55_cases.json is taken at merge. Each: a window
# summary, its expected tri-state, and a phrase the reasons contain (None: not checked)
C56_PAGE_CASES = [
    ("C44 fields all 0, covered_s equal to span_wall_s", dict(C44_ZERO, unplaced=0, clock_step_unattributed_s=0, span_s=100, span_wall_s=100, covered_s=100), "complete", None),
    # audit r16 10: 100 wall seconds, each 1.005 monotonic: span_s 100.5, covered_s 100 on the wall clock
    ("clock rate: wall union against the wall extent", dict(C44_ZERO, unplaced=0, clock_step_unattributed_s=0, span_s=100.5, span_wall_s=100, covered_s=100), "complete", None),
    ("the same without span_wall_s: 0.5 s above max(0.1, 0.1% of span_s)", dict(C44_ZERO, span_s=100.5, covered_s=100), "holes", "so 0.5 s of it was not counted"),
    ("span_wall_s: a 0.2 s shortfall is a hole", dict(C44_ZERO, span_s=100, span_wall_s=100, covered_s=99.8), "holes", "by the wall clock"),
    ("span_wall_s: 0.1 s is within rounding", dict(C44_ZERO, span_s=100, span_wall_s=100, covered_s=99.9), "complete", None),
    ("span_wall_s: 10.3 vs 10.2 in tenths", dict(C44_ZERO, span_wall_s=10.3, covered_s=10.2), "complete", None),
    ("span_wall_s: a shortfall the stated counter_gap_s explains", dict(C44_ZERO, counter_gap_s=5, edge_gap_s=5, span_wall_s=100, covered_s=95), "holes", "at the window's ends"),
    ("no span_wall_s: 0.1 s of 100 is not a hole, nor complete", dict(C44_ZERO, span_s=100, covered_s=99.9), "unknown", "wall and monotonic clocks"),
    ("no span_wall_s: 1 s of 1000 is within 0.1%", dict(C44_ZERO, span_s=1000, covered_s=999), "unknown", "span_wall_s"),
    ("no span_wall_s: 1.1 s of 1000 is a hole", dict(C44_ZERO, span_s=1000, covered_s=998.9), "holes", "1.1 s of it was not counted"),
    ("audit r15 2a / r16 1: C44 zeros, 81 of 100 s", dict(C44_ZERO, span_s=100, covered_s=81), "holes", "although its hole fields do not show it"),
    # audit r16 7: partial and contradictory C44 shapes
    ("only edge_gap_s", {"edge_gap_s": 0}, "unknown", "does not record between_gap_s, counter_gap_s"),
    ("between_gap_s null beside zeros", dict(C44_ZERO, between_gap_s=None), "holes", "between counter intervals"),
    ("counter_gap_s null beside counter_gaps_n 0", dict(C44_ZERO, counter_gap_s=None, counter_gaps_n=0), "holes", "counter_gap_s is null"),
    ("counter_gap_s 5 beside zero parts", dict(C44_ZERO, counter_gap_s=5), "holes", "counter_gap_s is 5"),
    ("edge_gap_s a string", dict(C44_ZERO, edge_gap_s="x"), "unknown", 'edge_gap_s is invalid ("x")'),
    ("edge_gap_s negative", dict(C44_ZERO, edge_gap_s=-1), "unknown", "edge_gap_s is invalid (-1)"),
    ("unplaced invalid", dict(C44_ZERO, unplaced="two"), "unknown", "unplaced is invalid"),
    ("clock_step_unattributed_s null", dict(C44_ZERO, clock_step_unattributed_s=None), "holes", None),
    ("an invalid field beside a hole: holes", dict(C44_ZERO, edge_gap_s=3, counter_gap_s=3, between_gap_s=False), "holes", "between_gap_s is invalid"),
    ("span_wall_s invalid", dict(C44_ZERO, span_wall_s=-5, covered_s=100), "unknown", "span_wall_s is invalid"),
    ("span_wall_s null: C56b, coverage not checkable", dict(C44_ZERO, span_wall_s=None, covered_s=81), "unknown", "its span_wall_s is null"),
    ("pre-C44, nothing short", {"counter_gap_s": 0, "span_s": 100, "covered_s": 100}, "unknown", "not known for this older record"),
    ("no window", None, "unknown", "not in the record"),
]
# audit r16 1: the complete-looking C44 summary (no span_wall_s) with 81 of 100 s counted
R16_WINDOW = dict(AUDIT_WINDOW, **C44_ZERO, unplaced=0, clock_step_unattributed_s=0, unclassified_unknown_s=0, reordered_unread_s=0,
                  ooo=0, acked=4050, recv=4050, errors=0, recv_errors=0, redelivered=0, approx=False, seconds=81,
                  **{"from": 100.0, "to": 200.0})


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round17Test(unittest.TestCase):
    """Audit round 16, page side: C56 on every window display and present-null unread durations (finding 1, 7), catalog
    validity behind ledger claims (finding 5), C53b one reference time (finding 9), C52b directed bounds (finding 12),
    C57 monotonic silence and drain durations (finding 13)."""

    @staticmethod
    def _wcell(h, label, col=1):
        # the first measured window's cell (only "during" is measured in these records)
        row = h.split(f"<tr><td>{label}</td>")[1].split("</tr>")[0]
        return row.split('<td class="num">')[col].split("</td>")[0]

    # --- finding 1 / 7, C56
    def test_c56_page_cases(self):
        cls = {"reordered": 0, "unclassified": 0, "unclassified_unknown_s": 0, "anomalies_lower_bound": False}
        for name, w, state, words in C56_PAGE_CASES:
            with self.subTest(name):
                r = page(f"return c56Window({json.dumps(w)});")
                self.assertEqual(r["state"], state, r["txt"])
                if words:
                    self.assertIn(words, r["txt"])
                self.assertEqual(r["txt"] == "", state == "complete")
                # an exact row over it, and the window table's own total
                rec = _order_rec(None if w is None else dict(w, **cls))
                if w is None:
                    rec["measurements"] = {}
                cell = Round16Test._cell(page(f"return evidenceHtml({json.dumps(rec)});"), ORDER_ROW)
                self.assertEqual(cell == "0", state == "complete", cell)
                if w is not None:
                    t = page(f"return anomTotalQ({json.dumps(dict(w, **cls))}, 'reordered');")
                    self.assertEqual(t == "0", state == "complete", t)

    def test_window_table_applies_c56(self):
        """The audit's fixture: the verdict cell said ≥0 while the window table said "0" and "4050"."""
        rec = _order_rec(R16_WINDOW)
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("≥0", Round16Test._cell(h, ORDER_ROW))
        for label in ("out of order: first deliveries", "out of order (first + repeated deliveries)", "duplicates"):
            with self.subTest(label):
                c = self._wcell(h, label)
                self.assertNotEqual(c, "0")
                self.assertIn("≥0", c)
                self.assertIn("19.0 s of it was not counted", c)
        self.assertIn("4050 (at least: the counted intervals cover 81.0 s", self._wcell(h, "received"))
        self.assertIn("plus the counted intervals cover 81.0 s", self._wcell(h, "deliveries not checked for duplicates or order"))
        # the same window with span_wall_s and full coverage: exact
        ok = dict(R16_WINDOW, covered_s=100, span_wall_s=100)
        h = page(f"return evidenceHtml({json.dumps(_order_rec(ok))});")
        self.assertEqual(self._wcell(h, "out of order: first deliveries"), "0")
        self.assertEqual(self._wcell(h, "received"), "4050")
        self.assertEqual(Round16Test._cell(h, ORDER_ROW), "0")

    def test_present_null_unread_is_not_zero(self):
        """The audit's second bypass: reordered_unread_s null gave winCover(...).full true."""
        w = dict(R16_WINDOW, covered_s=100, span_wall_s=100)
        for v, said in ((None, "of a total length not known whose order counters were not read"), ("x", 'reported as invalid ("x")'),
                        (-1, "reported as invalid (-1)")):
            with self.subTest(v):
                m = dict(w, reordered_unread_s=v)
                cv = page(f"return winCover({json.dumps(m)}, 'reordered');")
                self.assertFalse(cv["full"])
                self.assertIn(said, cv["txt"])
                h = page(f"return evidenceHtml({json.dumps(_order_rec(m))});")
                self.assertIn("≥0", self._wcell(h, "out of order: first deliveries"))
                self.assertIn("≥0", Round16Test._cell(h, ORDER_ROW))
                self.assertNotEqual(self._wcell(h, "seconds whose order counters were not read"), "0")
        m = dict(w, unclassified_unknown_s=None)
        self.assertFalse(page(f"return winCover({json.dumps(m)}, 'dups');")["full"])
        # the edge attribution is no window: its totals as recorded
        e = dict(w, edge={"seconds": 2, "inside_s": 1, "acked": 5, "errors": 0, "recv": 5})
        self.assertIn("5 acks, 0 errors, 5 received", page(f"return evidenceHtml({json.dumps(_order_rec(e))});"))

    # --- finding 5
    def test_old_or_failed_listing_never_names_the_open_ledger(self):
        """The audit's fixtures: a listing 50 s old beside metadata 1 s old (limit 10 s) said "7 (OPEN in its
        metadata, read 1.0s ago)"; a failed listing still said "open ledger 7", "ledgers in BookKeeper 1" and "No
        cursor ledger found in the metadata"."""
        d = ("{n: 0, current_ledger: 7, read_at: 950, read_age_s: 50, ledger_count: 1, ledgers_seen: 1, unresolved: 0, error: null, "
             "ledgers: [{id: 7, state: 'OPEN', open: true, read_at: 999, read_age_s: 1}], cursors: []}")
        r = js(f"return openLedgerTxt({d}, 1000, 10, 1000);")
        self.assertEqual(r["cls"], "warn")
        self.assertTrue(r["txt"].startswith("not established now: ledger 7 is OPEN in its metadata (read 1.0s ago)"), r["txt"])
        self.assertIn("whether a newer ledger exists is not known", r["txt"])
        fresh = d.replace("read_at: 950, read_age_s: 50", "read_at: 999, read_age_s: 1")
        self.assertEqual(js(f"return openLedgerTxt({fresh}, 1000, 10, 1000).txt;"), "7 (OPEN in its metadata, read 1.0s ago)")
        # the latest listing failed: the earlier listing is not current, whatever its age
        r = js(f"return [openLedgerTxt({fresh}, 1000, 10, 1000, 'timeout'), ledgerCountTxt({fresh}, 1000, 10, 1000, 'timeout'), ledgerCover({fresh}, 1000, 10, 1000, 'timeout')];")
        self.assertTrue(r[0]["txt"].startswith("not established now"))
        self.assertIn("latest ledger listing failed (timeout)", r[0]["txt"])
        self.assertEqual(r[1]["txt"], "1 at the last listing; current count unknown")
        self.assertFalse(r[2]["complete"])
        self.assertIn("timeout", js("return ledgerCoverageTxt({listed: 3, unresolved: 0, listed_at: 999.9, listed_age_s: 0.1}, 1000, 10, 1000, 'timeout').txt;"))
        # through the stream: the frame's ledger metadata source reports the listing generation's failure
        def failed(f, c):
            c["sources"]["ledger metadata"]["err"] = "timeout"
        h = page(feed(with_frame(message(T0), failed)) + "return {l: $('#ledgers').textContent, tip: chips.get(0).tip.textContent};")
        self.assertNotIn("open ledger 7 (OPEN", h["l"])
        self.assertIn("not established now", h["l"])
        self.assertIn("1 at the last listing; current count unknown", h["l"])
        self.assertNotIn("No cursor ledger found in the metadata.", h["l"])
        self.assertIn("No cursor ledger found among the ledgers placed", h["l"])
        self.assertIn("Open ledger not established now", h["tip"])
        # the lab's own listing_error / source_error (obs, round 17) do the same; a sound listing names the ledger
        for k, where in (("listing_error", "detail"), ("source_error", "detail"), ("listing_error", "coverage")):
            def own(f, c):
                c["internals"]["ledger_coverage"] = {"listed": 1, "unresolved": 0, "listed_at": T0 - 1, "listed_age_s": 1}
                (c["internals"]["ledgers"][0] if where == "detail" else c["internals"]["ledger_coverage"])[k] = "listing refused"
            with self.subTest(k=k, where=where):
                lt = page(feed(with_frame(message(T0), own)) + "return $('#ledgers').textContent;")
                self.assertIn("listing refused", lt)
                self.assertNotIn("open ledger 7 (OPEN", lt)
        h = page(feed(message(T0)) + "return {l: $('#ledgers').textContent, tip: chips.get(0).tip.textContent};")
        self.assertIn("open ledger 7 (OPEN in its metadata", h["l"])
        self.assertIn("Open ledger 7 (OPEN", h["tip"])

    # --- finding 9, C53b
    def test_one_reference_time(self):
        """The audit's fixture: elapsed 10 and remaining 20 at the capture, assembly 2 s, shown at the handoff (the
        frame 2 s old): "for 14.0 s; deadline in 16.0 s" where 12 and 18 are right."""
        r = js("return runPhaseDist({phase_elapsed_s: 10, deadline_in_s: 20, snap_age_s: 2}, 1000, 1002);")
        self.assertEqual(r, {"elapsed": "for 12.0 s", "deadline": "deadline in 18.0 s"})
        # a standalone answer: snap_age_s (filled at serialization) plus its receipt age
        r = js("return runPhaseDist({phase_elapsed_s: 0, deadline_in_s: 30, snap_age_s: 5}, null, null, {standalone: true, recvAge: 1});")
        self.assertEqual(r, {"elapsed": "for 6.0 s", "deadline": "deadline in 24.0 s"})
        r = js("return runPhaseDist({phase_elapsed_s: 2, deadline_in_s: 30}, null, null, {standalone: true, recvAge: 1});")
        self.assertEqual(r, {"elapsed": "for at least 3.0 s", "deadline": "deadline in at most 29.0 s"})
        r = js("return runPhaseDist({phase_elapsed_s: 2, deadline_in_s: 30, snap_age_s: null}, null, null, {standalone: true, recvAge: 0});")
        self.assertIn("for at least 2.0 s (the answer's age is not known", r["elapsed"])
        self.assertIn("deadline in at most 30.0 s", r["deadline"])
        # through the evidence dialog: a live run's answer
        rec = {"id": "r9", "title": "Kill", "experiment": "kill", "started": 99.0, "state": "running", "phase": "observe",
               "phase_elapsed_s": 0, "deadline_in_s": 30, "snap_age_s": 5}
        h = page(f"return evidenceHtml({json.dumps(rec)});")
        self.assertIn("<b>observe</b> for 5.0 s · deadline in 25.0 s", h)

    # --- finding 12, C52b
    def test_bounds_round_in_their_own_direction(self):
        self.assertEqual(js("return [atMostTxt(4.34), atLeastTxt(4.36), atLeastTxt(0.05), atMostTxt(0.7), atLeastTxt(0.7)];"),
                         ["at most 4.4 s", "at least 4.3 s", None, "at most 0.7 s", "at least 0.7 s"])
        self.assertEqual(js("return faultLeftTxt(faultLeft({deadline_in_s: 4.34}, true, {age: 0, age_lb: true}), true);"), "at most 4.4 s left")
        self.assertEqual(js("return faultLeftTxt(faultLeft({deadline_in_s: -4.36}, true, {age: 0, age_lb: true}), true);"), "timer due at least 4.3 s ago; removal not listed yet")
        self.assertEqual(js("return faultLeftTxt(faultLeft({deadline_in_s: -0.05}, true, {age: 0, age_lb: true}), true);"), "timer due; how long ago is not known; removal not listed yet")
        self.assertEqual(js("return nextTryTxt({next_try_in_s: 4.34}, {age: 0, age_lb: true});"), "next try in at most 4.4 s")
        self.assertEqual(js("return nextTryTxt({next_try_in_s: -4.36}, {age: 0, age_lb: true});"), "next try due at least 4.3 s ago")
        # a lower-bound age: floored, and never "at least <0.1s"
        self.assertEqual(js("return ageOf({read_at: 1, read_age_s: 12.69}, 'read_at', 1000, null).txt;"), "at least 12.6s ago")
        self.assertNotIn("<", js("return ageOf({read_at: 1, read_age_s: 0.04}, 'read_at', 1000, null).txt;"))
        # the audit's "for at least <1 s": a lower bound under 0.1 s says the time is not known
        r = js("return runPhaseDist({phase_elapsed_s: 0.04, deadline_in_s: 4.34}, null, null, {standalone: true});")
        self.assertNotIn("<1 s", r["elapsed"])
        self.assertIn("not known", r["elapsed"])
        self.assertEqual(r["deadline"], "deadline in at most 4.4 s")

    # --- finding 13, C57
    def test_silence_and_drain_durations_are_monotonic(self):
        """The audit's backward-clock fixture rendered "silent -100s · bundles elsewhere 0/1"."""
        back = {"since": 1100, "left_at": 1000, "why": "silent", "total": 1, "elsewhere": 0}
        r = js(f"return silenceTxt({json.dumps(back)}, 0);")
        self.assertIsNone(r["s"])
        self.assertNotIn("-", r["txt"].split("(")[0].replace("silent from", ""))
        self.assertIn("how long is not known", r["txt"])
        self.assertEqual(js(f"return silenceTxt({json.dumps(dict(back, since_age_s=30, left_age_s=10))}, 5).txt;"), "silent for 20.0 s")
        self.assertEqual(js("return silenceTxt({since: 990, why: 'silent', left_at: null, since_age_s: 10}, 2.5).txt;"), "silent for 12.5 s")
        self.assertEqual(js("return silenceTxt({since: 990, why: 'silent', left_at: null, since_age_s: 10}, null).txt;"), "silent for at least 10.0 s")
        self.assertIn("the lab reports its age as unknown", js("return silenceTxt({since: 990, left_at: null, since_age_s: null}, 1).txt;"))
        # through the map: a broker that left (listed in an earlier frame), the wall clock stepped back between since
        # and left_at
        def left(orph):
            m = message(T0)
            f0 = copy.deepcopy(m["frames"][0])
            f0.update(t=T0 - 1, seq=seq_of(T0 - 1))
            f1 = m["frames"][0]
            f1["cluster"]["brokers"] = ["broker-1"]
            f1["cluster"]["orphans"] = {"broker-2": orph}
            m["frames"] = [f0, f1]
            return page(feed(m) + "return nodes.get('b:broker-2').sub.textContent;")
        sub = left(back)
        self.assertNotIn("-100", sub)
        self.assertIn("how long not known", sub)
        self.assertIn("silent for 100.0 s, then left", left(dict(back, since_age_s=130, left_age_s=30)))
        # a live silent broker's ring: cluster.down_age_s plus the frame's age, never viewT() - down
        def silent(f, c):
            c["down"] = {"broker-2": T0 + 500}  # a wall stamp after the frame: a stepped clock
            c["down_age_s"] = {"broker-2": 7}
        sub = page(feed(with_frame(message(T0), silent)) + "loop(__clock.ms); return nodes.get('b:broker-2').sub.textContent;")
        self.assertTrue(sub.startswith("silent for 7."), sub)
        def silent_old(f, c):
            c["down"] = {"broker-2": T0 + 500}
        sub = page(feed(with_frame(message(T0), silent_old)) + "loop(__clock.ms); return nodes.get('b:broker-2').sub.textContent;")
        self.assertIn("(how long not known)", sub)
        self.assertNotIn("-", sub.split("·")[0])
        sub = page(feed(with_frame(message(T0), lambda f, c: (silent_old(f, c), c.update(down_age_s={"broker-2": None})))) + "loop(__clock.ms); return nodes.get('b:broker-2').sub.textContent;")
        self.assertIn("(how long not known)", sub)
        # the drain: since_age_s plus the meta's receipt age; without it, the start time only
        self.assertEqual(js("return drainForTxt({since: 5000, since_age_s: 12}, 0.5);"), " for 12.5 s")
        self.assertIn("since", js("return drainForTxt({since: 5000}, 0.5);"))
        self.assertIn("how long is not known", js("return drainForTxt({since: 5000}, 0.5);"))
        m = message(T0)
        m["delivery"]["draining"] = True
        m["recon"] = {"since": T0 + 500, "since_age_s": 3}
        st = page(feed(m) + "return $('#dc-state').textContent;")
        self.assertTrue(st.startswith("draining for 3."), st)
        for r in ({"since": T0 + 500}, {"since": T0 + 500, "since_age_s": None}):
            m["recon"] = r
            st = page(feed(m) + "return $('#dc-state').textContent;")
            self.assertIn("how long is not known", st)
        self.assertNotIn("clocks disagree", st)


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Merge17Test(unittest.TestCase):
    """Round-17 seam: a row the run store marks disputed (lower_bound null, disputed true) or not established
    (completeness "unknown") is never rendered as an exact value or as a lower bound, whatever it was saved as."""

    @staticmethod
    def _cell(h, name):
        return h.split(f"<td>{name}</td><td>")[1].split("</td>")[0]

    def _rec(self, saved_lb, row):
        rec = _order_rec(dict(AUDIT_WINDOW, covered_s=100, edge_gap_s=0, between_gap_s=0, span_wall_s=100))
        rec["verdict"]["measurements"][0].update(value=12, lower_bound=saved_lb)
        rec["reassessed"] = {"loss": None, "processing": None, "order": "not_supported", "why": ["disputed"],
                             "rules": "C56", "rows": [row]}
        return rec

    def test_disputed_row_is_neither_exact_nor_at_least(self):
        row = {"name": ORDER_ROW, "value": 12, "lower_bound": None, "disputed": True, "completeness": "disputed",
               "counted": 0, "provenance": "order",
               "note": "disputed: the verdict says 12, its window counts 0, not 12; neither number is established"}
        for saved in (False, True, None):
            rec = self._rec(saved, row)
            if saved is None:
                del rec["verdict"]["measurements"][0]["lower_bound"]
            cell = self._cell(page(f"return evidenceHtml({json.dumps(rec)});"), ORDER_ROW)
            self.assertNotIn("≥", cell, saved)
            self.assertIn("12?", cell)
            self.assertIn("its window counts 0, not 12", cell)

    def test_unusable_counter_row_is_not_established(self):
        row = {"name": ORDER_ROW, "value": 12, "lower_bound": None, "disputed": False, "completeness": "unknown",
               "counted": None, "provenance": "order", "note": "not established: its window's count is not usable"}
        cell = self._cell(page(f"return evidenceHtml({json.dumps(self._rec(False, row))});"), ORDER_ROW)
        self.assertNotIn("≥", cell)
        self.assertIn("not established", cell)

    def test_reconciliation_row_ignores_a_disputed_entry(self):
        rec = self._rec(False, {"name": "messages delivered more than once", "value": 0, "lower_bound": None,
                                "disputed": True, "completeness": "disputed", "provenance": "order"})
        self.assertEqual(self._cell(page(f"return evidenceHtml({json.dumps(rec)});"),
                                    "messages delivered more than once"), "0")


# round 18 (audit r17): the series point rebuilding 3 first deliveries in [100, 200], kept with every point
def _r18_rec(flag, during, row_value=12, name=ORDER_ROW, prev=None, series=True, **kw):
    row = {"name": name, "value": row_value, "unit": ""}
    if flag is not None:
        row["lower_bound"] = flag
    vm = ([{"name": prev, "value": 0, "unit": ""}] if prev else []) + [row]
    rec = {"id": "r1", "title": "Order", "experiment": kw.pop("experiment", "order"), "started": 99.0, "state": "done",
           "verdict": {"outcome": "measured", "text": "x", "measurements": vm},
           "measurements": {"during": dict(during, **{"from": 100.0, "to": 200.0})}, **kw}
    if series:
        rec["series"] = [{"t": 150.0, "t_from": 149.0, "t_to": 150.0, "dt": 1.0, "counts": {"reordered": 3, "dups": 0}}]
        rec["capture"] = [{"what": "series", "dropped": 0, "without_cursor": 0, "cursor_resets": 0}]
    return rec


@unittest.skipUnless(shutil.which("node"), "node not installed")
class Round18Test(unittest.TestCase):
    """Audit round 17, page side: C58 dispute before coverage (finding 1), C56b validated coverage inputs (finding 6),
    C52c floored stall bounds (finding 7), the dated, refreshed evidence dialog (finding 9)."""

    @staticmethod
    def _cells(rec, name=ORDER_ROW):
        ev = Round16Test._cell(page(f"return evidenceHtml({json.dumps(rec)});"), name)
        res = page(f"Run.sel = 0; return Run.resultHtml({json.dumps(rec)});")
        return ev, res.split(f"<span>{name}</span><b>")[1].split("</b>")[0]

    def _not_established(self, rec, words, name=ORDER_ROW):
        for cell in self._cells(rec, name):
            self.assertIn("not established", cell)
            self.assertNotIn("≥", cell)
            self.assertIn(words, cell)

    # --- finding 1, C58
    def test_rebuilt_series_contradiction_is_never_a_bound(self):
        """The audit's fixture: row 12, summary 12, complete retained series 3; an edge hole too. Every saved flag."""
        during = dict(C56_FULL, reordered=12, edge_gap_s=5, counter_gap_s=5, covered_s=95, unclassified=0)
        for flag in (False, True, None):
            with self.subTest(flag=flag):
                self._not_established(_r18_rec(flag, during), "rebuilt from its retained series counts 3")
        # an undisputed row over the same hole stays a lower bound
        ok = _r18_rec(False, during, series=False)
        self.assertIn("≥12", self._cells(ok)[0])

    def test_summary_contradiction_first_for_every_flag_and_provenance(self):
        """An ambiguous duplicate row whose summary counts 0, over an edge-hole window: never ≥12."""
        during = dict(C56_FULL, dups=0, edge_gap_s=5, counter_gap_s=5, covered_s=95, unclassified=0)
        for flag in (False, True, None):
            for prev, exp in ((None, "kill"), ("first deliveries after a later message of the same conversation", "order")):
                rec = _r18_rec(flag, during, name="duplicate deliveries", prev=prev, series=False, experiment=exp,
                               reconcile={"epoch": 1, "totals": {}, "coverage": {"complete": True}})
                with self.subTest(flag=flag, prev=prev):
                    self._not_established(rec, "its window counts 0", "duplicate deliveries")
        # a reconciliation row keeps its own value
        rec = _r18_rec(False, during, name="duplicate deliveries", prev="out-of-order deliveries", series=False, experiment="kill",
                       reconcile={"epoch": 1, "totals": {"unclassified": 0}, "coverage": {"complete": True}})
        self.assertNotIn("not established", self._cells(rec, "duplicate deliveries")[0])

    def test_invalid_count_and_verdict_claim(self):
        during = dict(C56_FULL, reordered=0, unclassified=0)
        self._not_established(_r18_rec(None, during, row_value=1.5, series=False), "not a whole number")
        rec = _r18_rec(False, dict(during, reordered=2), row_value=2, series=False)
        rec["verdict"]["text"] = ORDER_TEXT  # "none first delivered"
        self._not_established(rec, "the verdict says none")
        # the store's disputed row stands for every flag, whatever the window
        rows = [{"name": ORDER_ROW, "value": 0, "lower_bound": None, "disputed": True, "counted": 3, "provenance": "order",
                 "note": "disputed: the verdict says 0, its window counts 3"}]
        for flag in (False, True, None):
            rec = _r18_rec(flag, during, row_value=0, series=False, reassessed={"rows": rows})
            with self.subTest(flag=flag):
                self._not_established(rec, "its window counts 3")

    # --- finding 6, C56b
    def test_unusable_coverage_is_never_complete(self):
        base = dict(C44_ZERO, unplaced=0, clock_step_unattributed_s=0, span_wall_s=100)
        cases = [(dict(base, covered_s=None), "unknown", "covered_s is null"),
                 (dict(base, covered_s="bad"), "unknown", 'covered_s is invalid ("bad")'),
                 ({k: v for k, v in base.items()}, "unknown", "covered_s is not in the record"),
                 (dict(base, covered_s=-5), "unknown", "covered_s is invalid (-5)"),
                 (dict(base, covered_s=100, span_wall_s=True), "unknown", "span_wall_s is invalid (true)"),
                 (dict(base, covered_s=100, clock_step_intervals=0.5), "unknown", "clock_step_intervals is invalid (0.5"),
                 (dict(base, covered_s=100, counter_gaps_n=-1), "unknown", "counter_gaps_n is invalid"),
                 (dict(base, covered_s=100, unplaced=0.5), "unknown", "unplaced is invalid"),
                 (dict(base, covered_s=100, clock_step_intervals=2), "complete", None),
                 (dict(base, covered_s=50, counter_gap_s="x"), "unknown", "counter_gap_s is not usable"),
                 (dict(base, covered_s=99, counter_gap_s=1), "holes", "counter_gap_s is 1"),
                 (dict(base, covered_s=None, edge_gap_s=2, counter_gap_s=2), "holes", None)]
        cls = {"reordered": 0, "unclassified": 0, "unclassified_unknown_s": 0, "anomalies_lower_bound": False}
        for w, state, words in cases:
            with self.subTest(w=w):
                r = page(f"return c56Window({json.dumps(w)});")
                self.assertEqual(r["state"], state, r["txt"])
                if words:
                    self.assertIn(words, r["txt"])
                t = page(f"return anomTotalQ({json.dumps(dict(w, **cls))}, 'reordered');")
                self.assertEqual(t == "0", state == "complete", t)

    def test_c56_window_is_total(self):
        vals = [None, 0, -1, 0.5, "x", True, [], {}, 1e308]
        ws = [{k: v} for k in ("covered_s", "span_wall_s", "span_s", "counter_gap_s", "unplaced", "clock_step_intervals", "counter_gaps_n") for v in vals]
        ws += [None, [], "w", 3]
        got = page(f"return {json.dumps(ws)}.map(w => {{ try {{ return c56Window(w).state; }} catch (e) {{ return 'THREW'; }} }});")
        self.assertNotIn("THREW", got)

    # --- finding 7, C52c
    def test_stall_lower_bound_is_floored(self):
        m = {"publish_stall_s": 4.36, "publish_stall_lower_bound": True, "publish_stall_tail_s": 0.0}
        t = page(f"return stallTxt({json.dumps(m)}, 'publish');")
        self.assertTrue(t.startswith("≥4.3"), t)

    # --- finding 9
    def test_evidence_dialog_is_dated_and_refreshed(self):
        live = {"id": "r1", "title": "t", "started": 99.0, "state": "running", "phase": "inject", "phase_elapsed_s": 5,
                "deadline_in_s": 20, "snap_age_s": 0}
        code = (f"let n = 0; const recs = [{json.dumps(live)}, {json.dumps(dict(live, phase_elapsed_s=8, deadline_in_s=17))}];\n"
                "globalThis.fetch = async () => { const r = recs[Math.min(n++, 1)]; return {ok: true, status: 200, json: async () => r}; };\n"
                "return (async () => { await openEvidence('r1'); const a = $('#ev-out').innerHTML;\n"
                "  __clock.ms += 2000; evTick(); const b = $('#ev-out').innerHTML;\n"
                "  await evRefresh(); const c = $('#ev-out').innerHTML;\n"
                "  globalThis.fetch = async () => { throw new Error('down'); }; __clock.ms += 1000; await evRefresh(); const d = $('#ev-out').innerHTML;\n"
                "  return [a, b, c, d, n]; })();")
        a, b, c, d, n = page(code)
        self.assertIn("as of &lt;1 s ago", a)
        self.assertIn("deadline in 20.0 s", a)
        self.assertIn("as of 2.0 s ago", b)
        self.assertIn("deadline in 18.0 s", b)
        self.assertEqual(n, 2)
        self.assertIn("for 8.0 s", c)
        self.assertIn("re-reading the run failed (", d)
        self.assertIn("Historical, as of this answer", d)
