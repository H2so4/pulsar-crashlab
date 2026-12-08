"""Round 8 audit regressions for runs.py: backlog dated by its own observation and counted once
per generation (#3, C28), refusals only on the lab's mutated false (#5, C29), the latest dump's
failure rejects lock evidence (#7, C26), the longest stall and the tail stall kept apart (#9,
C30), no restore by label alone (#10), and the stop acknowledgement (stale text)."""

import unittest

from pulsarlab import runs
from tests import test_runs as base
from tests.test_runs_round5 import part

T0 = base.T0


def pt(t, acked, inflight=5, dt=1):
    return {"t": t, "dt": dt, "acked": acked, "inflight": inflight, "counts": {"acked": acked}}


# ---- #9 / C30 ---------------------------------------------------------------------------------

class LongestVsTailStallTest(unittest.TestCase):
    """#9, C30: "ongoing" belongs to the longest stall only when that same stall reaches the end."""

    def test_the_audit_reproduction(self):
        # three zero-ack intervals, one with an ack, then one zero-ack interval
        ser = [pt(101, 0), pt(102, 0), pt(103, 0), pt(104, 7), pt(105, 0)]
        self.assertEqual(runs.longest_gap(ser, "acked", runs.pending), (3.0, False))
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["from"], st["to"], st["ongoing"]), (3.0, 100, 103, False))
        self.assertEqual((st["tail_s"], st["tail_from"], st["tail_to"]), (1.0, 104, 105))

    def test_the_longest_reaching_the_end_is_ongoing(self):
        st = runs.stall_runs([pt(101, 0), pt(102, 4), pt(103, 0), pt(104, 0)], "acked", runs.pending)
        self.assertEqual((st["s"], st["ongoing"], st["tail_s"]), (2.0, True, 2.0))

    def test_no_tail_when_the_last_interval_acknowledged(self):
        st = runs.stall_runs([pt(101, 0), pt(102, 0), pt(103, 4)], "acked", runs.pending)
        self.assertEqual((st["s"], st["ongoing"], st["tail_s"], st["tail_to"]), (2.0, False, 0.0, None))

    def test_a_stall_followed_only_by_an_unknown_counter_may_go_on(self):
        # round 10, C36: the last point's counter is unknown, so the stall that reached 102 may go on
        # through it: ongoing and the tail are not known, and the stall is a lower bound
        ser = [pt(101, 0), pt(102, 0), {"t": 103, "dt": 1, "acked": None, "inflight": 5}]
        st = runs.stall_runs(ser, "acked", runs.pending)
        self.assertEqual((st["s"], st["ongoing"], st["tail_s"], st["lower_bound"], st["counter_unknown_s"]),
                         (2.0, None, None, True, 1.0))

    def test_nothing_measured_is_none(self):
        self.assertIsNone(runs.stall_runs([], "acked", runs.pending))
        # round 11 (C36b): an interval whose counter is unknown is an evidence gap with its seconds
        st = runs.stall_runs([{"t": 1, "dt": 1, "acked": None}], "acked", runs.pending)
        self.assertEqual((st["s"], st["lower_bound"], st["counter_unknown_s"]), (None, False, 1.0))

    def test_wording_names_the_tail_separately(self):
        # round 12 (C40): "ended" only with measured progress between them (ended, tail_separate)
        d = {"to": 105.0, "counted_to": 105.0, "publish_stall_s": 3.0, "publish_stall_ongoing": False,
             "publish_stall_tail_s": 1.0, "publish_stall_tail_to": 105.0, "publish_stall_ended": True,
             "publish_stall_tail_separate": True}
        got = runs.ongoing_phrase(d)
        self.assertIn("that stall ended; a shorter one of 1", got)
        self.assertNotIn("still stalled", got)
        d.update(publish_stall_ongoing=True, publish_stall_tail_s=3.0)
        self.assertEqual(runs.ongoing_phrase(d), "still stalled at the end of the window")
        self.assertEqual(runs.ongoing_phrase({**d, "publish_stall_ongoing": False, "publish_stall_tail_s": 0.0}), "")

    def test_summary_carries_both_for_publish_and_consume(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            f.script_broker_loss(f.lab)
            d = f.run_exp("kill")["measurements"]["during"]
        finally:
            f.tearDown()
        for w in ("publish", "consume"):
            for suf in ("_s", "_from", "_to", "_ongoing", "_tail_s", "_tail_from", "_tail_to"):
                self.assertIn(f"{w}_stall{suf}", d)
        if d["publish_stall_ongoing"]:
            self.assertEqual(d["publish_stall_tail_s"], d["publish_stall_s"])


# ---- #3 / C28 ---------------------------------------------------------------------------------

def bp(t, backlog, frm, to, gen, precise=True):
    """A series point as the lab publishes it (C28): the total, its partitions' oldest and newest
    stats_read_at, and the admin generation it came from."""
    return {"t": t, "dt": 1, "backlog": backlog, "backlog_precise": precise, "backlog_from": frm,
            "backlog_to": to, "backlog_gen": gen}


class BacklogObservationTest(unittest.TestCase):
    """#3, C28: a backlog is placed by when its partitions were read, and counted once."""

    def test_the_audit_reproduction_republished_reading_counts_once(self):
        # one admin read at 99.5 republished at 100..104: one reading, read before the window
        ser = [bp(100 + k, 7, 99.5, 99.5, 41) for k in range(5)]
        got, undated = runs.backlog_readings(ser, 100.0, 110.0)
        self.assertEqual((got, undated), ([], 0))  # read before the window: not its start
        got, _ = runs.backlog_readings(ser, 99.0, 110.0)
        self.assertEqual(len(got), 1)

    def test_distinct_generations_dated_by_backlog_to(self):
        ser = [bp(101, 5, 100.2, 100.6, 1), bp(102, 5, 100.2, 100.6, 1), bp(103, 9, 102.1, 102.4, 2),
               bp(104, 9, 102.1, 102.4, 2), bp(105, 12, 104.0, 104.3, 3)]
        got, _ = runs.backlog_readings(ser, 100.0, 105.0)
        self.assertEqual([p["backlog_gen"] for p in got], [1, 2, 3])

    def test_a_span_straddling_the_start_is_not_counted(self):
        got, _ = runs.backlog_readings([bp(101, 5, 99.8, 100.4, 1)], 100.0, 105.0)
        self.assertEqual(got, [])
        # closed at its start (a verified window): a read completing at the start counts
        got, _ = runs.backlog_readings([bp(101, 5, 100.0, 100.4, 1)], runs.Closed(100.0), 105.0)
        self.assertEqual(len(got), 1)
        got, _ = runs.backlog_readings([bp(101, 5, 100.0, 100.4, 1)], 100.0, 105.0)
        self.assertEqual(got, [])

    def test_points_without_observation_times_are_undated_not_placed(self):
        ser = [{"t": 101, "dt": 1, "backlog": 5}, {"t": 102, "dt": 1, "backlog": None}]
        self.assertEqual(runs.backlog_readings(ser, 100.0, 105.0), ([], 1))

    def test_run_summary_counts_generations_and_dates_by_reads(self):
        f = base.Fixture("run")
        f.setUp()
        try:
            real = f.lab.point

            def point(t):  # each admin generation republished for 3 s, read 1.2 s before its first point
                p = real(t)
                g = int(t // 3)
                p.update(backlog_from=3 * g - 1.4, backlog_to=3 * g - 1.2, backlog_gen=g)
                return p
            f.lab.point = point
            for k in range(0, 60):
                f.lab.at(k, lambda k=k: f.lab.traffic.update(backlog=10 * (k // 3)))
            rec = f.run_exp("backlog")
        finally:
            f.tearDown()
        d = rec["measurements"]["during"]
        self.assertGreater(d["backlog_readings"], 0)
        # one reading per generation (published three times each)
        self.assertLessEqual(d["backlog_readings"], (d["to"] - d["from"]) / 3 + 1)
        self.assertAlmostEqual(d["backlog_start_t"] - d["backlog_start_from"], 0.2, places=6)
        self.assertAlmostEqual(d["backlog_end_t"] - d["backlog_end_from"], 0.2, places=6)
        x = (d["backlog_start_t"] + 1.2) / 3  # a read time, not a publication time
        self.assertAlmostEqual(x, round(x), places=6)
        self.assertEqual(d["backlog_undated"], 0)


# ---- #7 / C26 ---------------------------------------------------------------------------------

class LockErrorTest(unittest.TestCase):
    """#7: a fresh retained dump does not hide the latest dump's failure."""

    def test_the_audit_reproduction(self):
        # retained dump read at 99, reading at 100, the latest dump failed: as the lab produces it
        r = {"t": 100.0, "sources": {"admin": {"read_at": 99.6, "stale_after": 10}},
             "partitions": [{"n": 0, "state": "owned", "owner": "broker-1", "lock_known": True,
                             "lock_owner": "broker-1", "lock_read_at": 99.0, "lock_err": "latest dump failed",
                             "claimed_by": None, "claim_read_at": 99.5, "claim_err": None,
                             "bundle_read_at": 99.4, "bundle_err": None}]}
        s = runs.compact(r, "observe")
        p = s["parts"][0]
        self.assertEqual(p[runs.P_LOCK_ERR], "latest dump failed")
        self.assertIn("latest dump failed", runs.owner_evidence(p, s))
        self.assertFalse(runs.locked(p, s))
        clean = list(p)
        clean[runs.P_LOCK_ERR] = None
        self.assertEqual(runs.owner_evidence(clean, s), "")
        self.assertTrue(runs.locked(clean, s))

    def test_an_older_record_without_lock_err_is_read_as_none(self):
        p = part(0, "broker-1", 100.0)
        self.assertIsNone(runs.col(p, runs.P_LOCK_ERR))


# ---- #5 / C29 ---------------------------------------------------------------------------------

class MutationOutcomeTest(base.Fixture):
    """#5, C29: an intervention is refused only when the lab said mutated false."""

    def outcomes(self, *calls):
        def go():
            for args, kw in calls:
                self.runner.intervention(*args, **kw)
        self.script_broker_loss(self.lab)
        self.lab.at(18, go)
        rec = self.run_exp("kill")
        return rec, [(x["outcome"], x.get("mutated")) for x in rec["interventions"]]

    def test_the_audit_reproduction_a_post_request_decode_error_is_not_a_refusal(self):
        # the lab's caller says "refused" (an exception class it took for validation), but the
        # request was sent: C29 mutated null. The run must not exclude it.
        rec, got = self.outcomes((("/api/action", {"op": "unload"}, "refused", {"mutated": None}, "bad JSON"), {}))
        self.assertEqual(got, [("failed", None)])
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("could have changed", rec["verdict"]["text"])

    def test_mutated_true_and_missing_are_failed(self):
        _, got = self.outcomes((("/api/fault", {"what": "bookie"}, "refused", {"mutated": True}, "x"), {}),
                               (("/api/fault", {"what": "bookie"}, "refused", {}, "x"), {}),
                               (("/api/fault", {"what": "bookie"}, "refused", None, "x"), {}))
        self.assertEqual(got, [("failed", True), ("failed", None), ("failed", None)])

    def test_mutated_false_is_refused_whatever_the_caller_inferred(self):
        rec, got = self.outcomes((("/api/ops", {"op": "x"}, "failed", {"mutated": False}, "bad op"), {}),
                                 (("/api/ops", {"op": "y"}, "failed", None, "bad op"), {"mutated": False}))
        self.assertEqual(got, [("refused", False), ("refused", False)])
        self.assertNotIn("could have changed", rec["verdict"]["text"])

    def test_a_record_without_mutated_is_not_known_refused(self):
        self.assertFalse(runs.known_refused({"outcome": "refused"}))
        self.assertTrue(runs.known_refused({"outcome": "refused", "mutated": False}))


# ---- #10 / stale text -------------------------------------------------------------------------

class StopAcknowledgementTest(base.Fixture):
    def test_stop_says_restoration_will_be_attempted(self):
        said = []
        self.lab.at(5, lambda: said.append(self.runner.stop(self.runner.current.id)))
        self.script_broker_loss(self.lab)
        self.run_exp("kill")
        self.assertEqual(len(said), 1)
        self.assertIn("will be attempted", said[0])
        self.assertNotIn("is restored", said[0])


if __name__ == "__main__":
    unittest.main()
