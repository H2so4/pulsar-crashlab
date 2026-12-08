"""Guided runs against a scripted fake lab (no Docker, no Pulsar, no sleeping):
python3 -m unittest discover"""

import json
import tempfile
import types
import unittest

from pulsarlab import runs
from pulsarlab.runs import (
    Busy,
    Records,
    Runner,
    Store,
    handover_at,
    longest_gap,
    owner_moves,
    reg_gone,
    znodes_moved_at,
)

T0 = 1_000_000.0


class FakeClock:
    """Wall time t and monotonic time m advance together; a test steps the wall clock alone by
    changing t."""

    def __init__(self):
        self.t, self.m, self.hooks = T0, 500.0, []

    def time(self):
        return self.t

    def mono(self):
        return self.m

    def sleep(self, s, stop=None):
        if stop is not None and stop.is_set():
            return
        self.t += s
        self.m += s
        for h in self.hooks:
            h(self.t)


class FakeLab:
    """A cluster of two brokers, three bookies and three ZooKeeper members, driven by a script of
    changes timed from the injection (`at`) or the restore (`after_restore`)."""

    def __init__(self, clock):
        self.clock, self.runner, self.calls = clock, None, []
        self.brokers, self.down = ["broker-1", "broker-2"], []
        # partition -> [state, owner, bundle, ledger]
        self.locks_read = True  # a fresh ZooKeeper dump backs every claim
        self.ledger_state = "OPEN"  # every partition's newest ledger, as its metadata was read
        # the ledger catalog listing behind the ledger fields (audit round 17, finding 4): its failure and
        # how many listed ledgers it could not place; its read time is times["listed"] (default t - 1.5)
        self.listing_error, self.unresolved = None, 0
        self.sub_errors: dict = {}  # admin sub-reading -> the error of its latest read
        self.checks: dict = {}  # fault label -> its latest read-back {ok, at, detail}, set by a test
        self.auto_checks = True  # otherwise: as the ops helper does, at the injection and every 10 s
        self.fault_since: dict = {}  # fault label -> when it was injected
        self.hist: dict = {}  # fault label -> every read-back the helper listed for it (as ops keeps `checks`)
        self.gaps: dict = {}  # fault label -> the helper's check_gaps for it, set by a test
        self.ended: dict = {}  # fault label -> (how, when) it ended, for its history entry
        self.incarnation = None  # the helper's incarnation as the reading names it (C10), where a test sets it
        self.member_err: dict = {}  # ZooKeeper member -> the error of its own latest read (C12)
        self.member_at: dict = {}  # ZooKeeper member -> a fixed read_at for it
        self.conn_at: dict = {}  # client -> a fixed conn_read_at for it (C12)
        self.resolved: dict = {}  # broker -> broker_resolved, where a test overrides it
        self.times: dict = {}  # a source's read_at, or "claim"/"lock"/"ledger_start": a fixed read time
        self.claims: dict = {}  # partition -> a broker claiming it without the lock
        self.bundle_err: dict = {}  # partition -> the error of its bundle mapping's latest read (C19)
        self.parts = {0: ["owned", "broker-2", "0x0_0x1", 10], 1: ["owned", "broker-2", "0x1_0x2", 11],
                      2: ["owned", "broker-1", "0x2_0x3", 12]}
        self.ens = ["bookie-1", "bookie-2"]
        self.bookies = {f"bookie-{i}": {"registered": True, "reachable": True} for i in (1, 2, 3)}
        self.zk_up, self.serving = True, 3
        self.regs = {"broker-1": {"connected": True, "bundles": ["0x2_0x3"]},
                     "broker-2": {"connected": True, "bundles": ["0x0_0x1", "0x1_0x2"]}}
        self.faults, self.stale = [], set()
        self.workload = {"mode": "direct", "sub_type": "Key_Shared", "producers": 1, "consumers": 1, "rate": 50,
                         "work_ms": 0, "conversations": 100, "seed": 1}
        self.clients_down: set = set()
        self.unclassified = 0  # C31: deliveries per point the anomaly classifier did not check
        self.traffic = {"acked": 50, "recv": 50, "errors": 0, "inflight": 3, "backlog": 0, "unconsumed": 0, "ooo": 0,
                        "reordered": 0, "dup_reordered": 0}
        self.lat_ms, self.containers, self.owned_reply = 5.0, {}, {}
        self.quorum = {"ledger": 10, "E": 2, "Qw": 2, "Qa": 2}
        # the lab's delivery cursor (contract C35): its incarnation and one counter for every point
        self.inc, self.seq = "lab-inc-1", 0
        self.series = [self.point(T0 - i) for i in range(6, 0, -1)]
        self.events, self.event_id = [], 0
        self.records = Records(capacity=50)
        self.versions = {"brokers": {"broker-1": {"pulsar": "4.0.0"}}}
        self.script, self.t_inject, self.t_restore = [], None, None
        self.restore_effect = None
        self.extra_acks = []  # (t, partition, ledger)
        # C31b totals and C37 identity_complete, as convo.Ledger.reconcile reports them
        self.reconcile_report = {"drained": True, "why_not": "", "identity_complete": True,
                                 "coverage": {"complete": True},
                                 "totals": {"unclassified": 0, "unreadable": 0, "classification_complete": True,
                                            "identity_complete": True},
                                 "window": {
            "from": "mark", "attempted": 900, "unanswered": 0, "acked_not_received": 0, "ambiguous_stored": 1,
            "ambiguous_not_stored": 2, "rejected_delivered": 0, "reordered": 0, "dup_messages": 0,
            "dup_reordered_messages": 0, "dup_processed_messages": 0}}
        clock.hooks.append(self.step)

    # scripting
    def at(self, rel, fn):
        self.script.append(("inject", rel, fn))

    def after_restore(self, rel, fn):
        self.script.append(("restore", rel, fn))

    def step(self, t):
        for entry in list(self.script):
            base = {"inject": self.t_inject, "restore": self.t_restore, "now": 0}[entry[0]]
            if base is not None and t >= base + entry[1]:
                self.script.remove(entry)
                entry[2]()
        self.series.append(self.point(t))
        if self.runner and self.traffic["acked"]:
            for n, p in self.parts.items():
                if p[0] == "owned":
                    for _ in range(10):
                        self.runner.on_ack(t, n, p[3], self.lat_ms)
        for x in [x for x in self.extra_acks if x[0] <= t]:
            self.extra_acks.remove(x)
            self.runner.on_ack(t, x[1], x[2], self.lat_ms)

    def point(self, t):
        p = {"t": t, "dt": 1, "recv_errors": 0, "dups": 0, "redelivered": 0, **self.traffic}
        self.seq += 1
        p.update(inc=self.inc, seq=self.seq)  # C35: shaped as the lab's tick produces it
        # the exact integer delta of each counter over the tick (contract C13)
        p["counts"] = {k: int(round(p[k] * p["dt"])) for k in runs.COUNTER_KEYS if p.get(k) is not None}
        # shaped as the lab produces it (C31, C33): deliveries the classifier did not check (null:
        # coverage unknown), the interval's wall endpoints and the wall-clock step over it
        unc = self.unclassified
        p["counts"]["unclassified"] = unc
        p.update(t_from=t - p["dt"], t_to=t, clock_step_s=0.0,
                 anomalies_lower_bound=None if unc is None else unc > 0)
        # the backlog's own observation (contract C28): the partitions' stats read 0.5 s before the
        # point, one admin generation per second; all null with no backlog
        b = p.get("backlog") is not None
        p.update(backlog_from=t - 0.5 if b else None, backlog_to=t - 0.5 if b else None,
                 backlog_gen=int(round(t * 1000)) if b else None)
        return p

    # the lab interface
    def check(self, label):
        if label in self.checks or not self.auto_checks:
            return self.checks.get(label)
        since = self.fault_since.get(label, self.clock.t)
        at = since + 0.01 + 10 * ((self.clock.t - since - 0.01) // 10)  # the injection's, then every 10 s
        return {"ok": True, "at": at, "detail": "read back in place", "error": None,
                "age_s": round(self.clock.t - at, 1)}

    def checks_of(self, label):
        """Every read-back listed for the fault so far: the latest (check) appended when new."""
        h = self.hist.setdefault(label, [])
        if label not in self.checks and self.auto_checks:
            since = self.fault_since.get(label, self.clock.t)
            k = 0
            while since + 0.01 + 10 * k <= self.clock.t:
                at = since + 0.01 + 10 * k
                if not any(c["at"] == at for c in h):
                    h.append({"ok": True, "at": at, "detail": "read back in place", "error": None})
                k += 1
        else:
            c = self.checks.get(label)
            if c and c.get("at") is not None and not any(x["at"] == c["at"] and x.get("ok") == c.get("ok") for x in h):
                h.append({k: v for k, v in c.items() if k != "age_s"})
        return [dict(c) for c in h]

    def listed(self, label):
        return {"label": label, "since": self.fault_since.get(label), "instance": self.instance_of(label),
                "phase": "active", "check": self.check(label),
                "checks": self.checks_of(label), "check_gaps": list(self.gaps.get(label, []))}

    def instance_of(self, label):
        """The ops helper's immutable instance id of the fault (contract C15)."""
        since = self.fault_since.get(label)
        return None if since is None else f"inc1:{label}@{since}"

    def identity(self, b):
        ok = self.resolved.get(b, True)
        return {"resolved": ok, "container": f"pulsar-crashlab-{b}-1" if ok else None,
                "container_id": f"c0ffee{b[-1]}" if ok else None,
                "why": "" if ok else f"192.0.2.{b[-1]} is not among the inspected addresses of a running {b} container"}

    def reading(self):
        srcs = ("admin", "zookeeper", "bookie ports", "bookie registry", "ledger metadata", "faults")
        t = self.clock.t
        tm = self.times
        return {"t": t, "sources": {s: {"age": 0.0, "read_at": tm.get(s, t), "stale": s in self.stale,
                                        "stale_after": 3 if s == "zookeeper" else 10} for s in srcs},
                "brokers": list(self.brokers), "down": list(self.down),
                "broker_ids": {b: f"192.0.2.{b[-1]}:8080" for b in self.brokers + ["broker-2"]},
                "broker_resolved": {b: self.resolved.get(b, True) for b in self.brokers + ["broker-2"]},
                "broker_identity": {b: self.identity(b) for b in self.brokers + ["broker-2"]},
                "bookie_identity": {k: self.identity(k) for k in self.bookies},
                "inventory": {"partitions_known": True, "count": len(self.parts), "error": None, "read_at": t - 0.5},
                "partitions": [{"n": n, "state": p[0], "owner": p[1] if p[0] in ("owned", "silent") else None,
                                "bundle": p[2], "ledger": p[3], "ensemble": None if self.ens is None else list(self.ens),
                                "ensemble_changes": 0, "ledger_state": self.ledger_state, "ledger_error": None,
                                "ledger_read_started": tm.get("ledger_start", t - 1.5), "ledger_read_at": t - 1,
                                "ledger_listed_at": tm.get("listed", t - 1.5),
                                "ledger_listing_error": self.listing_error, "ledger_unresolved": self.unresolved,
                                "claim_read_at": tm.get("claim", t - 0.6) if p[0] in ("owned", "silent", "unlocked")
                                else None,
                                "lock_known": self.locks_read,
                                "lock_owner": p[1] if self.locks_read and p[0] == "owned" else None,
                                "lock_read_at": tm.get("lock", t - 0.5) if self.locks_read else None,
                                "claimed_by": self.claims.get(n), "stats_read_at": t - 0.5, "stats_error": None,
                                # the partition's bundle mapping provenance (C19), read with each admin pass
                                "bundle_read_at": tm.get("bundle", t - 0.7), "bundle_err": self.bundle_err.get(n),
                                "backlog": self.traffic["backlog"]} for n, p in self.parts.items()],
                "readings": {k: {"read_at": self.clock.t - 1, "error": self.sub_errors.get(k)}
                             for k in ("bundle_ranges", "partition_count", "part_bundle")},
                # each fact from its own generation, with its time and error (contract C18)
                "bookies": {k: {"rw_read_at": t - 0.5, "rw_err": None, "port_read_at": t - 0.3, "port_err": None,
                                **v} for k, v in self.bookies.items()},
                "zk": {"up": self.zk_up, "members": [self.member(i, t) for i in (1, 2, 3)],
                       "regs": json.loads(json.dumps(self.regs)), "regs_at": self.clock.t - 0.5},
                "faults": None if self.faults is None else [self.listed(f) for f in self.faults],
                "faults_incarnation": self.incarnation,
                "workload": dict(self.workload),
                "quorum": None if self.quorum is None else {"read_at": t - 1, **self.quorum},
                "clients": [{"name": n, "role": n.split("-")[0], "connected": n not in self.clients_down,
                             "conn_read_at": self.conn_at.get(n, t - 0.2), "conn_err": None}
                            for n in ("producer-1", "consumer-1")],
                "draining": False, "epoch": "e1"}

    def member(self, i, t):
        """A ZooKeeper member as the lab reads it: with the quorum lost, members 1 and 2 are stopped
        (unreachable, docker read back their process down) and member 3 answers not serving."""
        name = f"zk{i}"
        at = self.member_at.get(name, t - (30 if "zookeeper" in self.stale else 0.3))
        m = {"name": name, "serving": i <= self.serving, "read_at": at, "error": self.member_err.get(name),
             "process_down": None}
        if not self.zk_up:
            if i <= 2:
                m.update(serving=None, error="connection refused", process_down={
                    "fault": name, "kind": "stop", "read_back_at": t - 1, "age_s": 1.0, "max_age_s": 25.0,
                    "read_back_mono_age_s": 1.0, "current": "zookeeper" not in self.stale})
            else:
                m["serving"] = False
        return m

    def series_since(self, cursor):
        """Points after an (inc, seq) cursor (contract C35); another incarnation's cursor gets every
        retained point. Wall time is never the cursor."""
        inc, seq = cursor
        return [p for p in self.series if inc != self.inc or p["seq"] > seq]

    def series_after(self, cursor):
        """The lab's delivery reply (contract C35, as obs produces it): the points after the cursor,
        the lab's own cursor after them, and whether the cursor named another incarnation."""
        return {"points": self.series_since(cursor), "inc": self.inc, "seq": self.seq,
                "cursor_reset": cursor is None or cursor[0] != self.inc}

    def last_event_id(self):
        return self.event_id

    def events_since(self, after):
        return [e for e in self.events if e["id"] > after], 0

    def event(self, msg):
        self.event_id += 1
        self.events.append({"id": self.event_id, "t": self.clock.t, "kind": "cluster", "msg": msg})

    def ops_call(self, body, path, origin=None):
        self.calls.append((path, body))
        label = f"{body.get('what')}-{body.get('n')}"
        if path == "/fault":
            if self.faults:
                raise ValueError(f"{label} already has a fault")
            self.faults.append(label)
            self.fault_since[label] = self.t_inject = self.clock.t
            if body["kind"] in ("kill", "stop"):
                self.containers[label] = "exited"
            elif body["kind"] == "pause":
                self.containers[label] = "paused"
            return {"message": f"{label}: {body['kind']}", "commands": [["docker", body["kind"], label]],
                    "fault": {"label": label, "since": self.clock.t, "instance": self.instance_of(label)}}
        if path == "/restore":
            self.t_restore = self.clock.t
            if label not in self.faults:
                raise ValueError(f"{label} has no fault")
            self.checks_of(label)
            self.faults.remove(label)
            self.ended[label] = ("restored", self.clock.t)
            self.script = [e for e in self.script if e[0] != "inject"]  # a restarted node ends that story
            if self.restore_effect is not False:
                self.containers[label] = "running"
            return {"message": f"{label}: reverted"}
        self.t_inject = self.t_inject or self.clock.t
        if body.get("op") == "outage":  # one stop fault per member; the helper starts them again itself
            labels = [f"zk{m}" for m in body["members"]]
            for x in labels:
                self.faults.append(x)
                self.fault_since[x] = self.clock.t
            def expire():
                for x in labels:
                    if x in self.faults:
                        self.checks_of(x)
                        self.faults.remove(x)
                        self.ended[x] = ("expired", self.clock.t)
            self.script.append(("now", self.clock.t + body["seconds"], expire))
            return {"message": "stopped", "faults": [{"label": x, "since": self.fault_since[x],
                                                      "instance": self.instance_of(x)} for x in labels]}
        return {"message": "ok"}

    def apply(self, patch, origin=None):
        self.calls.append(("apply", patch))
        if self.t_inject is None:
            self.t_inject = self.clock.t
        else:
            self.t_restore = self.clock.t
        self.workload.update(patch)
        self.clients_down = {"producer-1", "consumer-1"}
        self.script.append(("now", self.clock.t + 2, lambda: self.clients_down.clear()))
        return dict(self.workload)

    def container_status(self, what, n):
        return self.containers.get(f"{what}-{n}", "running")

    def probe_broker(self, broker_id):
        return {"owned": self.owned_reply.get(broker_id, ["0x0_0x1", "0x1_0x2"])}

    def ledger_mark(self):
        return {"epoch": "e1", "next": {}, "n": {}}

    def reconcile(self, mark):
        self.calls.append(("reconcile", mark))
        return json.loads(json.dumps(self.reconcile_report))

    def records_window(self, since, until, limit):
        return self.records.query(since=since, until=until, limit=limit)

    def fault_commands(self, labels, since):
        return {"labels": labels, "read_at": self.clock.t, "error": None, "active": [],
                "ended": [{"label": x, "since": self.fault_since.get(x, since + 16), "instance": self.instance_of(x),
                           "ended": self.ended[x][0],
                           "ended_at": self.ended[x][1], "checks": [dict(c) for c in self.hist.get(x, [])],
                           "check_gaps": list(self.gaps.get(x, [])),
                           "commands": [{"argv": ["docker", "start", x], "rc": 0}]}
                          for x in labels if x in self.ended]}


class Fixture(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.clock = FakeClock()
        self.lab = FakeLab(self.clock)
        self.runner = Runner(self.lab, Store(self.dir.name), clock=self.clock)
        self.lab.runner = self.runner

    def tearDown(self):
        self.dir.cleanup()

    def run_exp(self, exp, prediction="", params=None):
        rid = self.runner.start(exp, prediction, params, background=False)
        return self.runner.get(rid)

    def script_broker_loss(self, lab, expire=31, takeover=32):
        """broker-2 stops answering at +1; ZooKeeper expires its session at +expire; broker-1 owns its
        partitions (on new ledgers) at +takeover. Publishing stalls in between."""
        def silent():
            lab.down = ["broker-2"]
            for n in (0, 1):
                lab.parts[n][0] = "silent"
            lab.traffic.update(acked=0, inflight=200, errors=0)

        def expired():
            lab.regs.pop("broker-2", None)
            lab.brokers, lab.down = ["broker-1"], []
            for n in (0, 1):
                lab.parts[n][0] = "unowned"

        def taken():
            for n, lid in ((0, 20), (1, 21)):
                lab.parts[n] = ["owned", "broker-1", lab.parts[n][2], lid]
            lab.regs["broker-1"]["bundles"] = ["0x0_0x1", "0x1_0x2", "0x2_0x3"]
            lab.traffic.update(acked=50, inflight=3)

        def back():
            lab.brokers, lab.down = ["broker-1", "broker-2"], []
            lab.regs.setdefault("broker-2", {"connected": True, "bundles": []})
            for p in lab.parts.values():
                p[0] = "owned"  # still with broker-2 if nobody took them
            lab.traffic.update(acked=50, inflight=3)

        lab.at(1, silent)
        lab.at(expire, expired)
        lab.at(takeover, taken)
        lab.after_restore(3, back)


class RecordsTest(unittest.TestCase):
    def test_flags_are_separate_and_never_overwritten(self):
        r = Records()
        r.note("e1", "conv-000001", 7, "redelivered", 10.0, consumer="consumer-1")
        r.note("e1", "conv-000001", 7, "duplicate", 11.0)
        r.note("e1", "conv-000001", 7, "out_of_order", 12.0)
        got = r.query()["records"][0]
        self.assertEqual({k for k, v in got["flags"].items() if v}, {"redelivered", "duplicate", "out_of_order"})
        self.assertEqual((got["first"], got["last"], got["key"]), (10.0, 12.0, "conv-000001#7"))
        self.assertEqual(r.query(flag="duplicate")["matched"], 1)
        self.assertEqual(r.query(flag="lost")["matched"], 0)
        with self.assertRaises(ValueError):
            r.note("e1", "c", 1, "corrupted", 1.0)

    def test_bounded_with_drop_count_and_filters(self):
        r = Records(capacity=3, notes=2)
        for s in range(1, 6):
            r.note("e1", "conv-000002", s, "send_error", float(s))
        q = r.query(limit=10)
        self.assertEqual((q["stored"], q["dropped"], [x["seq"] for x in q["records"]]), (3, 2, [5, 4, 3]))
        self.assertEqual(r.query(key="conv-000002#4")["matched"], 1)
        self.assertEqual(r.query(key="conv-000002")["matched"], 3)
        self.assertEqual(r.query(since=4.5)["matched"], 1)
        self.assertEqual(r.query(until=3.5)["matched"], 1)
        for _ in range(3):
            r.note("e1", "conv-000002", 5, "ambiguous_send", 6.0)
        x = r.query(key="conv-000002#5")["records"][0]
        self.assertEqual((len(x["notes"]), x["notes_dropped"]), (2, 2))


class HelpersTest(unittest.TestCase):
    def test_longest_gap_only_counts_seconds_with_work(self):
        ser = [{"t": t, "dt": 1, **p} for t, p in enumerate(
            [{"acked": 0, "inflight": 5}, {"acked": 0, "inflight": 5}, {"acked": 9, "inflight": 1},
             {"acked": 0, "inflight": 0}, {"acked": 0, "inflight": 4}], start=1)]
        # the 2 s stall ended at t=2; only the 1 s stall at t=5 reaches the end (C30)
        self.assertEqual(longest_gap(ser, "acked", lambda p: p["inflight"] > 0), (2, False))
        st = runs.stall_runs(ser, "acked", lambda p: p["inflight"] > 0)
        self.assertEqual((st["from"], st["to"], st["tail_s"], st["tail_from"], st["tail_to"]), (0, 2, 1, 4, 5))

    def sample(self, t, parts, regs=None, stale=()):
        """parts: [n, state, owner]; an owned one is shown holding its lock in a fresh dump."""
        full = [[n, st, ow, None, None, 0, 0, "x", st == "owned", None, None, None, ow if st == "owned" else None,
                 t - 0.5 if st == "owned" else None, None, t - 0.6, None, None, t - 0.7, None, None]
                for n, st, ow in parts]
        return {"t": t, "stale": list(stale), "parts": full, "at": {"admin": t}, "max_age": {"admin": 10},
                "zk": {"regs": regs or {}, "regs_at": None if regs is None else t}}

    def test_handover_needs_every_partition_owned_elsewhere_on_fresh_readings(self):
        s = [self.sample(1, [[0, "owned", "b2"], [1, "owned", "b2"]]),
             self.sample(2, [[0, "owned", "b1"], [1, "silent", "b2"]]),
             self.sample(3, [[0, "owned", "b1"], [1, "owned", "b1"]], stale=["admin"]),
             self.sample(4, [[0, "owned", "b1"], [1, "owned", "b1"]])]
        self.assertEqual(handover_at(s, "b2", [0, 1], 1.5), 4)
        self.assertIsNone(handover_at(s, "b2", [], 0))
        # last seen with b2 at 1, before 1.5: the moves may have happened before it, so none is dated after
        self.assertEqual(owner_moves(s, 1.5), 0)
        self.assertEqual(owner_moves(s, 0.5), 2)

    def test_reg_gone_only_from_fresh_dumps_after_it_was_seen(self):
        s = [self.sample(1, [], {"b2": {}}), self.sample(2, [], None), self.sample(3, [], {"b1": {}})]
        self.assertEqual(reg_gone(s, "b2", 1.5), (1, 3, 3))
        self.assertEqual(reg_gone(s, "b3", 0), (None, None, 3))
        self.assertEqual(reg_gone(s[:2], "b2", 1.5), (1, None, 1))
        self.assertEqual(reg_gone(s, "b2", 1.5, 2.5), (1, None, 1))  # gone only after the window: not in it
        self.assertEqual(reg_gone([], "b2", 0), (None, None, None))

    def test_znodes_moved_needs_its_session_gone_and_others_holding_them(self):
        s = [self.sample(1, [], {"b2": {"bundles": ["x"]}, "b1": {"bundles": []}}),
             self.sample(2, [], {"b1": {"bundles": []}}),
             self.sample(3, [], {"b1": {"bundles": ["x", "y"]}})]
        self.assertEqual(znodes_moved_at(s, "b2", ["x"], 0), 3)
        self.assertIsNone(znodes_moved_at(s, "b2", [], 0))


class BrokerKillRunTest(Fixture):
    def test_kill_measures_stall_session_and_takeover_then_verifies_recovery(self):
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill", "about 30 seconds")
        self.assertEqual(rec["state"], "done", rec["verdict"])
        self.assertEqual(rec["prediction"], "about 30 seconds")
        self.assertEqual([p["name"] for p in rec["phases"]],
                         ["preconditions", "baseline", "inject", "observe", "restore", "after", "reconcile",
                          "evaluate"])
        self.assertTrue(all(p["ended"] for p in rec["phases"]))
        self.assertEqual(rec["target"]["name"], "broker-2")
        inject = rec["actions"][0]
        # the container the run targeted, which the helper must still find under that name (C16)
        self.assertEqual(inject["request"], {"path": "/fault", "body": {"what": "broker", "n": 2, "kind": "kill",
                                                                         "seconds": 110, "expect_id": "c0ffee2"}})
        # the fake helper's bare argv list, recorded as a command whose state and exit code are not known
        self.assertEqual([(c["cmd"], c["state"], c["rc"]) for c in inject["commands"]],
                         [(["docker", "kill", "broker-2"], None, None)])
        self.assertEqual(rec["actions"][1]["request"]["path"], "/restore")
        self.assertIsNone(rec["actions"][1]["commands"])  # the helper sent none: kept as unknown
        self.assertIn("ended early", rec["observe_end"])
        v = rec["verdict"]
        self.assertEqual(v["outcome"], "measured")
        self.assertTrue(v["text"].startswith("Measured: "), v["text"])
        got = {m["name"]: m["value"] for m in v["measurements"]}
        self.assertEqual(got["all its partitions observed owned elsewhere after"], 32.0)  # when admin's read completed
        self.assertEqual(got["its ZooKeeper registration gone after"], 30.5)  # when the dump was read
        # +1 to +32, counted from the first read-back (+0.01): the second straddling it is not attributed
        self.assertEqual(got["longest publish stall (during: sends pending, none acknowledged)"], 30)
        self.assertTrue(got["recovery verified"])
        self.assertIn("After a complete drain, 0 acknowledged messages of the run window were not delivered", v["text"])
        self.assertNotIn("not stored", v["text"])
        self.assertEqual(rec["fault_commands"]["labels"], ["broker-2"])
        self.assertEqual(rec["fault_commands"]["ended"][0]["commands"][0]["argv"], ["docker", "start", "broker-2"])
        self.assertEqual(rec["recovery"]["verified"], True)
        names = {c["name"] for c in rec["recovery"]["checks"]}
        self.assertIn("fault gone from the ops helper's list", names)
        self.assertIn("container broker-2 running", names)
        self.assertIn("broker-2 registered", names)
        self.assertEqual(rec["versions"], self.lab.versions)
        self.assertEqual(rec["quorum_baseline"]["Qw"], 2)
        self.assertGreater(rec["measurements"]["baseline"]["acked"], 0)
        self.assertEqual(rec["stale_acks"], {})
        self.assertIsNone(self.runner.live())

    def test_history_survives_a_restart(self):
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill")
        again = Runner(self.lab, Store(self.dir.name), clock=self.clock)
        self.assertEqual([s["id"] for s in again.summaries()], [rec["id"]])
        self.assertEqual(again.summaries()[0]["outcome"], "measured")
        self.assertEqual(again.get(rec["id"])["verdict"], rec["verdict"])
        self.assertIsNone(again.get("../../etc/passwd"))

    def test_unverified_recovery_is_reported_not_assumed(self):
        self.script_broker_loss(self.lab)
        self.lab.restore_effect = False
        self.lab.script = [e for e in self.lab.script if e[0] != "restore"]
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])
        self.assertIn("Recovery was NOT verified within 120 s", rec["verdict"]["text"])
        self.assertIn("container broker-2 running", rec["verdict"]["text"])
        self.assertEqual(rec["phases"][4]["outcome"], "failed")

    def test_stop_restores_verifies_and_skips_loss_claims(self):
        self.script_broker_loss(self.lab)
        self.lab.at(5, lambda: self.runner.stop(self.runner.current.id))
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")
        self.assertTrue(rec["verdict"]["text"].startswith("Inconclusive: stopped by request during observe"))
        self.assertEqual([c[0] for c in self.lab.calls], ["/fault", "/restore"])
        self.assertTrue(rec["recovery"]["verified"])
        self.assertIn("Loss not assessed", rec["verdict"]["text"])
        self.assertNotIn("reconcile", [c[0] for c in self.lab.calls])


class PreconditionTest(Fixture):
    def test_active_fault_aborts_before_anything_is_done(self):
        self.lab.faults = ["bookie-3"]
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")
        self.assertEqual(self.lab.calls, [])
        failed = [c for c in rec["preconditions"] if not c["ok"]]
        self.assertEqual([c["name"] for c in failed], ["no active fault"])
        self.assertEqual(failed[0]["observed"], ["bookie-3"])
        self.assertIn("Inconclusive: not started: no active fault", rec["verdict"]["text"])

    def test_claim_not_backed_by_a_lock_read_blocks_the_start(self):
        self.lab.locks_read = False  # brokers claim their bundles, no fresh dump shows the locks
        rec = self.run_exp("kill")
        self.assertEqual(rec["state"], "aborted")
        failed = [c["name"] for c in rec["preconditions"] if not c["ok"]]
        self.assertIn("every partition owned, its lock held by the owner (fresh ZooKeeper dump)", failed)

    def test_stale_source_and_no_traffic_fail(self):
        self.lab.stale = {"zookeeper"}  # its members' reads are then old too
        self.lab.series = []
        self.lab.traffic.update(acked=0, recv=0)
        rec = self.run_exp("graceful")
        failed = {c["name"] for c in rec["preconditions"] if not c["ok"]}
        self.assertEqual(failed, {"readings fresh", "traffic flowing", "ZooKeeper quorum, every member serving"})

    def test_one_run_at_a_time_and_validation(self):
        self.runner.current = runs.Run("x", runs.SPECS["kill"], "", {}, T0)
        with self.assertRaises(Busy):
            self.runner.start("graceful", background=False)
        self.runner.current = None
        for bad in ({"experiment": "nope"}, {"experiment": "kill", "params": {"delay_ms": 5}},
                    {"experiment": "slow-bookie", "params": {"delay_ms": 0}}):
            with self.assertRaises(ValueError):
                self.runner.start(bad["experiment"], "", bad.get("params"), background=False)

    def test_refused_injection_restores_nothing(self):
        def refuse(body, path, origin=None):
            self.lab.calls.append((path, body))
            e = ValueError("broker-2 does not exist")
            e.reply = {"mutated": False}  # C22: the helper guarantees it changed nothing
            raise e
        self.lab.ops_call = refuse
        rec = self.run_exp("graceful")
        self.assertEqual(rec["state"], "failed")
        self.assertEqual(len(self.lab.calls), 1)
        self.assertIn("could not be injected: broker-2 does not exist", rec["verdict"]["text"])
        self.assertTrue(rec["actions"][0]["refused"])


class IsolationRunTest(Fixture):
    def script(self):
        lab = self.lab

        def expired():
            lab.regs.pop("broker-2")
            lab.brokers = ["broker-1"]
            for n in (0, 1):
                lab.parts[n][0] = "unowned"
            lab.owned_reply["192.0.2.2:8080"] = []

        def taken():
            for n, lid in ((0, 20), (1, 21)):
                lab.parts[n] = ["owned", "broker-1", lab.parts[n][2], lid]
            lab.regs["broker-1"]["bundles"] = ["0x0_0x1", "0x1_0x2", "0x2_0x3"]

        lab.at(30, expired)
        lab.at(32, taken)
        lab.after_restore(5, lambda: (lab.brokers.append("broker-2"),
                                      lab.regs.__setitem__("broker-2", {"connected": True, "bundles": []})))

    def test_fencing_claimed_only_with_all_the_evidence(self):
        self.script()
        rec = self.run_exp("isolation")
        body = rec["actions"][0]["request"]["body"]
        self.assertEqual((body["kind"], body["peers"], body["action"]), ("partition", ["zookeeper"], "DROP"))
        self.assertIn("Fencing evidence", rec["verdict"]["text"])
        self.assertTrue(rec["probes"])
        got = {m["name"]: m["value"] for m in rec["verdict"]["measurements"]}
        self.assertEqual(got["ownership znodes held by other brokers' sessions after"], 31.5)

    def test_ack_on_the_old_ledger_after_takeover_blocks_the_claim(self):
        self.script()
        self.lab.extra_acks.append((T0 + 15 + 38, 0, 10))  # +38: after the takeover, inside the verified window
        rec = self.run_exp("isolation")
        self.assertIn("Fencing not established", rec["verdict"]["text"])
        self.assertIn("acks on older ledgers more than 1 s after newer ones: {'0': 1}", rec["verdict"]["text"])

    def test_broker_still_claiming_its_bundles_blocks_the_claim(self):
        self.script()
        self.lab.script = [e for e in self.lab.script if e[1] != 30]
        self.lab.at(30, lambda: (self.lab.regs.pop("broker-2"), self.lab.brokers.remove("broker-2")))
        rec = self.run_exp("isolation")
        self.assertIn("still reported owning its old bundles", rec["verdict"]["text"])


class SlowBookieRunTest(Fixture):
    def test_latency_before_during_after_with_quorum(self):
        lab = self.lab
        lab.at(0, lambda: setattr(lab, "lat_ms", 205.0))
        lab.after_restore(0, lambda: setattr(lab, "lat_ms", 5.0))
        rec = self.run_exp("slow-bookie", params={"delay_ms": 200})
        body = rec["actions"][0]["request"]["body"]
        self.assertEqual((body["kind"], body["delay_ms"], "jitter_ms" in body), ("delay", 200, False))
        self.assertEqual(rec["target"]["name"], "bookie-1")
        text = rec["verdict"]["text"]
        self.assertIn("E=2, Qw=2, Qa=2", text)
        self.assertIn("publish p50 was 5.0 / 205.0 / 5.0 ms", text)
        self.assertEqual(rec["phases"][3]["detail"], "observation bound reached (30 s)")


class WorkloadRunTest(Fixture):
    def test_order_reconciles_before_restoring_the_workload(self):
        self.lab.at(1, lambda: self.lab.traffic.update(ooo=3, reordered=3))
        rec = self.run_exp("order")
        self.assertEqual([c[0] for c in self.lab.calls], ["apply", "reconcile", "apply"])
        self.assertEqual(self.lab.calls[2][1], {"sub_type": "Key_Shared", "rate": 50, "conversations": 100})
        self.assertIn("with a Shared subscription", rec["verdict"]["text"])
        self.assertIn("effect", rec["marks"])
        self.assertTrue(rec["recovery"]["verified"])

    def test_precondition_reads_the_workload(self):
        self.lab.workload["mode"] = None  # neither direct nor proxy: refused, nothing changed
        rec = self.run_exp("proxy")
        self.assertEqual(rec["state"], "aborted")
        self.assertEqual(self.lab.calls, [])

    def test_proxy_runs_from_proxy_mode_and_switches_to_direct(self):
        self.lab.workload["mode"] = "proxy"
        rec = self.run_exp("proxy")
        self.assertNotEqual(rec["state"], "aborted")
        self.assertEqual(self.lab.calls[0], ("apply", {"mode": "direct"}))


class CatalogTest(unittest.TestCase):
    def test_every_experiment_is_listed_with_what_it_does(self):
        cat = Runner(FakeLab(FakeClock()), Store(tempfile.mkdtemp())).catalog()
        self.assertEqual({c["id"] for c in cat}, {"graceful", "kill", "scale", "bookie", "zk", "order", "backlog",
                                                   "proxy", "freeze", "isolation", "slow-bookie"})
        for c in cat:
            self.assertTrue(c["title"] and c["question"] and c["target"] and c["fault"])

    def test_unwritable_store_still_runs_in_memory(self):
        s = Store("/proc/definitely/not/writable")
        self.assertTrue(s.error)
        self.assertEqual(s.summaries(), [])
        self.assertTrue(s.save({"id": "20260101-000000-abcd"}))


class RecordsWindowTest(unittest.TestCase):
    """Finding 50: a window matches findings timed inside it, not a record's lifetime."""

    def test_window_between_two_findings_matches_nothing(self):
        r = Records()
        r.note("e1", "conv-000001", 3, "duplicate", 1.0)
        r.note("e1", "conv-000001", 3, "out_of_order", 20.0)
        self.assertEqual(r.query(since=10, until=11)["matched"], 0)
        self.assertEqual(r.query(since=10, until=11)["records"], [])
        got = r.query(since=0, until=5)
        self.assertEqual(got["matched"], 1)
        rec = got["records"][0]
        self.assertEqual({k for k, v in rec["flags"].items() if v}, {"duplicate"})
        self.assertEqual([f["t"] for f in rec["findings"]], [1.0])
        self.assertEqual([n["t"] for n in rec["notes"]], [1.0])
        self.assertEqual(r.query(flag="out_of_order", since=0, until=5)["matched"], 0)
        self.assertIn("by", got["window"])

    def test_findings_past_the_limit_are_unknown_not_absent(self):
        r = Records(findings=2)
        for t in (1.0, 2.0, 30.0, 40.0):
            r.note("e1", "conv-000001", 3, "redelivered", t)
        got = r.query(since=35, until=36)
        self.assertEqual((got["matched"], got["uncertain"]), (0, 1))
        self.assertIsNone(got["records"][0]["flags"]["redelivered"])
        self.assertEqual(r.query(since=50)["records"], [])


class WindowedHelpersTest(HelpersTest):
    """Finding 4: evidence after the window's end does not count."""

    def test_takeover_and_znodes_after_the_window_are_not_evidence(self):
        s = [self.sample(1, [[0, "owned", "b2"]], {"b2": {"bundles": ["x"]}}),
             self.sample(5, [[0, "owned", "b1"]], {"b1": {"bundles": ["x"]}})]
        self.assertEqual(handover_at(s, "b2", [0], 0), 5)
        self.assertIsNone(handover_at(s, "b2", [0], 0, 4))
        self.assertIsNone(znodes_moved_at(s, "b2", ["x"], 0, 4))
        self.assertEqual(owner_moves(s, 0, 4), 0)
        self.assertEqual(owner_moves(s, 0), 1)

    def test_unknown_ensembles_never_show_a_bookie_gone(self):
        s = [{"t": 1, "stale": [], "parts": [[0, "owned", "b1", 10, None, 0, 0, "x"]]},
             {"t": 2, "stale": [], "parts": [[0, "owned", "b1", None, [], 0, 0, "x"]]},
             {"t": 3, "stale": ["ledger metadata"], "parts": [[0, "owned", "b1", 10, ["k2"], 0, 0, "x"]]}]
        w = runs.ensemble_watch(s, "k1", [0], 0)
        self.assertEqual((w["out_at"], w["reads"]), (None, 0))
        self.assertIsNone(runs.compact({"t": 1, "partitions": [{"n": 0, "ensemble": None}]}, "x")["parts"][0][4])


class FencingWindowTest(Fixture):
    """Findings 3 and 4: fencing needs answers from the broker and evidence from before the restore."""

    def isolate(self, takeover_after_restore=False):
        lab = self.lab

        def expired():
            lab.regs.pop("broker-2")
            lab.brokers = ["broker-1"]
            for n in (0, 1):
                lab.parts[n][0] = "unowned"

        def taken():
            for n, lid in ((0, 20), (1, 21)):
                lab.parts[n] = ["owned", "broker-1", lab.parts[n][2], lid]
            lab.regs["broker-1"]["bundles"] = ["0x0_0x1", "0x1_0x2", "0x2_0x3"]
            lab.owned_reply["192.0.2.2:8080"] = []

        lab.at(30, expired)
        if takeover_after_restore:
            lab.after_restore(1, taken)
        else:
            lab.at(32, taken)

    def test_no_answer_from_the_broker_is_not_fencing_evidence(self):
        self.isolate()
        self.lab.probe_broker = lambda broker_id: {"owned": None}
        rec = self.run_exp("isolation")
        text = rec["verdict"]["text"]
        self.assertNotIn("Fencing evidence", text)
        self.assertIn("Fencing not established", text)
        self.assertIn("gave no answer", text)

    def test_takeover_only_after_restore_is_not_fencing(self):
        self.isolate(takeover_after_restore=True)
        rec = self.run_exp("isolation")
        text = rec["verdict"]["text"]
        self.assertNotIn("Fencing evidence", text)
        self.assertIn("its partitions were not all observed owned by another broker", text)
        got = {m["name"]: m["value"] for m in rec["verdict"]["measurements"]}
        self.assertEqual(got["first ack on a newer ledger, per partition (s after isolation)"], {"0": None, "1": None})
        self.assertIsNone(got["all its partitions observed owned elsewhere after"])

    def test_stale_ack_after_the_restore_does_not_count_during(self):
        self.isolate()
        self.lab.after_restore(2, lambda: self.lab.extra_acks.append((self.clock.t, 0, 10)))
        rec = self.run_exp("isolation")
        self.assertIn("Fencing evidence", rec["verdict"]["text"])
        self.assertEqual(rec["stale_acks"], {"0": 1})  # kept in the record, outside the window judged


class BookieEnsembleTest(Fixture):
    """Findings 6 and 7: an unread ensemble proves nothing, either way."""

    def test_unknown_ensemble_is_not_a_replacement(self):
        self.lab.at(1, lambda: setattr(self.lab, "ens", None))
        rec = self.run_exp("bookie")
        text = rec["verdict"]["text"]
        self.assertIn("replacement was not observed: no fresh, error-free ledger metadata read", text)
        self.assertNotIn("was out of every open ensemble", text)
        got = {m["name"]: m["value"] for m in rec["verdict"]["measurements"]}
        self.assertIsNone(got["out of every open ensemble after"])

    def test_still_present_only_from_a_successful_read(self):
        rec = self.run_exp("bookie")  # nothing changes: the ensemble still has bookie-1
        self.assertIn("the last complete ledger metadata read", rec["verdict"]["text"])
        self.assertIn("still had bookie-1 in the ensembles of the OPEN ledgers of partitions [0, 1, 2]",
                      rec["verdict"]["text"])

    def test_stale_metadata_is_not_still_present(self):
        self.lab.at(1, lambda: self.lab.stale.add("ledger metadata"))
        self.lab.after_restore(2, lambda: self.lab.stale.discard("ledger metadata"))
        rec = self.run_exp("bookie")
        self.assertIn("no fresh, error-free ledger metadata read", rec["verdict"]["text"])
        self.assertNotIn("still in", rec["verdict"]["text"])

    def test_replacement_seen(self):
        self.lab.at(5, lambda: setattr(self.lab, "ens", ["bookie-2", "bookie-3"]))
        rec = self.run_exp("bookie")
        self.assertIn("bookie-1 was out of every open ensemble that had it", rec["verdict"]["text"])

    def test_unread_ensemble_fails_the_precondition(self):
        self.lab.parts[2][3] = None
        rec = self.run_exp("bookie")
        self.assertEqual(rec["state"], "aborted")
        self.assertIn("open ledger and ensemble read for every owned partition",
                      [c["name"] for c in rec["preconditions"] if not c["ok"]])


class EvidenceChainTest(Fixture):
    """Finding 47: commands and results attached to a failure are kept."""

    def test_failed_restore_keeps_the_helpers_commands(self):
        self.script_broker_loss(self.lab)
        real = self.lab.ops_call

        def ops(body, path, origin=None):
            if path == "/restore":
                err = RuntimeError("docker start failed")
                err.reply = {"commands": [{"argv": ["docker", "start", "x"], "rc": 1}], "results": [{"ok": False}]}
                raise err
            return real(body, path, origin)
        self.lab.ops_call = ops
        rec = self.run_exp("kill")
        a = rec["actions"][1]
        self.assertFalse(a["ok"])
        self.assertEqual(a["commands"][0]["rc"], 1)
        self.assertEqual(a["results"], [{"ok": False}])
        self.assertFalse(a["refused"])

    def test_fault_history_read_failure_is_kept_as_unknown(self):
        self.script_broker_loss(self.lab)

        def broken(labels, since):
            raise RuntimeError("ops helper unreachable")
        self.lab.fault_commands = broken
        rec = self.run_exp("kill")
        self.assertEqual(rec["fault_commands"]["error"], "ops helper unreachable")
        self.assertIsNone(rec["fault_commands"]["ended"])


class InterventionTest(Fixture):
    """Finding 49: a request to the lab's API during a run is kept and makes the verdict inconclusive."""

    def test_manual_change_during_a_run_makes_it_inconclusive(self):
        self.script_broker_loss(self.lab)
        self.lab.at(3, lambda: self.runner.intervention("/api/workload", {"rate": 10}, "ok", {"rate": 10}))
        self.lab.at(4, lambda: self.runner.intervention("/api/fault", {"what": "bookie"}, "refused", {"mutated": False}, "bad"))
        rec = self.run_exp("kill")
        self.assertEqual(len(rec["interventions"]), 2)
        self.assertEqual(rec["interventions"][0]["phase"], "observe")
        v = rec["verdict"]
        self.assertEqual(v["outcome"], "inconclusive")
        self.assertTrue(v["text"].startswith("Inconclusive: 1 request(s) to the lab's API"), v["text"])
        self.assertIn("/api/workload", v["text"])
        self.assertNotIn("/api/fault", v["text"])  # refused: nothing was done
        self.assertEqual(self.runner.summaries()[0]["interventions"], 2)

    def test_refused_requests_alone_leave_the_verdict(self):
        self.script_broker_loss(self.lab)
        self.lab.at(3, lambda: self.runner.intervention("/api/ops", {"op": "x"}, "refused", {"mutated": False}, "bad op"))
        rec = self.run_exp("kill")
        self.assertEqual(rec["verdict"]["outcome"], "measured")

    def test_nothing_recorded_without_a_run(self):
        self.runner.intervention("/api/workload", {"rate": 10}, "ok")
        self.assertIsNone(self.runner.current)


class RecoveryFreshnessTest(Fixture):
    """Finding 54: a container read as running earlier is not taken as running now."""

    def test_container_that_stops_again_is_not_recovered(self):
        self.script_broker_loss(self.lab)
        self.lab.after_restore(2, lambda: self.lab.containers.__setitem__("broker-2", "exited"))
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])
        c = next(c for c in rec["recovery"]["checks"] if c["name"] == "container broker-2 running")
        self.assertEqual(c["observed"]["status"], "exited")
        self.assertLessEqual(c["observed"]["read_s_ago"], 5)

    def test_status_read_error_is_unknown(self):
        self.script_broker_loss(self.lab)

        def broken(what, n):
            raise RuntimeError("ops helper unreachable")
        self.lab.container_status = broken
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])
        c = next(c for c in rec["recovery"]["checks"] if c["name"] == "container broker-2 running")
        self.assertIsNone(c["ok"])
        self.assertEqual(c["observed"]["error"], "ops helper unreachable")


class PersistenceTest(Fixture):
    """Finding 55: save failures reach the store's error and the run's summary; interrupted runs are
    the same in the file, the summary and the record."""

    def test_failed_save_is_reported(self):
        self.script_broker_loss(self.lab)
        self.runner.store.save = self._fail
        rec = self.run_exp("kill")
        self.assertTrue(rec["persist_error"])
        s = self.runner.summaries()[0]
        self.assertEqual((s["saved"], s["persist_error"]), (False, rec["persist_error"]))
        self.assertIn(rec["id"], self.runner.store.error)

    def _fail(self, rec):
        self.runner.store.unsaved[rec["id"]] = "OSError: disk full"
        return "OSError: disk full"

    def test_saved_runs_say_so(self):
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill")
        self.assertEqual(rec["persist_error"], "")
        self.assertTrue(self.runner.summaries()[0]["saved"])
        self.assertEqual(self.runner.store.error, "")
        self.assertEqual(Store(self.dir.name).load(rec["id"])["persist_error"], "")

    def test_save_error_clears_when_that_run_is_saved(self):
        st = Store(self.dir.name)
        st.unsaved["20260101-000000-abcd"] = "OSError: x"
        self.assertTrue(st.error)
        self.assertEqual(st.save({"id": "20260101-000000-abcd"}), "")
        self.assertEqual(st.error, "")

    def test_interrupted_run_is_normalized_everywhere(self):
        rid = "20260101-000000-abcd"
        rec = {"id": rid, "experiment": "kill", "state": "running", "phase": "observe", "verdict": None,
               "phases": [{"name": "observe", "started": 1.0, "ended": None, "outcome": "running", "detail": ""}]}
        Store(self.dir.name).save(rec)
        again = Runner(self.lab, Store(self.dir.name), clock=self.clock)
        s = again.summaries()[0]
        got = again.get(rid)
        on_disk = json.loads((again.store.root / f"{rid}.json").read_text())
        for r in (got, on_disk):
            self.assertEqual((r["state"], r["phase"], r["interrupted_in"]), ("interrupted", None, "observe"))
            self.assertEqual(r["phases"][-1]["outcome"], "interrupted")
            self.assertTrue(r["verdict"]["text"].startswith("Inconclusive: the lab stopped during the observe phase"))
        self.assertEqual((s["state"], s["outcome"]), ("interrupted", "inconclusive"))


class DeliveryWordingTest(Fixture):
    """Finding 2 (runner side): only delivery is measured; an incomplete drain claims no loss."""

    def test_incomplete_drain_says_not_observed_delivered(self):
        self.script_broker_loss(self.lab)
        self.lab.reconcile_report.update(drained=False, why_not="a consumer is disconnected")
        self.lab.reconcile_report["window"]["acked_not_received"] = 7
        text = self.run_exp("kill")["verdict"]["text"]
        self.assertIn("Loss not assessed: the drain did not complete (a consumer is disconnected)", text)
        self.assertIn("7 acknowledged messages of the run window were not observed delivered", text)
        self.assertNotIn("not stored", text)
        self.assertNotIn("were stored", text)

    def test_missing_or_incomplete_drain_field_is_not_a_drain(self):
        self.script_broker_loss(self.lab)
        self.lab.reconcile_report.pop("drained")
        self.lab.reconcile_report["complete"] = False
        text = self.run_exp("kill")["verdict"]["text"]
        self.assertIn("Loss not assessed", text)

    def test_newer_field_names_are_read(self):
        self.script_broker_loss(self.lab)
        w = self.lab.reconcile_report["window"]
        for old in ("ambiguous_stored", "ambiguous_not_stored"):
            w.pop(old)
        w.update(ambiguous_delivered=4, ambiguous_not_delivered=5)
        rec = self.run_exp("kill")
        got = {m["name"]: m["value"] for m in rec["verdict"]["measurements"]}
        self.assertEqual(got["ambiguous sends delivered / not observed delivered"], "4 / 5")


class JudgeAuditTest(Fixture):
    """Every judge: bounded windows, no claims from unread or failed observations."""

    def test_zk_outage_needs_fresh_readings(self):
        def lose():
            self.lab.zk_up = False
            self.lab.stale.add("zookeeper")  # the observer could not read it: not an observed loss
        self.lab.at(1, lose)
        self.lab.at(15, lambda: (setattr(self.lab, "zk_up", True), self.lab.stale.discard("zookeeper")))
        rec = self.run_exp("zk")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("not observed without a quorum, from its members' own fresh readings", rec["verdict"]["text"])

    def test_zk_outage_measured(self):
        self.lab.at(1, lambda: setattr(self.lab, "zk_up", False))
        self.lab.at(15, lambda: setattr(self.lab, "zk_up", True))
        rec = self.run_exp("zk")
        text = rec["verdict"]["text"]
        # the loss is inside the members' verified stop (+0.01 to +10.01); the return, after the helper
        # started them again, is recovery and is labelled so, never part of the fault's effect
        self.assertIn("ZooKeeper had no quorum from 1 s after the stop; it was observed back 15 s after the stop, "
                      "after the last read-back that verified the members stopped (+10 s): that return is recovery",
                      text)
        got = {m["name"]: (m["value"], m["note"]) for m in rec["verdict"]["measurements"]}
        # from the members' own evidence: the stopped members' docker read-back, the others' own reads
        self.assertEqual(got["no quorum for"], (13.7, "includes recovery after the fault's verified window"))
        self.assertEqual(got["seconds counted while no quorum (inside the verified window)"][0], 9.0)

    def test_scale_join_after_restore_is_not_counted(self):
        def joined():
            self.lab.brokers = ["broker-1", "broker-2", "broker-3"]
        self.lab.after_restore(0, joined)
        rec = self.run_exp("scale")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("no new broker was observed joining", rec["verdict"]["text"])

    def test_counter_gaps_make_a_window_inconclusive(self):
        self.script_broker_loss(self.lab)
        real = self.lab.step

        def gappy(t):
            real(t)
            if self.lab.t_inject is not None and t > self.lab.t_inject + 2 and self.lab.t_restore is None:
                self.lab.series.pop()
        self.clock.hooks = [gappy]
        rec = self.run_exp("kill")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("the lab's own counters cover", rec["verdict"]["text"])

    def test_workload_change_never_in_effect_is_inconclusive(self):
        real = self.lab.apply

        def apply(patch, origin=None):
            got = real(patch, origin)
            self.lab.script = [e for e in self.lab.script if e[0] != "now"]  # the clients never come back
            return got
        self.lab.apply = apply
        rec = self.run_exp("order")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("workload change was not observed in effect", rec["verdict"]["text"])

    def test_backlog_unread_at_the_window_edges_is_inconclusive(self):
        self.lab.at(0, lambda: self.lab.traffic.update(backlog=None))
        self.lab.at(20, lambda: self.lab.traffic.update(backlog=5000))
        rec = self.run_exp("backlog")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("backlog was not read within 3 s", rec["verdict"]["text"])

    def test_session_phrase_dates_its_last_read(self):
        self.assertIn("40 s before the fault's verified window ended", runs.session_phrase((5.0, None, 10.0), 0, 50.0))
        self.assertEqual(runs.session_phrase((None, None, None), 0, 50.0), "its ZooKeeper registration could not be read")
        self.assertEqual(runs.session_phrase((None, None, 9.0), 0, 50.0),
                         "it was not seen registered in any fresh ZooKeeper read")


def import_lab():
    """pulsarlab.lab without the Pulsar client installed: the client is never called here."""
    import importlib
    import sys
    from unittest import mock
    with mock.patch.dict(sys.modules, {"pulsar": mock.MagicMock()}), \
            mock.patch("importlib.metadata.version", lambda name: "test"):
        return importlib.import_module("pulsarlab.lab")


class LabHandlerTest(Fixture):
    """Findings 47 and 49 at the API: /api/ops returns the helper's commands, and every request that
    can change the cluster or the workload during a run is kept in it."""

    def setUp(self):
        super().setUp()
        try:
            self.L = import_lab()
        except Exception as e:  # noqa: BLE001
            self.skipTest(f"pulsarlab.lab not importable here: {e}")
        runner = self.runner

        class FakeLAB:
            runs = runner

            @staticmethod
            def ops(body, path="/op", full=False):
                if body.get("op") == "bad":
                    raise ValueError("op is stop, kill, ...")
                got = {"message": "docker stop x", "commands": [{"argv": ["docker", "stop", "x"], "rc": 0}]}
                return got if full else got["message"]

            @staticmethod
            def apply(body):
                return {"rate": body.get("rate")}

        self.old, self.L.LAB = self.L.LAB, FakeLAB
        self.runner.current = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, T0)
        self.runner.current.rec["phase"] = "observe"

    def tearDown(self):
        self.L.LAB = self.old
        super().tearDown()

    def post(self, path, body):
        h = self.L.Handler.__new__(self.L.Handler)
        h.path = path
        return h.change(body)

    def test_ops_returns_the_commands_and_is_kept_in_the_run(self):
        got = self.post("/api/ops", {"op": "stop", "what": "bookie", "n": 1})
        self.assertEqual(got["commands"][0]["argv"], ["docker", "stop", "x"])
        x = self.runner.current.rec["interventions"][0]
        self.assertEqual((x["path"], x["outcome"], x["phase"]), ("/api/ops", "ok", "observe"))
        # round 12 (#10): kept with the canonical cmd, its provenance named
        self.assertEqual(x["commands"], [{**c, "cmd": c["argv"], "cmd_from": "argv"} for c in got["commands"]])

    def test_refused_and_workload_requests_are_kept(self):
        with self.assertRaises(ValueError):
            self.post("/api/ops", {"op": "bad"})
        self.post("/api/workload", {"rate": 5})
        self.assertEqual([(x["path"], x["outcome"]) for x in self.runner.current.rec["interventions"]],
                         [("/api/ops", "refused"), ("/api/workload", "ok")])
        self.assertEqual(set(self.L.CHANGES), {"/api/workload", "/api/action", "/api/ops", "/api/fault",
                                               "/api/restore", "/api/reset", "/api/unresolved/ack"})

    def test_ack_is_forwarded_and_kept_as_an_intervention(self):
        seen = []

        def ops(body, path="/op", full=False):
            seen.append((path, dict(body), full))
            return {"acknowledged": True, "id": body["id"], "message": "acknowledged"}
        self.L.LAB.ops = staticmethod(ops)
        got = self.post("/api/unresolved/ack", {"id": "u-0123456789ab", "note": "checked"})
        self.assertTrue(got["acknowledged"])
        self.assertEqual(seen, [("/unresolved/ack", {"id": "u-0123456789ab", "note": "checked"}, True)])
        x = self.runner.current.rec["interventions"][0]
        self.assertEqual((x["path"], x["outcome"]), ("/api/unresolved/ack", "ok"))


if __name__ == "__main__":
    unittest.main()


class UnknownRatesTest(unittest.TestCase):
    def test_null_rates_are_not_zero_traffic(self):
        from pulsarlab import runs
        ser = [{"t": 1, "dt": 1, "acked": 5, "inflight": 1},
               {"t": 2, "dt": 1, "acked": None, "gap": "counter reset", "inflight": 1},
               {"t": 3, "dt": 1, "acked": None, "inflight": 1},
               {"t": 4, "dt": 1, "acked": 0, "inflight": 1}]
        self.assertEqual(runs.total(ser, "acked"), 5)
        self.assertEqual(runs.covered(ser), 2)
        self.assertEqual(runs.longest_gap(ser, "acked", lambda p: True), (1, True))


class OutageFaultLabelsTest(unittest.TestCase):
    def test_op_reply_faults_reach_fault_labels(self):
        from pulsarlab import runs
        run = types.SimpleNamespace(rec={"actions": [
            {"request": {"path": "/op", "body": {"op": "outage"}},
             "response": {"faults": [{"label": "zk1"}, {"label": "zk2"}]}}]})
        self.assertEqual(runs.Runner.fault_labels(run), ["zk1", "zk2"])


# ---- audit round 2 -------------------------------------------------------------------------------

def cpart(n, ledger=10, ens=("k1",), state="OPEN", read_at=None, err=None, t=0.0, started=None,
          listed_age=1.5, listing_error=None, unresolved=0):
    """A compact partition owned by b1 with its lock, newest ledger as given: its metadata read
    completed at read_at (default t - 1) and started at `started` (default 0.5 s before that),
    drawn from a catalog listing listed_age s old at t, with listing_error and `unresolved` ledgers
    not placed (round 18, finding 4)."""
    done = t - 1 if read_at is None else read_at
    return [n, "owned", "b1", ledger, None if ens is None else list(ens), 0, 0, "x", True, state,
            done, err, "b1", t - 0.5, None, t - 0.6, done - 0.5 if started is None else started,
            None, t - 0.7, None, None, None, 0.6, 0.5, 0.7, t - done,
            None if listed_age is None else t - listed_age, listing_error, unresolved, listed_age]


def csample(t, parts, stale=(), **extra):
    return {"t": t, "stale": list(stale), "parts": parts, "at": {"admin": t - 0.5, "ledger metadata": t - 1},
            "max_age": {"admin": 10},
            "zk": {"regs": {}, "regs_at": None}, **extra}


class LedgerStateTest(unittest.TestCase):
    """Defect 4: replacement and open-ensemble claims need OPEN ledgers read fresh without error."""

    def test_closed_old_errored_metadata_is_not_a_replacement(self):
        # the audit's reproduction: a CLOSED ledger read at time 1 with "timeout", seen at time 100
        s = [csample(100, [cpart(0, ens=["k2"], state="CLOSED", read_at=1, err="timeout", t=100)])]
        w = runs.ensemble_watch(s, "k1", [0], 0)
        self.assertEqual((w["out_at"], w["reads"]), (None, 0))
        for bad in (dict(state="CLOSED"), dict(err="timeout"), dict(read_at=50), dict(read_at=101),
                    dict(state=None)):
            got = runs.ensemble_watch([csample(100, [cpart(0, ens=["k2"], t=100, **bad)])], "k1", [0], 0)
            self.assertEqual(got["reads"], 0, bad)
        ok = runs.ensemble_watch([csample(100, [cpart(0, ens=["k2"], t=100)])], "k1", [0], 0)
        self.assertEqual((ok["out_at"], ok["reads"]), (99, 1))
        self.assertEqual(runs.ensemble_watch([csample(100, [cpart(0, t=100)])], "k1", [0], 0)["holding"], [0])

    def test_a_read_completed_before_the_injection_decides_nothing(self):
        got = runs.ensemble_watch([csample(10.5, [cpart(0, ens=["k2"], t=10.5)])], "k1", [0], 10)
        self.assertEqual(got["reads"], 0)  # read at 9.5, injection at 10

    def test_compact_keeps_the_ledger_and_lock_fields(self):
        r = {"t": 5.0, "sources": {"admin": {"age": 0.0, "read_at": 4.537, "stale": False}},
             "partitions": [{"n": 0, "state": "owned", "owner": "b1", "ledger": 7, "ensemble": ["k1"],
                             "ledger_state": "CLOSED", "ledger_read_at": 4.0, "ledger_error": "timeout",
                             "lock_known": True, "lock_owner": "b1", "lock_read_at": 4.5, "claimed_by": None}],
             "readings": {"partition_count": {"read_at": 1.0, "error": "boom"}},
             "faults": [{"label": "broker-2", "check": {"at": 4.0, "ok": False, "detail": "container running"}},
                        {"label": "bookie-1", "verified": "docker inspect: exited", "verified_at": 3.0},
                        {"label": "zk1"}]}
        c = runs.compact(r, "observe")
        p = c["parts"][0]
        self.assertEqual((p[runs.P_LSTATE], p[runs.P_LREAD], p[runs.P_LERR]), ("CLOSED", 4.0, "timeout"))
        self.assertEqual((p[runs.P_LOCK_OWNER], p[runs.P_LOCK_AT]), ("b1", 4.5))
        self.assertEqual(c["at"]["admin"], 4.537)  # exactly the lab's read_at, never t less a rounded age
        self.assertEqual(c["admin_errors"], ["partition_count"])
        self.assertFalse(runs.fresh(c, "admin"))
        self.assertEqual(c["fault_checks"]["broker-2"], {"ok": False, "at": 4.0, "detail": "container running",
                                                         "age_s": None})
        self.assertEqual(c["fault_checks"]["bookie-1"]["ok"], True)
        self.assertEqual(c["fault_checks"]["zk1"], {"ok": None, "at": None, "detail": None, "age_s": None})

    def test_a_closed_newest_ledger_blocks_choosing_a_bookie(self):
        r = FakeLab(FakeClock())
        r.ledger_state = "CLOSED"
        t, checks = runs.choose_bookie(r.reading(), {})
        self.assertIsNone(t)


class BookieClosedLedgerRunTest(Fixture):
    def test_ensemble_change_on_a_closed_ledger_is_not_a_replacement(self):
        self.lab.at(5, lambda: (setattr(self.lab, "ens", ["bookie-2", "bookie-3"]),
                                setattr(self.lab, "ledger_state", "CLOSED")))
        self.lab.after_restore(2, lambda: setattr(self.lab, "ledger_state", "OPEN"))
        text = self.run_exp("bookie")["verdict"]["text"]
        self.assertNotIn("was out of every open ensemble", text)
        self.assertIn("replacement was not observed", text)


class FencingBoundsTest(Fixture):
    """Defect 5: newer-ledger acks after the injection (and the takeover), probes by completion,
    dropped stale-ack times inconclusive."""

    def measure(self, acks):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["isolation"], "", {}, T0)
        run.marks["baseline"] = 0.0
        run.target = {"ledgers": {0: 10}, "partitions": [0]}
        self.runner.current = run
        for t, lid in acks:
            self.runner.on_ack(t, 0, lid, 5.0)
        self.runner.current = None
        return runs.Measure(run)

    def test_newer_ledger_ack_before_the_injection_does_not_qualify(self):
        m = self.measure([(5.0, 20)])  # the audit's reproduction: ack at 5, injection at 10
        self.assertEqual(m.new_ledger_acks([0], 10, 50), {0: None})
        m = self.measure([(15.0, 20)])
        self.assertEqual(m.new_ledger_acks([0], 10, 50), {0: 15.0})
        self.assertEqual(m.new_ledger_acks([0], 10, 50, after=20), {0: None})  # only before the takeover
        self.assertEqual(m.new_ledger_acks([0], 10, 12), {0: None})  # after the window
        m = self.measure([(15.0, 20), (25.2, 20), (25.7, 20)])
        self.assertEqual(m.new_ledger_acks([0], 10, 50, after=20), {0: 25.2})

    def test_probes_count_by_completion_and_start(self):
        m = types.SimpleNamespace(probes=[{"t": 4, "done": 6, "owned": []},  # asked before the takeover
                                          {"t": 10, "done": 31, "owned": []},  # answered after the restore
                                          {"t": 12, "owned": []},  # never completed
                                          {"t": 20, "done": 21, "owned": None},
                                          {"t": 22, "done": 23, "owned": []}])
        asked, ok = runs.probe_answers(m, 5, 30)
        self.assertEqual([p["t"] for p in asked], [20, 22])
        self.assertEqual([p["t"] for p in ok], [22])

    def test_dropped_stale_ack_times_block_fencing(self):
        IsolationRunTest.script(self)
        self.lab.at(5, lambda: self.runner.current.dropped.update({"stale ack times": 1}))
        text = self.run_exp("isolation")["verdict"]["text"]
        self.assertIn("Fencing not established", text)
        self.assertIn("were not kept", text)

    def test_probes_keep_when_they_were_asked_and_answered(self):
        IsolationRunTest.script(self)
        rec = self.run_exp("isolation")
        self.assertTrue(rec["probes"])
        self.assertTrue(all(p["done"] >= p["t"] for p in rec["probes"]))


class LockEvidenceTest(Fixture):
    """Defect 6: recovery and fencing need affirmative, fresh, matching lock evidence."""

    def test_locked_needs_a_fresh_matching_lock(self):
        s = {"t": 100.0, "max_age": {"admin": 10}}
        good = [0, "owned", "b1", None, None, 0, 0, "x", True, None, None, None, "b1", 99.0, None, 99.4, None,
                None, 99.3, None, None]
        self.assertTrue(runs.locked(good, s))
        for i, v in ((runs.P_LOCK_OWNER, "b2"), (runs.P_LOCK_OWNER, None), (runs.P_LOCK_AT, 90.0),
                     (runs.P_LOCK_AT, 101.0), (runs.P_LOCK_AT, None), (runs.P_LOCK_KNOWN, None),
                     (runs.P_CLAIM_AT, 90.0), (runs.P_CLAIM_AT, None), (runs.P_CLAIM_ERR, "timeout"),
                     (runs.P_BUNDLE_AT, 80.0), (runs.P_BUNDLE_AT, None), (runs.P_BUNDLE_ERR, "boom")):
            p = list(good)
            p[i] = v
            self.assertFalse(runs.locked(p, s), (i, v))
        self.assertFalse(runs.locked(good[:9], s))  # an older record without lock fields proves nothing
        self.assertFalse(runs.locked(good[:17], s))  # nor one without the mapping's provenance (C26)

    def test_takeover_without_lock_evidence_is_not_a_takeover(self):
        IsolationRunTest.script(self)
        self.lab.at(31, lambda: setattr(self.lab, "locks_read", False))
        self.lab.after_restore(0, lambda: setattr(self.lab, "locks_read", True))
        text = self.run_exp("isolation")["verdict"]["text"]
        self.assertNotIn("Fencing evidence", text)
        self.assertIn("not all observed owned by other brokers holding their ZooKeeper locks", text)

    def test_recovery_needs_lock_evidence(self):
        self.script_broker_loss(self.lab)
        self.lab.after_restore(1, lambda: setattr(self.lab, "locks_read", False))
        rec = self.run_exp("kill")
        self.assertFalse(rec["recovery"]["verified"])
        c = next(c for c in rec["recovery"]["checks"] if c["name"].startswith("every partition owned"))
        self.assertIn("lock not read", c["observed"]["0"])

    def test_claim_without_the_lock_after_takeover_blocks_fencing(self):
        IsolationRunTest.script(self)

        def claim():
            self.lab.parts[2][0] = "unlocked"
            self.lab.claims[2] = "broker-2"

        def unclaim():
            self.lab.parts[2][0] = "owned"
            self.lab.claims.clear()
        self.lab.at(34, claim)
        self.lab.at(37, unclaim)
        text = self.run_exp("isolation")["verdict"]["text"]
        self.assertIn("observed claiming partitions [2] without the lock", text)
        self.assertIn("Fencing not established", text)

    def test_future_dump_time_is_not_fresh(self):
        s = {"t": 10.0, "zk": {"regs_at": 12.0}}
        self.assertFalse(runs.regs_fresh(s))


class SeriesEdgeTest(unittest.TestCase):
    """Defect 15: a second straddling a window edge is not attributed to the window."""

    def test_straddling_seconds_are_counted_apart(self):
        ser = [{"t": t, "dt": 1, "acked": 10, "recv": 10, "errors": 0} for t in (10.5, 11.5, 12.5, 13.5)]
        self.assertEqual([p["t"] for p in runs.series_window(ser, 10, 13)], [11.5, 12.5])
        self.assertEqual([p["t"] for p in runs.series_edges(ser, 10, 13)], [10.5, 13.5])
        self.assertTrue(runs.flowing(ser, 9.5, n=4))
        self.assertFalse(runs.flowing(ser, 10, n=4))  # the first second began before t_from

    def test_summary_reports_the_edges(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks.update(baseline=0, inject=10.0, effect=10.0, restore=13.0, end=20)
        run.series = [{"t": t, "dt": 1, "acked": 10, "recv": 5, "errors": 0, "inflight": 1}
                      for t in (10.5, 11.5, 12.5, 13.5)]
        d = runs.Measure(run).summary("during", cut=False)  # the requested window: no read-back verified any
        self.assertEqual((d["acked"], d["covered_s"]), (20, 2))
        self.assertEqual(d["edge"], {"seconds": 2, "inside_s": 1.0, "acked": 20, "errors": 0, "recv": 10})
        self.assertEqual(d["counted_as"], runs.WINDOW_SEMANTICS)


class InterventionIntentTest(Fixture):
    """Defect 16: intent is kept before the request runs; anything not known to be refused counts."""

    def test_pending_intervention_makes_the_run_inconclusive(self):
        self.script_broker_loss(self.lab)
        self.lab.at(3, lambda: self.runner.intervention_begin("/api/fault", {"what": "bookie", "n": 1}))
        rec = self.run_exp("kill")
        self.assertEqual(rec["interventions"][0]["outcome"], "pending")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("/api/fault", rec["verdict"]["text"])

    def test_refused_requests_cannot_push_out_a_change(self):
        self.script_broker_loss(self.lab)

        def flood():
            for _ in range(100):
                self.runner.intervention("/api/ops", {"op": "bad"}, "refused", {"mutated": False}, "bad op")
            self.runner.intervention("/api/workload", {"rate": 10}, "ok", {"rate": 10})
        self.lab.at(3, flood)
        rec = self.run_exp("kill")
        self.assertEqual(len(rec["interventions"]), 100)
        self.assertIn("/api/workload", [x["path"] for x in rec["interventions"]])
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")

    def test_a_dropped_change_invalidates_attribution(self):
        self.script_broker_loss(self.lab)

        def flood():
            for _ in range(101):
                self.runner.intervention("/api/workload", {"rate": 10}, "failed", None, "unknown")
        self.lab.at(3, flood)
        rec = self.run_exp("kill")
        self.assertEqual(rec["dropped"]["interventions"], 1)
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("1 more not kept", rec["verdict"]["text"])

    def test_a_dropped_refusal_does_not(self):
        run = runs.Run("20260101-000000-abcd", runs.SPECS["kill"], "", {}, 0)
        run.marks["baseline"] = 50.0
        self.clock.t = 10.0
        self.runner.current = run
        for _ in range(100):
            self.runner.intervention("/api/workload", {"rate": 10}, "ok", {})  # answered before the baseline
        self.runner.intervention("/api/ops", {"op": "bad"}, "refused", {"mutated": False}, "bad op")
        self.runner.current = None
        self.assertEqual((run.dropped["interventions"], run.dropped["interventions refused"]), (1, 1))
        self.assertEqual(Runner.add_interventions(run, "measured", "Measured: x.", [])[0], "measured")

    def test_request_begun_before_the_run_is_kept_in_it(self):
        self.script_broker_loss(self.lab)
        x = self.runner.intervention_begin("/api/fault", {"what": "bookie", "n": 1})
        self.lab.at(2, lambda: self.runner.intervention_end(x, "ok", {"message": "done"}))
        rec = self.run_exp("kill")
        got = rec["interventions"][0]
        self.assertTrue(got["began_before_run"])
        self.assertEqual(got["outcome"], "ok")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")


class InterventionHandlerTest(LabHandlerTest):
    def test_intent_is_kept_before_the_request_runs(self):
        seen = []
        runner = self.runner

        def apply(body):
            seen.append([dict(x) for x in runner.current.rec["interventions"]])
            return {"rate": body.get("rate")}
        self.L.LAB.apply = staticmethod(apply)
        self.post("/api/workload", {"rate": 5})
        self.assertEqual([(x["path"], x["outcome"]) for x in seen[0]], [("/api/workload", "pending")])
        self.assertEqual(runner.current.rec["interventions"][0]["outcome"], "ok")
        self.assertEqual(runner.inflight, {})


class FaultEffectTest(Fixture):
    """Defect 17: a fault the helper's read-back said ceased, or could not read, is not judged as
    in effect past its last verified read-back."""

    def setUp(self):
        super().setUp()
        self.lab.auto_checks = False  # only the read-backs each test sets

    def checks_then(self, ok, at_rel, detail):
        lab = self.lab

        def chk(rel, ok_, det):
            # as the ops helper sends it: detail when read, error when the read-back failed
            return lambda: lab.checks.__setitem__("broker-2", {"ok": ok_, "at": self.clock.t, **(
                {"detail": det, "error": None} if ok_ is not None else {"detail": None, "error": det})})
        for rel in (1, 10, 20):
            lab.at(rel, chk(rel, True, "container exited"))
        lab.at(at_rel, chk(at_rel, ok, detail))

    def test_read_back_said_it_ceased(self):
        self.script_broker_loss(self.lab)
        self.checks_then(False, 25, "container running, not exited: the fault no longer holds")
        rec = self.run_exp("kill")
        v = rec["verdict"]
        self.assertIn("read-back of broker-2 said it no longer held", v["text"])
        self.assertIn("judged only from +1.0 to +20.0 s after the injection", v["text"])
        self.assertIn("in place at read-backs at most 10.0 s apart; continuity between them assumed", v["text"])
        self.assertIn("not all observed owned by other brokers", v["text"])  # the takeover at +32 is past the cut
        eff = rec["fault_effect"]
        self.assertEqual((eff["cut"] - eff["requested"][0], eff["bad"]["ok"]), (20.0, False))
        got = {m["name"]: m["value"] for m in v["measurements"]}
        self.assertEqual(got["fault verified in effect (ops helper read-backs)"], "+1.0 to +20.0")
        self.assertLessEqual(rec["measurements"]["during"]["to"] - eff["requested"][0], 20.0)

    def test_unreadable_read_back_also_ends_the_window(self):
        self.script_broker_loss(self.lab)
        self.checks_then(None, 25, "docker inspect timed out")
        text = self.run_exp("kill")["verdict"]["text"]
        self.assertIn("could not be read (docker inspect timed out)", text)

    def test_never_verified_window_is_inconclusive(self):
        self.script_broker_loss(self.lab)
        self.lab.at(1, lambda: self.lab.checks.__setitem__("broker-2", {"ok": False, "at": self.clock.t,
                                                                        "detail": "container running"}))
        rec = self.run_exp("kill")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("exposure was not established", rec["verdict"]["text"])
        self.assertIn("said it no longer held (container running) at +1.0 s after", rec["verdict"]["text"])

    def test_fault_gone_from_the_list_ends_it_unless_it_ends_itself(self):
        from tests.test_runs_round4 import fsample
        s = [fsample(t, {"x": [c for c in (5.0, 15.0) if c <= t - 0.5]} if t < 20 else {}, fat=t - 0.5)
             for t in range(10, 30)]
        eff = runs.fault_effect(s, ["x"], 4, 40, 5)
        self.assertEqual((eff["cut"], eff["bad"]["detail"]), (15.0, "no longer listed by the ops helper"))
        # ending itself: accepted only from the history saying it expired, never from absence alone
        hist = {"ended": [{"label": "x", "since": 1.0, "instance": "i@1.0", "ended": "expired", "ended_at": 19.4}],
                "error": None}
        eff = runs.fault_effect(s, ["x"], 4, 40, 5, ends_itself=True, history=hist)
        self.assertIsNone(eff["bad"])
        self.assertEqual(eff["per_label"]["x"]["ended"], 19.4)
        eff = runs.fault_effect(s, ["x"], 4, 40, 5, ends_itself=True)
        self.assertIn("that it ended on its own timer is not established", eff["bad"]["detail"])
        # a list read before the helper answered the injection says nothing yet
        self.assertIsNone(runs.fault_effect(s, ["x"], 4, 40, 40)["bad"])

    def test_no_read_back_known_is_not_a_failed_one_but_is_not_exposure(self):
        """Round 3 #7: no usable read-back makes the fault's effect inconclusive; the workload's own
        counters are still reported, as such."""
        self.script_broker_loss(self.lab)
        rec = self.run_exp("kill")
        eff = rec["fault_effect"]
        self.assertIsNone(eff["bad"])
        self.assertFalse(eff["covered"])
        v = rec["verdict"]
        self.assertEqual(v["outcome"], "inconclusive")
        self.assertIn("exposure was not established (the ops helper's read-backs did not verify broker-2: no "
                      "read-back found it in place)", v["text"])
        self.assertNotIn("observed owned elsewhere", v["text"])
        got = {m["name"]: m["value"] for m in v["measurements"]}
        self.assertIn("publish acks (requested window, the workload's own behaviour)", got)


class AdminSubReadingTest(Fixture):
    """Round 1 #9: a failed admin sub-reading (its value kept from an older read) is not fresh."""

    def test_failed_partition_count_makes_admin_readings_stale(self):
        self.script_broker_loss(self.lab)
        self.lab.at(1, lambda: self.lab.sub_errors.update(partition_count="timeout"))
        self.lab.after_restore(0, lambda: self.lab.sub_errors.clear())
        rec = self.run_exp("kill")
        self.assertIn("admin API readings were stale", rec["verdict"]["text"])

    def test_and_blocks_the_start(self):
        self.lab.sub_errors["bundle_ranges"] = "timeout"
        rec = self.run_exp("kill")
        self.assertIn("admin sub-readings read", [c["name"] for c in rec["preconditions"] if not c["ok"]])


class OrderCountersTest(Fixture):
    """First-delivery order decides; late repeat deliveries are reported apart."""

    def test_late_repeats_alone_are_not_out_of_order(self):
        self.lab.at(1, lambda: self.lab.traffic.update(ooo=2, dup_reordered=2))
        rec = self.run_exp("order")
        text = rec["verdict"]["text"]
        self.assertIn("none first delivered after a later message", text)
        self.assertIn("repeat deliveries also arrived after a later message", text)
        got = {m["name"]: m["value"] for m in rec["verdict"]["measurements"]}
        self.assertEqual(got["first deliveries after a later message of the same conversation"], 0)
        self.assertGreater(got["repeat deliveries after a later message of the same conversation"], 0)

    def test_unread_order_counters_do_not_say_none(self):
        self.lab.at(1, lambda: self.lab.traffic.update(reordered=None))
        rec = self.run_exp("order")
        self.assertEqual(rec["verdict"]["outcome"], "inconclusive")
        self.assertIn("order counters were not read", rec["verdict"]["text"])

    def test_window_message_counts_are_reported(self):
        self.script_broker_loss(self.lab)
        self.lab.reconcile_report["window"].update(reordered=4, dup_messages=2)
        got = {m["name"]: m["value"] for m in self.run_exp("kill")["verdict"]["measurements"]}
        self.assertEqual(got["out-of-order messages (first delivery)"], 4)
        self.assertEqual(got["messages delivered more than once"], 2)


class BusyInterventionTest(LabHandlerTest):
    """C29: the outcome follows the handler's explicit marks, never the exception's class."""

    def busy_after(self, mark):
        def busy(body):
            mark()
            raise runs.Busy("producer-1 did not acknowledge the pause")
        self.L.LAB.apply = staticmethod(busy)
        with self.assertRaises(runs.Busy) as cm:
            self.post("/api/workload", {"rate": 5})
        return self.runner.current.rec["interventions"][-1]["outcome"], cm.exception.reply["mutated"]

    def test_busy_after_a_pause_is_not_taken_as_refused(self):
        self.assertEqual(self.busy_after(self.L.change_made), ("failed", True))  # producers were paused

    def test_busy_after_the_may_change_mark_is_unknown(self):
        self.assertEqual(self.busy_after(self.L.change_begins), ("failed", None))

    def test_busy_before_anything_changed_is_refused(self):
        self.assertEqual(self.busy_after(lambda: None), ("refused", False))
