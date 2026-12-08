"""The ops helper, audit round 9, ops findings:

6. Kind-specific record invariants are enforced before recovery or cleanup: delay, loss and
   isolate need netem, a partition needs its partition, stop, kill and pause have neither. On
   an inconsistent descriptor cleanup inspects both mechanisms, and the read-back it keeps
   names only the reads that ran.
7. Unresolved cleanup obligations are saved in the state file apart from the faults. They
   leave the open list only by a verified resolution (a read-back of the container) or an
   explicit acknowledgement, and both are kept.
11. Every nested field the views, recovery and restore consume is validated or normalized:
    each accepted record is run through fault_view, faults_view (both modes), recovery,
    a read-back and restore, not only through the validator."""

import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest

from tests.test_ops import P, Lab, Server, ops, wrapper_script

TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


B3, BR1 = f"{P}-bookie-3", f"{P}-broker-1"


def record(kind="pause", name=B3, **kw):
    """A fault as this ops saves it (persistable), for each kind as its injection records it."""
    netem = {"delay": ["delay", "100ms"], "loss": ["loss", "10%"], "isolate": ["loss", "100%"],
             "leftover": ["leftover"]}.get(kind)
    zk1 = ops.peer_label(f"{P}-zookeeper-1")
    part = {"partition": {"groups": ["zookeeper"], "action": "DROP", "names": {zk1: f"{P}-zookeeper-1"},
                          "cut": {zk1: ["192.0.2.14"]}, "skipped": {}, "ips": ["192.0.2.14"]}}.get(kind)
    return {"name": name, "label": ops.peer_label(name), "kind": kind, "seconds": 30, "netem": netem,
            "partition": part, "what": kind, "params": {}, "instance": "abc:1",
            "target": {"id": "id13" + "0" * 8, "started": "t0"}, "commands": [], "commands_dropped": 0,
            "errors": [], "errors_dropped": 0, "phase": "active", "check": None,
            "checks": [{"started_at": 1.0, "at": 1.5, "dur_s": 0.5, "ok": True, "by": "injection", "abandoned": False,
                        "detail": "x", "error": None, "n_commands": 1, "since_prev_s": None}],
            "checks_dropped": 0, "verified": kind, "verified_at": 1.5, "since": 1.0, "until": 31.0, **kw}


def history(**kw):
    return {"label": "bookie-3", "instance": "old:1", "container_id": "id13" + "0" * 8, "kind": "pause",
            "params": {}, "what": "paused", "seconds": 30, "since": 1.0, "until": 31.0, "ended_at": 20.0,
            "ended": "restored", "overdue_s": None, "note": "", "errors": [], "errors_dropped": 0, "commands": [],
            "commands_dropped": 0, "target": {"id": "x", "started": "t0"}, "group": None, "verified": "paused",
            "verified_at": 1.5, "check": None, "checks": [], "checks_dropped": 0,
            "check_gaps": [{"from": 1.0, "to": 2.0, "s": None, "why": "x"}], "removed": False, "replacement": None,
            "restore_readback": None, **kw}


class StateLab(Lab):
    def write(self, data):
        with open(ops.STATE_FILE, "w") as fh:
            fh.write(data if isinstance(data, str) else json.dumps(data))

    def restart(self, finish=True):
        ops.FAULTS.clear()
        ops.HISTORY.clear()
        ops.start()
        if finish:
            ops.finish_startup()

    def tearDown(self):
        for n in os.listdir(TMP.name):
            if ".malformed-" in n or ".unreadable-" in n:
                os.remove(os.path.join(TMP.name, n))
        super().tearDown()

    def strict(self, obj):
        return json.loads(json.dumps(obj, allow_nan=False))


class KindInvariantTest(StateLab):
    """Finding 6."""

    def test_audit_reproduction_delay_without_netem(self):
        # a real (fake) netem delay, its persisted description without netem, restart, expire
        self.inject(kind="delay", delay_ms=100, seconds=30)
        self.assertIn("netem", self.c("bookie-3")["qdisc"])
        saved = self.saved()
        saved["faults"][B3]["netem"] = None
        self.write(saved)
        self.restart()
        self.assertEqual(ops.FAULTS, {})  # was: carried on, and expired as reverted
        self.assertIn("a delay fault without the netem settings of a delay", ops.STORE["load_error"])
        self.assertEqual(list(ops.HISTORY), [])  # nothing claims it was reverted
        # the leftover check inspected both mechanisms and removed the qdisc, read back
        self.assertNotIn("netem", self.c("bookie-3")["qdisc"])
        self.assertTrue(any("removed leftover netem on " + B3 in n for n in ops.STARTUP["notes"]))
        self.assertEqual(ops.STORE["unresolved"], [])
        [r] = ops.STORE["unresolved_resolved"]
        self.assertEqual((r["label"], r["kind"], r["resolved_how"]), ("bookie-3", None, "read back"))
        self.assertIn("no netem at the root of eth0", r["resolution"])
        self.assertIn(f"no {ops.CHAIN} chain", r["resolution"])
        self.assertTrue(any("tc qdisc show dev eth0 && echo @@@ && iptables -S" in " ".join(c["cmd"])
                            if isinstance(c.get("cmd"), list) else "iptables -S" in str(c.get("cmd"))
                            for c in r["commands"]))

    def test_invariants(self):
        bad = {
            "delay without netem": record("delay", netem=None),
            "loss without netem": record("loss", netem=None),
            "isolate without netem": record("isolate", netem=None),
            "delay with a partition": record("delay", partition=record("partition")["partition"]),
            "delay whose netem is a loss": record("delay", netem=["loss", "10%"]),
            "loss whose netem is a delay": record("loss", netem=["delay", "5ms"]),
            "isolate under 100%": record("isolate", netem=["loss", "50%"]),
            "netem with settings ops never asks": record("delay", netem=["delay", "5ms", "rate", "1mbit"]),
            "partition without partition": record("partition", partition=None),
            "partition with netem": record("partition", netem=["delay", "5ms"]),
            "partition without ips": record("partition", partition={"action": "DROP", "groups": ["zookeeper"]}),
            "partition with a bad address": record("partition", partition=dict(record("partition")["partition"],
                                                                                ips=["not-an-ip"])),
            "partition with a bad action": record("partition", partition=dict(record("partition")["partition"],
                                                                               action="ACCEPT")),
            "stop with netem": record("stop", netem=["delay", "5ms"]),
            "kill with a partition": record("kill", partition=record("partition")["partition"]),
            "pause with an empty partition": record("pause", partition={}),
            "leftover with neither": record("leftover", netem=None),
        }
        for why, f in bad.items():
            self.assertTrue(ops.fault_problem(B3, f), why)
        for kind in ("stop", "kill", "pause", "delay", "loss", "isolate", "partition", "leftover"):
            self.assertEqual(ops.fault_problem(B3, record(kind)), "", kind)
        self.assertEqual(ops.fault_problem(B3, record("delay", netem=["delay", "100ms", "10ms"])), "")
        self.assertEqual(ops.fault_problem(B3, record("leftover", netem=None, partition={"leftover": True})), "")

    def test_what_this_ops_saves_for_every_kind_reads_back_valid(self):
        bodies = [{"kind": "stop"}, {"kind": "kill"}, {"kind": "pause"}, {"kind": "delay", "delay_ms": 50, "jitter_ms": 5},
                  {"kind": "loss", "loss_pct": 20}, {"kind": "isolate"},
                  {"kind": "partition", "peers": ["zookeeper"], "action": "REJECT"}]
        for body in bodies:
            self.inject(**body, seconds=30)
            self.assertEqual(ops.fault_problem(B3, self.saved()["faults"][B3]), "", body)
            ops.revert(B3, "restored")

    def test_inconsistent_descriptor_cleanup_inspects_both_and_names_only_reads_run(self):
        # an in-memory descriptor that load would refuse: a delay record without netem
        self.inject(kind="delay", delay_ms=100, seconds=30)
        f = ops.FAULTS[B3]
        f["netem"] = None
        self.d.ran.clear()
        note = ops.revert(B3, "restored")
        self.assertNotIn("netem", self.c("bookie-3")["qdisc"])  # was: left in place, reported reverted
        h = ops.HISTORY[-1]
        self.assertEqual(h["restore_readback"]["detail"], "tc qdisc show: no netem qdisc; iptables -S: no partition rules")
        self.assertIn("inconsistent", note)
        helpers = [a[a.index("--entrypoint") + 1:] for a in self.d.ran if a[1] == "run"]
        self.assertIn(["tc", ops.HELPER_IMAGE, "qdisc", "show", "dev", "eth0"], helpers)
        self.assertIn(["iptables", ops.HELPER_IMAGE, "-S"], helpers)

    def test_consistent_descriptor_names_its_one_read(self):
        self.inject(kind="delay", delay_ms=100, seconds=30)
        self.d.ran.clear()
        ops.revert(B3, "restored")
        self.assertEqual(ops.HISTORY[-1]["restore_readback"]["detail"], "tc qdisc show: no netem qdisc")
        self.assertFalse(any(a[1] == "run" and "iptables" in a for a in self.d.ran))
        self.inject(kind="partition", peers=["zookeeper"], action="DROP", seconds=30)
        ops.revert(B3, "restored")
        self.assertEqual(ops.HISTORY[-1]["restore_readback"]["detail"], "iptables -S: no partition rules")

    def test_process_record_with_netem_is_started_and_both_read(self):
        self.inject(kind="pause", seconds=30)
        self.c("bookie-3")["qdisc"] = "qdisc netem 8001: root refcnt 2 limit 1000 delay 5ms"
        ops.FAULTS[B3]["netem"] = ["delay", "5ms"]  # inconsistent: load refuses it
        ops.revert(B3, "restored")
        self.assertEqual(self.c("bookie-3")["state"], "running")
        self.assertNotIn("netem", self.c("bookie-3")["qdisc"])
        detail = ops.HISTORY[-1]["restore_readback"]["detail"]
        self.assertEqual(detail, "docker inspect: running; tc qdisc show: no netem qdisc; iptables -S: no partition rules")

    def test_read_back_of_a_fault_without_its_container_identity_is_unknown(self):
        self.inject(kind="delay", delay_ms=100, seconds=30)
        ops.FAULTS[B3]["target"]["started"] = None  # an older record: start time not kept
        chk = ops.check(ops.FAULTS[B3])
        self.assertIsNone(chk["ok"])
        self.assertIn("not known", chk["error"])


class ObligationTest(StateLab):
    """Finding 7."""

    def malformed_stop(self):
        cid = self.c("broker-1")["id"]  # the container the fault was put on (round 11: read back by its id)
        self.write({"version": 3, "faults": {BR1: record("stop", name=BR1, seconds="30", target={"id": cid, "started": "t0"})},
                    "history": []})
        self.c("broker-1")["state"] = "exited"
        return cid

    def test_audit_reproduction_two_starts(self):
        cid = self.malformed_stop()
        self.restart()
        [u] = ops.STORE["unresolved"]
        self.assertEqual((u["label"], u["kind"], u["container_id"]), ("broker-1", "stop", cid))
        self.assertIn(f"container {cid[:12]} (recorded as broker-1) shows running", u["cleanup"])
        self.assertEqual(u["last_check"]["detail"], f"docker inspect {cid[:12]} (recorded as broker-1): exited, not running")
        self.assertEqual(self.saved()["unresolved"][0]["id"], u["id"])
        self.restart()  # was: unresolved=[], load_error=None, the obligation gone
        self.assertIsNone(ops.STORE["load_error"])
        [u2] = ops.STORE["unresolved"]
        self.assertEqual((u2["id"], u2["since"], u2["problem"]), (u["id"], u["since"], u["problem"]))
        self.assertTrue(any("unresolved cleanup: broker-1" in e for e in ops.STARTUP["errors"]))
        self.assertEqual(self.c("broker-1")["state"], "exited")  # never started by ops
        with Server() as srv:
            p = subprocess.Popen([sys.executable, "-I", "-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True,
                                 env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
            out, _ = p.communicate(wrapper_script(), timeout=30)
        self.assertIn(f"unresolved cleanup {u['id']}: broker-1", out)
        self.assertIn(f"./crashlab ack {u['id']}", out)
        self.assertEqual(p.returncode, 3, out)

    def test_resolved_only_by_a_read_back_showing_what_it_needs(self):
        cid = self.malformed_stop()
        self.restart()
        [u] = ops.STORE["unresolved"]
        self.c("broker-1")["state"] = "paused"
        self.assertEqual(ops.resolve_obligations("test"), [])
        self.assertIn("paused, not running", ops.STORE["unresolved"][0]["last_check"]["detail"])
        self.c("broker-1")["state"] = "running"  # started by hand
        self.assertEqual(ops.resolve_obligations("test"), [u["id"]])
        self.assertEqual(ops.STORE["unresolved"], [])
        [r] = ops.STORE["unresolved_resolved"]
        self.assertEqual((r["id"], r["resolved_how"], r["resolution"]),
                         (u["id"], "read back", f"docker inspect {cid[:12]} (recorded as broker-1): running"))
        self.restart()
        self.assertEqual(ops.STORE["unresolved"], [])
        self.assertEqual([x["id"] for x in ops.STORE["unresolved_resolved"]], [u["id"]])  # kept in history
        view = ops.faults_view()
        self.assertNotIn("commands", view["store"]["unresolved_resolved"][0])
        self.assertEqual(view["store"]["unresolved_resolved"][0]["n_commands"], 2)  # the recorded id, and the name
        self.assertEqual(len(ops.faults_view(True)["store"]["unresolved_resolved"][0]["commands"]), 2)

    def test_unknown_kind_needs_running_and_clean(self):
        bad = record("pause", name=BR1, netem=["delay", "5ms"], target={"id": self.c("broker-1")["id"], "started": "t0"})
        self.write({"version": 3, "faults": {BR1: bad}, "history": []})  # inconsistent: its kind is not trusted
        self.c("broker-1")["state"] = "exited"
        self.restart()
        [u] = ops.STORE["unresolved"]
        self.assertIsNone(u["kind"])
        self.c("broker-1").update(state="running", ipt=[f"-N {ops.CHAIN}"])
        self.assertEqual(ops.resolve_obligations("test"), [])
        self.assertIn(f"iptables -S: chain {ops.CHAIN} present", ops.STORE["unresolved"][0]["last_check"]["detail"])
        self.c("broker-1")["ipt"] = []
        self.assertEqual(ops.resolve_obligations("test"), [u["id"]])

    def test_network_kind_resolved_by_no_namespace(self):
        f = record("delay", name=BR1, seconds="x", target={"id": self.c("broker-1")["id"], "started": "t0"})
        # malformed, but its kind agrees with what it records
        self.write({"version": 3, "faults": {BR1: f}, "history": []})
        self.c("broker-1")["state"] = "exited"  # the fake reports no process and no sandbox
        self.restart()
        self.assertEqual(ops.STORE["unresolved"], [])
        [r] = ops.STORE["unresolved_resolved"]
        self.assertEqual(r["kind"], "delay")
        self.assertIn("no namespace to hold netem or partition rules", r["resolution"])

    def test_inconsistent_kind_is_not_trusted(self):
        u = ops.unresolved_entry(BR1, "x", record("pause", name=BR1, netem=["delay", "5ms"]))
        self.assertIsNone(u["kind"])

    def test_unreadable_read_back_leaves_it_open(self):
        self.malformed_stop()
        self.restart()
        self.d.down = True
        self.assertEqual(ops.resolve_obligations("test"), [])
        last = ops.STORE["unresolved"][0]["last_check"]
        self.assertIsNone(last["ok"])
        self.assertIn("not read back", last["detail"])

    def test_acknowledge_endpoint(self):
        self.malformed_stop()
        self.restart()
        [u] = ops.STORE["unresolved"]
        with Server() as srv:
            code, got = srv.post("/unresolved/ack", {"id": "u-nope"})
            self.assertEqual(code, 400)
            self.assertIs(got["mutated"], False)
            code, got = srv.post("/unresolved/ack", {"id": u["id"], "note": "broker-1 scaled away\x07 on purpose"})
            self.assertEqual(code, 200, got)
            self.assertIs(got["acknowledged"], True)
            code, again = srv.post("/unresolved/ack", {"id": u["id"]})
            self.assertEqual((code, again["acknowledged"]), (200, False))
        self.assertEqual(ops.STORE["unresolved"], [])
        [r] = ops.STORE["unresolved_resolved"]
        self.assertEqual((r["resolved_how"], r["note"], r["commands"]), ("acknowledged", "broker-1 scaled away on purpose", []))
        self.assertIn("no read-back showed it resolved", r["resolution"])
        self.assertEqual(self.c("broker-1")["state"], "exited")  # nothing done to it
        self.restart()
        self.assertEqual(ops.STORE["unresolved"], [])
        self.assertEqual([x["resolved_how"] for x in ops.STORE["unresolved_resolved"]], ["acknowledged"])

    def test_acknowledge_is_undone_when_it_cannot_be_saved(self):
        self.malformed_stop()
        self.restart()
        [u] = ops.STORE["unresolved"]
        real = ops.STATE_FILE
        ops.STATE_FILE = os.path.join(TMP.name, "missing-dir", "x", "\0bad")
        try:
            with self.assertRaises(RuntimeError):
                ops.acknowledge({"id": u["id"]}, [])
        finally:
            ops.STATE_FILE = real
        self.assertEqual([x["id"] for x in ops.STORE["unresolved"]], [u["id"]])
        self.assertEqual(ops.STORE["unresolved_resolved"], [])

    def test_wrapper_ack(self):
        self.malformed_stop()
        self.restart()
        [u] = ops.STORE["unresolved"]
        with Server() as srv:
            p = subprocess.Popen([sys.executable, "-I", "-", "ack", u["id"], "known"], stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                 env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
            out, _ = p.communicate(wrapper_script(), timeout=30)
        self.assertEqual(p.returncode, 0, out)
        self.assertIn("acknowledged", out)
        self.assertEqual(ops.STORE["unresolved"], [])

    def test_unreadable_file_keeps_its_saved_obligations(self):
        self.malformed_stop()
        self.restart()
        [u] = ops.STORE["unresolved"]
        saved = self.saved()
        saved["version"] = 99
        self.write(saved)
        self.restart()
        self.assertIn("newer than this ops reads", ops.STORE["load_error"])
        self.assertIn(u["id"], [x["id"] for x in ops.STORE["unresolved"]])

    def test_malformed_saved_obligation_stays_open(self):
        self.write({"version": 4, "faults": {}, "history": [],
                    "unresolved": [{"id": "u-1", "name": BR1, "label": "broker-1", "problem": 5}, "junk"],
                    "unresolved_resolved": [{"id": "u-2"}]})
        self.c("broker-1")["state"] = "exited"
        self.restart()
        self.assertIn("3 saved unresolved cleanup record(s)", ops.STORE["load_error"])
        names = sorted(str(u["name"]) for u in ops.STORE["unresolved"])
        self.assertEqual(names, ["None", BR1])
        self.assertTrue(all("saved is malformed" in u["problem"] for u in ops.STORE["unresolved"]))
        self.assertEqual(ops.STORE["unresolved_resolved_dropped"], 1)
        self.strict(ops.faults_view())

    def test_unresolved_list_not_a_list(self):
        self.write({"version": 4, "faults": {}, "history": [], "unresolved": {"a": 1}})
        self.restart()
        [u] = ops.STORE["unresolved"]
        self.assertIsNone(u["name"])
        self.assertIn("names no container", u["cleanup"])
        self.assertEqual(ops.resolve_obligations("test"), [])  # only an acknowledgement clears it

    def test_resolved_list_is_bounded_and_counted(self):
        for i in range(ops.OBLIGATIONS_KEPT + 3):
            ops.keep_resolved({"id": f"u-{i}"})
        self.assertEqual(len(ops.STORE["unresolved_resolved"]), ops.OBLIGATIONS_KEPT)
        self.assertEqual(ops.STORE["unresolved_resolved_dropped"], 3)

    def test_periodic_read_back_is_paced(self):
        self.malformed_stop()
        self.restart()
        started = []
        real = ops.threading.Thread
        ops.threading.Thread = lambda target, **kw: started.append(target) or real(target=lambda: None)
        try:
            self.assertTrue(ops.obligations_tick(ops.mono()))
            self.assertFalse(ops.obligations_tick(ops.mono()))  # one at a time
            ops.RESOLVING.update(busy=False, last_m=ops.mono())
            self.assertFalse(ops.obligations_tick(ops.mono()))  # not before OBLIGATION_EVERY
            self.assertTrue(ops.obligations_tick(ops.mono() + ops.OBLIGATION_EVERY))
        finally:
            ops.threading.Thread = real
        self.c("broker-1")["state"] = "running"
        ops.RESOLVING["busy"] = False
        started[-1]()
        self.assertEqual(ops.STORE["unresolved"], [])
        self.assertFalse(ops.RESOLVING["busy"])


# values every field is tried with: absent, null and each wrong-but-JSON shape
VALUES = ["<absent>", None, "", "x", 0, -1, 1.5, True, [], {}, [{}], [None], {"at": "x"}]


class AcceptedRecordsTest(StateLab):
    """Finding 11: every record a validator accepts works through every consumer."""

    def setUp(self):
        super().setUp()
        self.c("bookie-3")["qdisc"] = "qdisc netem 8001: root refcnt 2 limit 1000 delay 100ms"

    def consume_fault(self, f, what):
        ops.FAULTS.clear()
        ops.HISTORY.clear()
        ops.STORE.update(load_error=None, unresolved=[])
        self.write({"version": 4, "faults": {B3: f}, "history": []})
        ops.load()
        ops.recover(1e9, ops.mono())
        if B3 not in ops.FAULTS:
            return  # it failed to recover: an obligation, which test_obligations_views covers
        now_m = ops.mono()
        self.strict(ops.fault_view(ops.FAULTS[B3], now_m))
        self.strict(ops.fault_view(ops.FAULTS[B3], now_m, True))
        self.strict(ops.faults_view())
        self.strict(ops.faults_view(True))
        ops.FAULTS[B3]["phase"] = "active"
        ops.check_one(B3)
        self.strict(ops.faults_view())
        try:
            ops.restore({"what": "bookie", "n": 3}, [])
        except (RuntimeError, ValueError, subprocess.TimeoutExpired):
            pass  # a refusal or a failed revert is an answer; anything else is a crash
        self.strict(ops.faults_view(True))
        if ops.HISTORY:
            self.assertEqual(ops.history_problem(self.strict(ops.HISTORY[-1])), "", what)

    def test_audit_reproductions(self):
        f = record(checks=[{}], checks_dropped=1)
        self.assertIn("checks[0] has no completion time", ops.fault_problem(B3, f))  # was: accepted, KeyError 'at'
        h = history()
        del h["commands"]
        self.assertEqual(ops.history_problem(h), "")
        self.write({"version": 4, "faults": {}, "history": [h]})
        ops.load()
        v = self.strict(ops.faults_view())  # was: KeyError 'commands'
        self.assertIsNone(v["history"][0]["n_commands"])  # not recorded: unknown, never 0
        self.assertIsNone(self.strict(ops.faults_view(True))["history"][0]["commands"])

    def test_every_accepted_fault_shape_works_through_every_consumer(self):
        accepted = 0
        for kind in ("pause", "delay", "partition", "leftover"):
            base = record(kind)
            fields = sorted(set(base) | {"error", "fails", "next_try", "recovered_at", "group", "removed", "replacement",
                                         "restore_readback", "verified"})
            for field in fields:
                for v in VALUES:
                    f = copy.deepcopy(base)
                    if v == "<absent>":
                        f.pop(field, None)
                    else:
                        f[field] = copy.deepcopy(v)
                    if ops.fault_problem(B3, f):
                        continue
                    accepted += 1
                    with self.subTest(kind=kind, field=field, value=v):
                        self.consume_fault(f, f"{kind}.{field}={v!r}")
            for sub, nested in (("checks", "at"), ("checks", "ok"), ("checks", "since_prev_s"), ("target", "started"),
                                ("target", "id"), ("partition", "skipped"), ("partition", "groups")):
                for v in VALUES:
                    f = copy.deepcopy(base)
                    holder = f[sub][0] if sub == "checks" else f[sub]
                    if not isinstance(holder, dict):
                        continue
                    if v == "<absent>":
                        holder.pop(nested, None)
                    else:
                        holder[nested] = copy.deepcopy(v)
                    if ops.fault_problem(B3, f):
                        continue
                    accepted += 1
                    with self.subTest(kind=kind, field=f"{sub}.{nested}", value=v):
                        self.consume_fault(f, f"{kind}.{sub}.{nested}={v!r}")
        self.assertGreater(accepted, 100)

    def test_every_accepted_history_shape_works_through_every_consumer(self):
        base, accepted = history(), 0
        for field in sorted(base):
            for v in VALUES:
                h = copy.deepcopy(base)
                if v == "<absent>":
                    h.pop(field, None)
                else:
                    h[field] = copy.deepcopy(v)
                if ops.history_problem(h):
                    continue
                accepted += 1
                with self.subTest(field=field, value=v):
                    ops.HISTORY.clear()
                    ops.FAULTS.clear()
                    self.write({"version": 4, "faults": {}, "history": [h]})
                    ops.load()
                    self.assertEqual(len(ops.HISTORY), 1)
                    self.strict(ops.faults_view())
                    self.strict(ops.faults_view(True))
                    if isinstance(h.get("instance"), str):  # restore-by-instance of an ended fault
                        try:
                            got = ops.restore({"what": "bookie", "n": 3, "instance": h["instance"]}, [])
                            self.strict(got)
                        except (ops.Conflict, ValueError):
                            pass
        self.assertGreater(accepted, 30)

    def test_obligations_views(self):
        base = ops.unresolved_entry(BR1, "x", record("stop", name=BR1))
        accepted = 0
        for field in sorted(base):
            for v in VALUES:
                u = copy.deepcopy(base)
                if v == "<absent>":
                    u.pop(field, None)
                else:
                    u[field] = copy.deepcopy(v)
                if ops.obligation_problem(u):
                    continue
                accepted += 1
                with self.subTest(field=field, value=v):
                    self.write({"version": 4, "faults": {}, "history": [], "unresolved": [u]})
                    ops.load()
                    self.assertEqual(len(ops.STORE["unresolved"]), 1)
                    self.strict(ops.faults_view())
                    self.strict(ops.faults_view(True))
                    ops.resolve_obligations("test")
                    for x in list(ops.STORE["unresolved"]):
                        ops.acknowledge({"id": x["id"]}, [])
                    self.strict(ops.faults_view(True))
        self.assertGreater(accepted, 10)

    def test_normalized_nulls_do_not_break_bookkeeping(self):
        f = record("pause", errors=None, checks=None, checks_dropped=None, commands_dropped=None, errors_dropped=None,
                   fails=None, since=5.0, until=1.0)  # a past end: reverted at once, noting why
        self.c("bookie-3")["state"] = "paused"
        f["target"]["id"] = self.c("bookie-3")["id"]
        self.write({"version": 4, "faults": {B3: f}, "history": []})
        ops.load()
        ops.recover(1e9, ops.mono())
        self.assertIn(B3, ops.FAULTS)
        ops.revert(B3, "expired")
        self.assertEqual(self.c("bookie-3")["state"], "running")
        self.strict(ops.faults_view(True))


if __name__ == "__main__":
    unittest.main()
