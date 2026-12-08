"""The ops helper: fault validation, and inject, check, revert and restart recovery against a
fake Docker that keeps container state, qdiscs and rules:  python3 -m unittest discover"""

import importlib.util
import json
import os
import pathlib
import subprocess
import tempfile
import threading
import time
import unittest

spec = importlib.util.spec_from_file_location("ops", pathlib.Path(__file__).parent.parent / "ops" / "ops.py")
ops = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ops)


class FaultPlanTest(unittest.TestCase):
    def plan(self, **kw):
        return ops.fault_plan({"what": "bookie", "n": 2, "kind": "pause", "seconds": 30, **kw})

    def test_names_come_from_validated_parts(self):
        p = self.plan()
        self.assertEqual((p["name"], p["label"]), ("pulsar-crashlab-bookie-2", "bookie-2"))
        self.assertEqual(ops.fault_plan({"what": "zookeeper", "n": 3, "kind": "kill", "seconds": 5})["label"], "zk3")
        self.assertEqual(ops.fault_plan({"what": "proxy", "kind": "isolate", "seconds": 5})["name"],
                         "pulsar-crashlab-proxy-1")
        for bad in ({"what": "lab"}, {"what": "ops"}, {"n": 9}, {"n": 0}, {"n": "1; rm -rf /"}):
            with self.assertRaises((ValueError, TypeError)):
                self.plan(**bad)

    def test_every_fault_has_a_bounded_timer(self):
        for secs in (0, 4, 301, -1):
            with self.assertRaises(ValueError):
                self.plan(seconds=secs)
        self.assertEqual(self.plan(seconds=300)["seconds"], 300)

    def test_network_faults(self):
        self.assertEqual(self.plan(kind="delay", delay_ms=200)["netem"], ["delay", "200ms"])
        self.assertEqual(self.plan(kind="loss", loss_pct=20)["netem"], ["loss", "20%"])
        self.assertEqual(self.plan(kind="isolate")["netem"], ["loss", "100%"])
        for bad in ({"kind": "delay", "delay_ms": 0}, {"kind": "delay", "delay_ms": 6000},
                    {"kind": "loss", "loss_pct": 100}, {"kind": "loss"}, {"kind": "reboot"}):
            with self.assertRaises(ValueError):
                self.plan(**bad)
        self.assertIsNone(self.plan(kind="kill")["netem"])


class JitterTest(unittest.TestCase):
    def plan(self, **kw):
        return ops.fault_plan({"what": "broker", "n": 1, "kind": "delay", "seconds": 10, "delay_ms": 100, **kw})

    def test_jitter_is_optional_and_bounded_by_the_delay(self):
        self.assertEqual(self.plan()["netem"], ["delay", "100ms"])
        p = self.plan(jitter_ms=30)
        self.assertEqual(p["netem"], ["delay", "100ms", "30ms"])
        self.assertEqual(p["params"], {"delay_ms": 100, "jitter_ms": 30})
        self.assertIn("can reorder", p["what"])
        for bad in (-1, 101):
            with self.assertRaises(ValueError):
                self.plan(jitter_ms=bad)


class PartitionPlanTest(unittest.TestCase):
    NAMES = ["pulsar-crashlab-zookeeper-1", "pulsar-crashlab-zookeeper-2", "pulsar-crashlab-zookeeper-3", "pulsar-crashlab-bookie-1",
             "pulsar-crashlab-bookie-2", "pulsar-crashlab-broker-1", "pulsar-crashlab-broker-2", "pulsar-crashlab-proxy-1",
             "pulsar-crashlab-lab-1", "pulsar-crashlab-ops-1", "pulsar-crashlab-pulsar-init-1", "other-broker-1"]

    def plan(self, **kw):
        return ops.fault_plan({"what": "broker", "n": 2, "kind": "partition", "seconds": 15,
                               "peers": ["zookeeper"], "action": "REJECT", **kw})

    def test_validation(self):
        p = self.plan()
        self.assertEqual(p["partition"], {"groups": ["zookeeper"], "action": "REJECT"})
        self.assertEqual(p["params"], {"peers": ["zookeeper"], "action": "REJECT"})
        self.assertIsNone(p["netem"])
        self.assertEqual(self.plan(peers=["all"])["partition"]["groups"],
                         ["zookeeper", "bookies", "brokers", "proxy", "clients"])
        self.assertEqual(self.plan(peers=["clients", "bookies", "bookies"])["partition"]["groups"],
                         ["bookies", "clients"])
        for bad in ({"peers": []}, {"peers": "zookeeper"}, {"peers": ["all", "proxy"]}, {"peers": ["ops"]},
                    {"peers": [1]}, {"action": "drop"}, {"action": None}, {"seconds": 400}):
            with self.assertRaises(ValueError):
                self.plan(**bad)

    def test_peer_sets(self):
        names = lambda groups, t="pulsar-crashlab-broker-2": ops.peer_names(groups, t, self.NAMES)  # noqa: E731
        self.assertEqual(names(["zookeeper"]), self.NAMES[:3])
        self.assertEqual(names(["brokers"]), ["pulsar-crashlab-broker-1"])  # the other brokers only
        self.assertEqual(names(["zookeeper"], "pulsar-crashlab-zookeeper-2"),
                         ["pulsar-crashlab-zookeeper-1", "pulsar-crashlab-zookeeper-3"])
        everyone = names(list(ops.PEER_GROUPS))
        self.assertNotIn("pulsar-crashlab-ops-1", everyone)
        self.assertNotIn("pulsar-crashlab-pulsar-init-1", everyone)
        self.assertNotIn("other-broker-1", everyone)
        self.assertIn("pulsar-crashlab-lab-1", everyone)
        self.assertEqual(len(everyone), 8)
        self.assertEqual([ops.peer_label(n) for n in everyone[:1] + ["pulsar-crashlab-lab-1", "pulsar-crashlab-zookeeper-3"]],
                         ["bookie-1", "clients", "zk3"])

    def test_peer_addresses_from_inspect(self):
        def c(name, st, *ips):
            return {"Name": "/" + name, "State": {"Status": st},
                    "NetworkSettings": {"Networks": {f"n{i}": {"IPAddress": ip} for i, ip in enumerate(ips)}}}
        got = ops.peer_addrs([c("a", "running", "192.0.2.3"), c("b", "exited", ""), c("d", "running", "192.0.2.9", "192.0.2.4")])
        self.assertEqual(got, {"a": {"state": "running", "ips": ["192.0.2.3"]}, "b": {"state": "exited", "ips": []},
                               "d": {"state": "running", "ips": ["192.0.2.4", "192.0.2.9"]}})
        with self.assertRaises(ValueError):
            ops.peer_addrs([c("e", "running", "192.0.2.1 -j ACCEPT")])

    def test_reject_rules_cut_both_ways_with_tcp_reset(self):
        jumps, rules = ops.partition_rules(["192.0.2.5", "192.0.2.6"], "REJECT")
        self.assertEqual(jumps, ["-A INPUT -j LAB-PARTITION", "-A OUTPUT -j LAB-PARTITION"])
        self.assertEqual(rules[0], "-A LAB-PARTITION -p tcp -m tcp --tcp-flags RST RST -j RETURN")
        self.assertIn("-A LAB-PARTITION -s 192.0.2.5/32 -p tcp -j REJECT --reject-with tcp-reset", rules)
        self.assertIn("-A LAB-PARTITION -d 192.0.2.5/32 -p tcp -j REJECT --reject-with tcp-reset", rules)
        self.assertIn("-A LAB-PARTITION -d 192.0.2.6/32 -j REJECT --reject-with icmp-port-unreachable", rules)
        self.assertEqual(len(rules), 1 + 2 * 2 * 2)
        self.assertTrue(all(r.startswith("-A LAB-PARTITION ") for r in rules))

    def test_drop_rules(self):
        _, rules = ops.partition_rules(["192.0.2.5"], "DROP")
        self.assertEqual(rules, ["-A LAB-PARTITION -s 192.0.2.5/32 -j DROP", "-A LAB-PARTITION -d 192.0.2.5/32 -j DROP"])
        with self.assertRaises(ValueError):
            ops.partition_rules(["192.0.2.5/0"], "DROP")

    def test_restore_input_and_readback(self):
        jumps, rules = ops.partition_rules(["192.0.2.5"], "DROP")
        text = ops.restore_input(jumps, rules)
        self.assertEqual(text.splitlines(), ["*filter", ":LAB-PARTITION - [0:0]", *rules,
                                             "-I INPUT 1 -j LAB-PARTITION", "-I OUTPUT 1 -j LAB-PARTITION", "COMMIT"])
        shown = "\n".join(["-P INPUT ACCEPT", "-N LAB-PARTITION", *jumps, *rules[:1]])
        self.assertIn("missing", ops.partition_mismatch(jumps, rules, shown)[0])
        self.assertEqual(ops.partition_mismatch(jumps, rules, shown + "\n" + rules[1].replace(" ", "  ")), [])
        self.assertTrue(ops.chain_present(shown))
        self.assertTrue(ops.chain_present("-A OUTPUT -j LAB-PARTITION"))
        self.assertFalse(ops.chain_present("-P INPUT ACCEPT\n-P OUTPUT ACCEPT\n-N OTHER-CHAIN"))

    def test_label_says_what_is_cut(self):
        s = ops.partition_what("broker-2", {"zk1": ["192.0.2.2"], "zk2": ["192.0.2.3"]}, {"zk3": "exited"}, "REJECT")
        self.assertTrue(s.startswith("partition rules between broker-2 and zk1, zk2: REJECT rules installed"))
        self.assertIn("zk1 192.0.2.2", s)
        self.assertIn("No rules for these, not running at start: zk3 (exited)", s)
        self.assertIn("DROP rules installed", ops.partition_what("bookie-1", {"proxy-1": ["192.0.2.4"]}, {}, "DROP"))


class HistoryTest(unittest.TestCase):
    def fault(self, label="bookie-2"):
        return {"label": label, "kind": "loss", "params": {"loss_pct": 5}, "what": "x", "seconds": 10,
                "since": 100.0, "until": 110.0, "deadline_m": 110.0,
                "commands": [{"cmd": ["tc"], "rc": 0, "out": "", "t": 100.0}],
                "errors": ["revert attempt 1: boom"], "netem": ["loss", "5%"], "partition": None}

    def test_entry(self):
        h = ops.history_entry(self.fault(), "expired", 111.0, 111.0, "note")
        self.assertEqual({k: h[k] for k in ("label", "kind", "params", "since", "ended_at", "ended", "errors", "note")},
                         {"label": "bookie-2", "kind": "loss", "params": {"loss_pct": 5}, "since": 100.0,
                          "ended_at": 111.0, "ended": "expired", "errors": ["revert attempt 1: boom"], "note": "note"})
        self.assertEqual(len(h["commands"]), 1)

    def test_due_waits_out_a_failed_revert(self):
        faults = {"a": {"deadline_m": 5}, "b": {"deadline_m": 50}, "c": {"deadline_m": 5, "next_try_m": 20}}
        self.assertEqual(ops.due(faults, 10), ["a"])
        self.assertEqual(ops.due(faults, 60), ["a", "b", "c"])

    def test_revert_failure_keeps_the_fault_and_success_moves_it_to_history(self):
        f = self.fault() | {"name": "pulsar-crashlab-bookie-2"}
        tries = []

        def undo(fault, log):
            tries.append(1)
            log.append({"cmd": ["tc", "del"], "rc": 1, "out": "nope", "t": 0})
            if len(tries) <= ops.REVERT_TRIES:
                raise RuntimeError("nope")
            return ""
        real_undo, real_sleep = ops.undo, ops.time.sleep
        ops.undo, ops.time.sleep = undo, lambda s: None
        ops.HISTORY.clear()
        try:
            ops.FAULTS["pulsar-crashlab-bookie-2"] = f
            with self.assertRaises(RuntimeError):
                ops.revert("pulsar-crashlab-bookie-2", "expired")
            self.assertIn("pulsar-crashlab-bookie-2", ops.FAULTS)
            self.assertIn("could not revert", f["error"])
            self.assertGreater(f["next_try"], 0)
            view = ops.fault_view(f, 0)
            self.assertEqual((view["next_try"], view["fails"]), (f["next_try"], 1))  # the UI shows the retry
            self.assertEqual(len(f["commands"]), 1 + ops.REVERT_TRIES)
            self.assertEqual(len(ops.HISTORY), 0)
            log = []
            ops.revert("pulsar-crashlab-bookie-2", "restored", log)
            self.assertNotIn("pulsar-crashlab-bookie-2", ops.FAULTS)
            self.assertEqual(len(log), 1)
            h = ops.HISTORY[-1]
            self.assertEqual(h["ended"], "restored")
            self.assertEqual(len(h["errors"]), 1 + ops.REVERT_TRIES)
            view = ops.faults_view()
            self.assertEqual(view["history"][-1]["n_commands"], 2 + ops.REVERT_TRIES)
            self.assertNotIn("commands", view["history"][-1])
            self.assertIn("commands", ops.faults_view(commands=True)["history"][-1])
            self.assertEqual(set(view) >= {"faults", "history", "kinds", "max_seconds"}, True)
        finally:
            ops.undo, ops.time.sleep = real_undo, real_sleep
            ops.FAULTS.clear()
            ops.HISTORY.clear()

    def test_restore_all_reports_per_fault(self):
        def undo(fault, log):
            log.append({"cmd": ["x", fault["label"]], "rc": 0, "out": "", "t": 0})
            if fault["label"] == "bad":
                raise RuntimeError("still there")
            return ""
        real_undo, real_sleep = ops.undo, ops.time.sleep
        ops.undo, ops.time.sleep = undo, lambda s: None
        try:
            self.assertEqual(ops.restore({"all": True}, []), {"message": "nothing to restore", "results": []})
            ops.FAULTS.update({"a": self.fault("good") | {"name": "a"}, "b": self.fault("bad") | {"name": "b"}})
            log = []
            with self.assertRaises(ops.OpsError) as cm:
                ops.restore({"all": True}, log)
            res = {r["label"]: r for r in cm.exception.extra["results"]}
            self.assertTrue(res["good"]["ok"])
            self.assertFalse(res["bad"]["ok"])
            self.assertIn("still there", res["bad"]["error"])
            self.assertEqual(len(res["bad"]["commands"]), ops.REVERT_TRIES)
            self.assertEqual(len(log), 1 + ops.REVERT_TRIES)
            self.assertEqual(list(ops.FAULTS), ["b"])
            self.assertEqual(ops.HISTORY[-1]["label"], "good")
        finally:
            ops.undo, ops.time.sleep = real_undo, real_sleep
            ops.FAULTS.clear()
            ops.HISTORY.clear()

    def test_history_keeps_the_last_200(self):
        ops.HISTORY.clear()
        for i in range(250):
            ops.HISTORY.append(ops.history_entry(self.fault(f"f{i}"), "expired", i, i))
        self.assertEqual(len(ops.HISTORY), 200)
        self.assertEqual(ops.HISTORY[0]["label"], "f50")
        ops.HISTORY.clear()




P = "pulsar-crashlab"
TMP = tempfile.TemporaryDirectory()


def setUpModule():
    ops.STATE_FILE = ops.STORE["path"] = os.path.join(TMP.name, "faults.json")


def tearDownModule():
    TMP.cleanup()


class FakeDocker:
    """Answers the docker commands ops runs from a model of the lab's containers: their state,
    start time, root qdisc and iptables rules (lost with the network namespace on a stop).
    stuck: names a verb reports success on without changing; down: the daemon does not answer."""

    MUTATING = ("stop", "kill", "pause", "unpause", "start", "run", "compose")

    def __init__(self, *names):
        self.c, self.ran, self.stuck, self.down = {}, [], set(), False
        self.helpers = {}  # helper container name -> {state, run}: ones left behind (a run that hung)
        self.hang = None  # a helper entrypoint whose `docker run` times out, leaving its container running
        self.rm_fails = False  # docker rm -f reports success but the container stays
        self.netem_shown = None  # what tc shows instead of what was asked
        self.on_mutate = None  # called with the argv before a mutating command
        for i, n in enumerate(names):
            self.add(n, f"192.0.2.{10 + i}")

    def add(self, name, ip, state="running", image="sha256:aaa"):
        self.made = getattr(self, "made", 0) + 1  # ids never repeat, as Docker's do not
        self.c[name] = {"name": name, "id": f"id{self.made}{name[-1]}" + "0" * 8, "state": state, "started": "t0",
                        "ip": ip, "qdisc": "qdisc noqueue 0: root refcnt 2", "ipt": [], "image": image}

    def find(self, ref):
        return next((c for c in self.c.values() if ref in (c["name"], c["id"])), None)

    def done(self, rc=0, out="", err=""):
        return subprocess.CompletedProcess([], rc, out, err)

    def fresh_netns(self, c):
        c["qdisc"], c["ipt"] = "qdisc noqueue 0: root refcnt 2", []

    def __call__(self, args, input=None, capture_output=True, text=True, timeout=None, env=None):
        self.ran.append(list(args))
        if self.down:
            return self.done(1, "", "Cannot connect to the Docker daemon at unix:///var/run/docker.sock")
        verb = args[1]
        if verb in self.MUTATING and self.on_mutate:
            self.on_mutate(args)
        if verb == "inspect":
            return self.inspect(args[2:])
        if verb == "ps" and f"label={ops.HELPER_LABEL}={P}" in args:
            return self.done(0, "".join(f"{n} {h['state']} {h['run']}\n" for n, h in self.helpers.items()))
        if verb == "rm":
            if not self.rm_fails:
                self.helpers.pop(args[-1], None)
            return self.done()
        if verb == "ps":
            show_all = "-a" in args
            rows = [c for c in self.c.values() if show_all or c["state"] in ("running", "paused")]
            fmt = args[args.index("--format") + 1]
            return self.done(0, "".join(fmt.replace("{{.ID}}", c["id"]).replace("{{.Names}}", c["name"])
                                        .replace("{{.State}}", c["state"]) + "\n" for c in rows))
        if verb in ("stop", "kill", "pause", "unpause", "start"):
            for ref in [a for a in args[2:] if a not in ("-t",) and not a.isdigit()]:
                c = self.find(ref)
                if c is None:
                    return self.done(1, "", f"Error response from daemon: No such container: {ref}")
                if c["name"] in self.stuck:
                    continue
                if verb in ("stop", "kill"):
                    c["state"] = "exited"
                    self.fresh_netns(c)
                elif verb == "start" and c["state"] != "running":
                    c["state"], c["started"] = "running", c["started"] + "+"
                else:
                    c["state"] = {"pause": "paused", "unpause": "running"}.get(verb, c["state"])
            return self.done()
        if verb == "run":
            return self.helper(args, input)
        if verb == "compose":
            return self.compose(args, env or {})
        if verb == "image":
            return self.done(0, '["apachepulsar/pulsar@sha256:fff"]')
        if verb == "exec":
            return self.done(0, "pulsar-broker-4.0.14.jar\n")
        if verb == "version":
            return self.done(0, "27.0.0\n")
        if verb == "logs":  # a stopped container's last lines (versions_view)
            return self.done(0, "starting\nClosed component bookie-server in shutdown hook successfully. Exiting.\n")
        raise AssertionError(f"unexpected command {args}")

    def inspect(self, rest):
        if rest[0] == "-f":
            fmt, refs = rest[1], rest[2:]
            if fmt == ops.INSPECT_FMT and refs[0] in self.helpers:
                return self.done(0, f"idh {self.helpers[refs[0]]['state']} t0 7 /var/run/docker/netns/h\n")
            found = [self.find(r) for r in refs]
            if None in found:
                return self.done(1, "", f"error: no such object: {refs[found.index(None)]}")
            if fmt == ops.INSPECT_FMT:
                c = found[0]
                live = c["state"] in ("running", "paused")
                return self.done(0, f"{c['id']} {c['state']} {c['started']} {100 if live else 0} "
                                    f"{'/var/run/docker/netns/x' if live else ''}\n")
            if fmt == "{{.Config.Image}} {{.Image}}":
                return self.done(0, "".join(f"apachepulsar/pulsar:4.0.14 {c['image']}\n" for c in found))
            if fmt == "{{.Name}} {{.Image}}":
                return self.done(0, "".join(f"/{c['name']} {c['image']}\n" for c in found))
            if fmt == ops.CREATED_FMT:
                return self.done(0, "".join(f"{c['id']} /{c['name']} {c['image']} {c['state']}\n" for c in found))
            raise AssertionError(fmt)
        found = [self.find(r) for r in rest]
        return self.done(0, json.dumps([{
            "Name": "/" + c["name"], "Id": c["id"], "Image": c["image"],
            "State": {"Status": c["state"], "StartedAt": c["started"]},
            "Config": {"Image": "apachepulsar/pulsar:4.0.14", "Labels": {"com.docker.compose.service": "x"}},
            "NetworkSettings": {"Networks": {"d": {"IPAddress": c["ip"] if c["state"] == "running" else ""}}}}
            for c in found if c]))

    def helper(self, args, stdin):
        ref = args[args.index("--network") + 1].removeprefix("container:")
        entry = args[args.index("--entrypoint") + 1]
        if entry == self.hang:
            run = next(a for a in args if a.startswith(ops.RUN_LABEL + "=")).split("=", 1)[1]
            self.helpers[args[args.index("--name") + 1]] = {"state": "running", "run": run}
            raise subprocess.TimeoutExpired(args, 60)
        rest = args[args.index("--entrypoint") + 3:]
        c = self.find(ref)
        if c is None or c["state"] not in ("running", "paused"):
            return self.done(125, "", "cannot join network namespace of a non running container")
        ipt = "\n".join(["-P INPUT ACCEPT", "-P OUTPUT ACCEPT", *c["ipt"]]) + "\n"
        if entry == "tc" and rest[1] == "replace":
            c["qdisc"] = self.netem_shown or "qdisc netem 8001: root refcnt 2 limit 1000 " + " ".join(rest[6:])
            return self.done()
        if entry == "tc" and rest[1] == "show":
            return self.done(0, c["qdisc"] + " seed 42\n")
        if entry == "tc" and rest[1] == "del":
            if "netem" not in c["qdisc"]:
                return self.done(2, "", "Error: Cannot delete qdisc with handle of zero.")
            c["qdisc"] = "qdisc noqueue 0: root refcnt 2"
            return self.done()
        if entry == "iptables":
            return self.done(0, ipt)
        if entry == "iptables-restore":
            lines = [x for x in stdin.splitlines() if x.startswith(("-A", "-I"))]
            c["ipt"] = [f"-N {ops.CHAIN}"] + [" ".join(x.replace("-I INPUT 1", "-A INPUT")
                                                        .replace("-I OUTPUT 1", "-A OUTPUT").split()) for x in lines]
            return self.done()
        if entry == "sh" and rest[1] == ops.REMOVE_CHAIN:
            c["ipt"] = []
            return self.done()
        if entry == "sh" and "@@@" in rest[1]:
            return self.done(0, c["qdisc"] + "\n@@@\n" + ipt)
        raise AssertionError(f"unexpected helper {args}")

    def compose(self, args, env):
        image = f"apachepulsar/pulsar:{env.get('PULSAR_VERSION') or '4.0.14'}"
        if "config" in args:
            return self.done(0, json.dumps({"services": {s: {"image": image} for s in ("broker", "bookie-4", "zk1")}}))
        if "up" in args:
            name = f"{P}-{args[-1]}"
            self.add(name, "192.0.2.99", image="sha256:aaa" if image.endswith("4.0.14") else "sha256:bbb")
            return self.done()
        raise AssertionError(args)


class Lab(unittest.TestCase):
    """Each test gets a fresh fake Docker, an empty fault list and a fresh state file."""

    names = (f"{P}-bookie-1", f"{P}-bookie-3", f"{P}-broker-1", f"{P}-broker-2",
             f"{P}-zookeeper-1", f"{P}-zookeeper-2", f"{P}-zookeeper-3")

    def setUp(self):
        self.d = FakeDocker(*self.names)
        self.real = (ops.subprocess.run, ops.time.sleep)
        ops.subprocess.run, ops.time.sleep = self.d, lambda s: None
        ops.print = lambda *a, **kw: None  # the module's own log lines
        ops.FAULTS.clear()
        ops.HISTORY.clear()
        ops.COUNTS.update(history_dropped=0, journal_dropped=0, journal_seq=0, journal_dropped_through_rev=0,
                          history_dropped_saturated=False, journal_dropped_saturated=False)
        ops.JOURNAL.clear()
        ops.JSTORE.update(reserved=0, lines=0, error=None, error_at=None, failures=0, load_error=None,
                          loaded_from=None, kept_aside=None, keep_pending=None)
        ops.PRESERVE["pending"] = None
        ops.HOLDS.clear()
        ops.HELPERS.clear()
        ops.ACTIVITY.update(gen=0, busy=0)
        ops.STARTUP["done_at"] = time.time()  # as after a start whose leftover check is done
        ops.STORE.update(load_error=None, save_error=None, unresolved=[], unresolved_resolved=[],
                         unresolved_resolved_dropped=0, unresolved_resolved_dropped_saturated=False, kept_aside=[])
        ops.RESOLVING.update(busy=False, last_m=None)
        for path in (ops.STATE_FILE, ops.journal_path()):
            if os.path.exists(path):
                os.remove(path)

    def tearDown(self):
        ops.subprocess.run, ops.time.sleep = self.real
        del ops.print
        ops.FAULTS.clear()
        ops.HISTORY.clear()

    def c(self, name):
        return self.d.c[f"{P}-{name}"]

    def saved(self):
        with open(ops.STATE_FILE) as fh:
            return json.load(fh)

    def jlines(self):
        with open(ops.journal_path()) as fh:
            return [json.loads(line) for line in fh]

    def inject(self, **body):
        return ops.inject({"what": "bookie", "n": 3, "seconds": 10, **body}, [])


class NetworkRevertTest(Lab):
    """Finding 39: only Docker's answer that the namespace is gone, or a read-back, ends a fault."""

    def test_paused_target_is_cleaned_and_read_back(self):
        self.inject(kind="delay", delay_ms=200)
        self.c("bookie-3")["state"] = "paused"  # a paused container keeps its namespace and the qdisc
        note = ops.revert(f"{P}-bookie-3", "restored")
        self.assertIn("read back on bookie-3 (paused): no netem qdisc", note)
        self.assertNotIn("netem", self.c("bookie-3")["qdisc"])

    def test_unreadable_target_keeps_the_fault(self):
        self.inject(kind="loss", loss_pct=20)
        self.d.down = True
        with self.assertRaises(RuntimeError):
            ops.revert(f"{P}-bookie-3", "expired")
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.assertEqual(f["phase"], "failed")
        self.assertIn("docker inspect failed", f["errors"][-1])
        self.assertEqual(self.saved()["faults"][f"{P}-bookie-3"]["phase"], "failed")

    def test_stopped_target_without_a_namespace_ends_it(self):
        self.inject(kind="isolate")
        ops.subprocess.run([ "docker", "stop", f"{P}-bookie-3"])
        note = ops.revert(f"{P}-bookie-3", "expired")
        self.assertIn("Docker reports no network namespace", note)
        self.assertEqual(ops.HISTORY[-1]["ended"], "expired")

    def test_removed_target_ends_it_and_says_so(self):
        self.inject(kind="isolate")
        del self.d.c[f"{P}-bookie-3"]
        self.assertIn("no longer exists", ops.revert(f"{P}-bookie-3", "expired"))

    def test_stopped_but_namespace_still_reported_is_retried(self):
        f = {"label": "bookie-3", "netem": ["loss", "5%"], "partition": None, "name": f"{P}-bookie-3",
             "target": {"id": self.c("bookie-3")["id"], "started": "t0"}}
        st = {"state": "exited", "id": "x", "started": "t0", "pid": 7, "sandbox": "/var/run/docker/netns/y"}
        real = ops.inspect
        ops.inspect = lambda ref, log=None: st
        try:
            with self.assertRaises(RuntimeError):
                ops.undo_network(f, [])
        finally:
            ops.inspect = real

    def test_parse_inspect(self):
        self.assertEqual(ops.parse_inspect(1, "", "error: no such object: x")["state"], "missing")
        self.assertEqual(ops.parse_inspect(1, "", "Error response from daemon: No such container: x")["state"],
                         "missing")
        for rc, out, err in ((1, "", "Cannot connect to the Docker daemon"), (0, "garbage", ""), (0, "", "")):
            with self.assertRaises(ops.Unreadable):
                ops.parse_inspect(rc, out, err)
        st = ops.parse_inspect(0, "abc paused 2026-01-01T00:00:00Z 55 /var/run/docker/netns/q\n", "")
        self.assertEqual((st["state"], st["pid"], st["sandbox"]), ("paused", 55, "/var/run/docker/netns/q"))
        self.assertEqual(ops.parse_inspect(0, "abc exited 0001-01-01T00:00:00Z 0 \n", "")["sandbox"], "")


class ProcessFaultTest(Lab):
    """Finding 40: injection and restoration both read back the exact expected state."""

    def test_pause_that_does_not_take_is_refused(self):
        self.d.stuck.add(f"{P}-bookie-3")
        with self.assertRaises(RuntimeError) as cm:
            self.inject(kind="pause")
        self.assertIn("is running after docker pause, not paused", str(cm.exception))
        self.assertEqual(ops.HISTORY[-1]["ended"], "failed")

    def test_unpause_that_does_not_take_keeps_the_fault(self):
        self.inject(kind="pause")
        self.d.stuck.add(f"{P}-bookie-3")
        with self.assertRaises(RuntimeError) as cm:
            ops.revert(f"{P}-bookie-3", "expired")
        self.assertIn("paused after the revert, not running", str(cm.exception))
        self.assertIn(f"{P}-bookie-3", ops.FAULTS)

    def test_start_that_does_not_take_keeps_the_fault(self):
        self.inject(kind="kill")
        self.assertEqual(self.c("bookie-3")["state"], "exited")
        self.d.stuck.add(f"{P}-bookie-3")
        with self.assertRaises(RuntimeError):
            ops.revert(f"{P}-bookie-3", "expired")
        self.d.stuck.clear()
        note = ops.revert(f"{P}-bookie-3", "expired")
        self.assertIn("read back: bookie-3 running", note)
        self.assertEqual(self.c("bookie-3")["state"], "running")

    def test_kill_acts_on_the_container_id(self):
        self.inject(kind="kill")
        self.assertIn(["docker", "kill", self.c("bookie-3")["id"]], self.d.ran)


class PersistenceTest(Lab):
    """Finding 41: intent is on disk before the target is touched, and a restart carries on."""

    def test_intent_is_saved_before_any_mutation(self):
        seen = []
        self.d.on_mutate = lambda args: seen.append((args[1], os.path.exists(ops.STATE_FILE) and
                                                     f"{P}-bookie-3" in self.saved()["faults"]))
        self.inject(kind="stop")
        self.assertTrue(seen)
        self.assertTrue(all(ok for _, ok in seen), seen)
        f = self.saved()["faults"][f"{P}-bookie-3"]
        self.assertEqual(f["target"], {"id": self.c("bookie-3")["id"], "started": "t0"})
        self.assertEqual(f["phase"], "active")

    def test_unwritable_state_refuses_the_fault(self):
        real = ops.STATE_FILE
        ops.STATE_FILE = "/nonexistent-dir/x/faults.json"
        try:
            with self.assertRaises(RuntimeError):
                self.inject(kind="stop")
        finally:
            ops.STATE_FILE = real
        self.assertEqual(self.c("bookie-3")["state"], "running")
        self.assertEqual(ops.FAULTS, {})

    def restart(self):
        """What a new ops process does: forget memory, then load, recover and clean."""
        ops.FAULTS.clear()
        ops.HISTORY.clear()
        ops.startup()

    def test_stopped_fault_survives_a_restart_and_is_started(self):
        self.inject(kind="stop", seconds=5)
        self.restart()
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.assertEqual(f["kind"], "stop")
        self.assertEqual(ops.STARTUP["recovered"][0]["label"], "bookie-3")
        self.assertEqual(self.c("bookie-3")["state"], "exited")  # startup cleanup does not start it
        f["deadline_m"] = 0
        ops.expire(f"{P}-bookie-3")
        self.assertEqual(self.c("bookie-3")["state"], "running")
        self.assertEqual(ops.HISTORY[-1]["ended"], "expired")
        self.assertNotIn(f"{P}-bookie-3", self.saved()["faults"])

    def test_fault_caught_injecting_is_reverted_at_once(self):
        self.d.on_mutate = lambda args: (_ for _ in ()).throw(KeyboardInterrupt) if args[1] == "run" else None
        with self.assertRaises(KeyboardInterrupt):  # ops dies mid-injection
            self.inject(kind="delay", delay_ms=100, seconds=300)
        self.d.on_mutate = None
        self.restart()
        self.assertEqual(ops.due(ops.FAULTS, ops.mono()), [f"{P}-bookie-3"])

    def test_failed_revert_survives_a_restart(self):
        self.inject(kind="loss", loss_pct=10)
        self.d.down = True
        with self.assertRaises(RuntimeError):
            ops.revert(f"{P}-bookie-3", "expired")
        self.d.down = False
        self.restart()
        self.assertEqual(ops.FAULTS[f"{P}-bookie-3"]["phase"], "failed")
        ops.expire(f"{P}-bookie-3")
        self.assertEqual(ops.FAULTS, {})
        self.assertNotIn("netem", self.c("bookie-3")["qdisc"])

    def test_unreadable_state_file_is_kept_and_reported(self):
        with open(ops.STATE_FILE, "w") as fh:
            fh.write("{not json")
        self.restart()
        self.assertIn("moved to", ops.STORE["load_error"])
        self.assertTrue([n for n in os.listdir(TMP.name) if ".unreadable-" in n])
        self.assertIsNotNone(ops.faults_view()["store"]["load_error"])

    def test_leftover_that_cannot_be_cleared_is_tracked(self):
        self.c("bookie-3")["qdisc"] = "qdisc netem 8001: root refcnt 2 limit 1000 delay 100ms"
        self.c("broker-1")["ipt"] = [f"-N {ops.CHAIN}", f"-A INPUT -j {ops.CHAIN}"]
        real = self.d.helper

        def helper(args, stdin):  # tc del does nothing on bookie-3 (but says it worked) during startup
            if "del" in args and self.c("bookie-3")["id"] in " ".join(args):
                return self.d.done()
            return real(args, stdin)
        self.d.helper = helper
        self.restart()
        self.assertEqual(ops.FAULTS[f"{P}-bookie-3"]["kind"], "leftover")
        self.assertTrue(ops.FAULTS[f"{P}-bookie-3"]["netem"])
        self.assertNotIn(f"{P}-broker-1", ops.FAULTS)  # cleared and read back
        self.assertEqual(self.c("broker-1")["ipt"], [])
        self.assertTrue(any("removed leftover partition rules" in n for n in ops.STARTUP["notes"]))
        self.assertTrue(ops.STARTUP["commands"])  # finding 47: startup commands are kept
        view = ops.faults_view()
        self.assertGreater(view["startup"]["n_commands"], 0)
        self.assertIn("commands", ops.faults_view(commands=True)["startup"])
        self.d.helper = real
        ops.expire(f"{P}-bookie-3")
        self.assertEqual(ops.FAULTS, {})

    def test_leftover_pause_is_unpaused_and_read_back(self):
        self.c("bookie-1")["state"] = "paused"
        self.restart()
        self.assertEqual(self.c("bookie-1")["state"], "running")
        self.d.stuck.add(f"{P}-bookie-3")
        self.c("bookie-3")["state"] = "paused"
        self.restart()
        self.assertEqual(ops.FAULTS[f"{P}-bookie-3"]["kind"], "pause")


class OutageTest(Lab):
    """Finding 43: a ZooKeeper outage is one tracked stop fault per member."""

    def test_outage_is_tracked_and_restored_with_read_back(self):
        got = ops.op({"op": "outage", "what": "zookeeper", "members": [1, 2], "seconds": 15}, [])
        self.assertIn("message", got)
        self.assertEqual(sorted(f["label"] for f in got["faults"]), ["zk1", "zk2"])
        self.assertEqual(self.c("zookeeper-1")["state"], "exited")
        saved = self.saved()["faults"]
        self.assertEqual(sorted(saved), [f"{P}-zookeeper-1", f"{P}-zookeeper-2"])
        self.assertEqual({f["group"] for f in saved.values()}.__len__(), 1)
        self.d.stuck.add(f"{P}-zookeeper-2")
        for name in list(ops.FAULTS):
            ops.FAULTS[name]["deadline_m"] = 0
            ops.expire(name)
        self.assertEqual(self.c("zookeeper-1")["state"], "running")
        self.assertEqual(list(ops.FAULTS), [f"{P}-zookeeper-2"])  # its start did not take: kept, retried
        self.d.stuck.clear()
        ops.FAULTS[f"{P}-zookeeper-2"]["next_try_m"] = 0
        ops.expire(f"{P}-zookeeper-2")
        self.assertEqual(ops.FAULTS, {})

    def test_outage_refuses_a_member_with_a_fault_or_down(self):
        ops.inject({"what": "zookeeper", "n": 2, "kind": "pause", "seconds": 10}, [])
        with self.assertRaises(ValueError):
            ops.op({"op": "outage", "what": "zookeeper", "members": [1, 2], "seconds": 15}, [])
        self.assertEqual(self.c("zookeeper-1")["state"], "running")
        with self.assertRaises(ValueError):
            ops.op({"op": "stop", "what": "zookeeper", "n": 2}, [])  # no manual op on a faulted target


class WatchdogTest(Lab):
    """Finding 44: cleanup does not wait behind requests, and lateness is shown."""

    def test_revert_runs_while_a_request_holds_the_lock(self):
        self.inject(kind="pause")
        ops.FAULTS[f"{P}-bookie-3"]["deadline_m"] = ops.mono() - 3
        self.assertGreaterEqual(ops.fault_view(ops.FAULTS[f"{P}-bookie-3"], ops.mono())["overdue_s"], 3)
        with ops.LOCK:  # a long request
            t = threading.Thread(target=ops.expire, args=(f"{P}-bookie-3",))
            t.start()
            t.join(5)
        self.assertEqual(ops.FAULTS, {})
        self.assertGreaterEqual(ops.HISTORY[-1]["overdue_s"], 3)

    def test_busy_target_is_retried_not_blocked(self):
        self.inject(kind="pause")
        ops.FAULTS[f"{P}-bookie-3"]["deadline_m"] = 0
        with ops.target_lock(f"{P}-bookie-3"):
            ops.expire(f"{P}-bookie-3")
        self.assertIn(f"{P}-bookie-3", ops.FAULTS)
        ops.expire(f"{P}-bookie-3")
        self.assertEqual(ops.FAULTS, {})

    def test_overdue(self):
        self.assertIsNone(ops.overdue({"deadline_m": 10}, 5))
        self.assertEqual(ops.overdue({"deadline_m": 10}, 12.34), 2.3)


class NetemReadbackTest(Lab):
    """Finding 45: every requested netem setting is compared with tc's read-back."""

    SHOWN = {  # as tc prints them (iproute2 in the ops image)
        "jitter": "qdisc netem 800b: root refcnt 9 limit 1000 delay 200ms  30ms seed 12777495596972684783",
        "loss": "qdisc netem 800b: root refcnt 9 limit 1000 loss 20% seed 13126357822022651452",
        "secs": "qdisc netem 800b: root refcnt 9 limit 1000 delay 1.5s seed 2683260309031085167",
        "isolate": "qdisc netem 800b: root refcnt 9 limit 1000 loss 100% seed 5464049501617300491",
        "none": "qdisc noqueue 0: root refcnt 2 "}

    def test_parse(self):
        self.assertEqual(ops.parse_netem(self.SHOWN["jitter"]),
                         {"delay_ms": 200, "jitter_ms": 30, "loss_pct": 0, "other": []})
        self.assertEqual(ops.parse_netem(self.SHOWN["secs"])["delay_ms"], 1500)
        self.assertEqual(ops.parse_netem(self.SHOWN["loss"])["loss_pct"], 20)
        self.assertIsNone(ops.parse_netem(self.SHOWN["none"]))
        self.assertIsNone(ops.parse_netem("qdisc netem 10: parent 1:1 limit 1000 delay 5ms"))  # not at the root

    def test_mismatch(self):
        want = ops.netem_wanted(["delay", "200ms", "30ms"])
        self.assertEqual(ops.netem_mismatch(want, self.SHOWN["jitter"]), [])
        self.assertTrue(ops.netem_mismatch(want, self.SHOWN["secs"]))
        self.assertTrue(ops.netem_mismatch(ops.netem_wanted(["delay", "200ms"]), self.SHOWN["jitter"]))  # jitter
        self.assertTrue(ops.netem_mismatch(ops.netem_wanted(["loss", "20%"]), self.SHOWN["isolate"]))
        self.assertEqual(ops.netem_mismatch(ops.netem_wanted(["loss", "100%"]), self.SHOWN["isolate"]), [])
        self.assertEqual(ops.netem_mismatch(ops.netem_wanted(["delay", "1500ms"]), self.SHOWN["secs"]), [])
        self.assertTrue(ops.netem_mismatch(ops.netem_wanted(["loss", "20%"]), self.SHOWN["none"]))
        extra = self.SHOWN["loss"].replace("loss 20%", "loss 20% duplicate 5%")
        self.assertIn("unexpected", ops.netem_mismatch(ops.netem_wanted(["loss", "20%"]), extra)[0])

    def test_wrong_settings_are_refused_at_injection(self):
        self.d.netem_shown = "qdisc netem 8001: root refcnt 2 limit 1000 delay 20ms"
        with self.assertRaises(RuntimeError) as cm:
            self.inject(kind="delay", delay_ms=200)
        self.assertIn("delay_ms 20.0 (asked 200.0)", str(cm.exception))
        self.assertEqual(ops.FAULTS, {})  # undone and read back


class CheckTest(Lab):
    """Finding 46: active faults are read back on a timer, with the time of the check."""

    def test_check_follows_the_target(self):
        self.inject(kind="delay", delay_ms=200)
        f = ops.FAULTS[f"{P}-bookie-3"]
        chk = ops.check(f)
        self.assertEqual((chk["ok"], chk["detail"]), (True, "in place as asked"))
        self.assertTrue(chk["commands"])
        self.c("bookie-3")["qdisc"] = "qdisc netem 8001: root refcnt 2 limit 1000 delay 5ms"
        self.assertFalse(ops.check(f)["ok"])
        ops.subprocess.run(["docker", "stop", f"{P}-bookie-3"])
        ops.subprocess.run(["docker", "start", f"{P}-bookie-3"])
        chk = ops.check(f)
        self.assertFalse(chk["ok"])
        self.d.down = True
        chk = ops.check(f)
        self.assertIsNone(chk["ok"])
        self.assertIn("docker inspect failed", chk["error"])

    def test_partition_check_sees_a_moved_peer(self):
        self.inject(kind="partition", peers=["zookeeper"], action="DROP")
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.assertTrue(ops.check(f)["ok"])
        self.c("zookeeper-1")["ip"] = "192.0.2.200"
        chk = ops.check(f)
        self.assertFalse(chk["ok"])
        self.assertIn("zk1 now 192.0.2.200", chk["detail"])

    def test_process_check(self):
        self.inject(kind="pause")
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.assertTrue(ops.check(f)["ok"])
        ops.subprocess.run(["docker", "unpause", f"{P}-bookie-3"])
        self.assertFalse(ops.check(f)["ok"])

    def test_due_checks_and_view(self):
        now = 1000.0
        faults = {"a": {"phase": "active", "deadline_m": now + 50, "verified_at_m": now - 11},
                  "b": {"phase": "active", "deadline_m": now + 50, "check": {"at_m": now - 2}},
                  "c": {"phase": "failed", "deadline_m": now - 1},
                  "d": {"phase": "active", "deadline_m": now + 50}}  # loaded: never read back by this process
        self.assertEqual(ops.due_checks(faults, now), ["a", "d"])
        self.inject(kind="pause")
        f = ops.FAULTS[f"{P}-bookie-3"]
        f["check"] = ops.check(f)
        v = ops.faults_view()["faults"][0]
        self.assertTrue(v["check"]["ok"])
        self.assertNotIn("commands", v["check"])
        self.assertIn("commands", ops.faults_view(commands=True)["faults"][0]["check"])


class CommandRecordTest(Lab):
    """Finding 47: bounded records count what they drop."""

    def test_dropped_commands_are_counted(self):
        f = {"commands": [{"i": i} for i in range(ops.MAX_COMMANDS + 25)]}
        ops.keep_commands(f)
        self.assertEqual((len(f["commands"]), f["commands_dropped"]), (ops.MAX_COMMANDS, 25))
        self.assertEqual(f["commands"][0], {"i": 0})
        self.assertEqual(f["commands"][-1], {"i": ops.MAX_COMMANDS + 24})

    def test_dropped_history_is_counted(self):
        for i in range(ops.HISTORY_MAX + 3):
            self.inject(kind="pause")
            ops.revert(f"{P}-bookie-3", "restored")
        self.assertEqual(ops.faults_view()["history_dropped"], 3)
        self.assertEqual(self.saved()["history_dropped"], 3)


class ImageTest(Lab):
    """Finding 48: containers ops creates use the image the lab already runs."""

    def test_spare_bookie_uses_the_running_image(self):
        got = ops.op({"op": "start", "what": "bookie", "n": 4}, log := [])
        self.assertIn("read back running, from apachepulsar/pulsar:4.0.14", got["message"])
        up = next(e for e in log if "up" in e["cmd"])
        self.assertEqual(up["env"], {"PULSAR_VERSION": "4.0.14"})

    def test_refuses_when_the_lab_runs_mixed_images(self):
        self.c("bookie-1")["image"] = "sha256:other"
        real = self.d.inspect

        def inspect(rest):
            r = real(rest)
            if rest[1] == "{{.Config.Image}} {{.Image}}":
                r.stdout = r.stdout.replace("4.0.14 sha256:other", "4.0.9 sha256:other")
            return r
        self.d.inspect = inspect
        with self.assertRaises(RuntimeError):
            ops.op({"op": "start", "what": "bookie", "n": 4}, [])
        self.assertNotIn(f"{P}-bookie-4", self.d.c)

    def test_refuses_when_compose_resolves_another_image(self):
        self.assertIsNone(ops.compose_image({"services": {}}, "broker"))
        real = self.d.compose
        self.d.compose = lambda args, env: real(args, {"PULSAR_VERSION": "3.0.0"})
        with self.assertRaises(RuntimeError) as cm:
            ops.op({"op": "scale", "what": "broker", "count": 3}, [])
        self.assertIn("refusing", str(cm.exception))

    def test_scale_refused_while_a_broker_has_a_fault(self):
        ops.inject({"what": "broker", "n": 2, "kind": "pause", "seconds": 10}, [])
        with self.assertRaises(ValueError):
            ops.op({"op": "scale", "what": "broker", "count": 1}, [])


class VersionsTest(Lab):
    """Finding 31 (ops side): failed reads are errors or nulls with their reason, never empty."""

    def test_failed_container_list_is_an_error(self):
        self.d.down = True
        with self.assertRaises(RuntimeError):
            ops.versions_view()

    def test_per_container_failures_are_null_with_error(self):
        real = self.d.__call__
        ops.DIGESTS.clear()
        ops.JARS.clear()

        def run(args, **kw):
            if args[1] in ("image", "exec", "version"):
                return self.d.done(1, "", f"{args[1]} failed")
            return real(args, **kw)
        ops.subprocess.run = run
        v = ops.versions_view()
        row = v["containers"][0]
        self.assertEqual((row["digests"], row["digests_error"]), (None, "image failed"))
        self.assertEqual((row["lib"], row["lib_error"]), (None, "exec failed"))
        self.assertEqual((v["engine"], v["engine_error"]), (None, "version failed"))
        self.assertLessEqual(v["started_at"], v["read_at"])


class AuditTest(Lab):
    """Finding 42: what the wrapper checks is the containers' actual state."""

    def test_audit_finds_what_the_list_does_not(self):
        self.c("bookie-1")["qdisc"] = "qdisc netem 8001: root refcnt 2 limit 1000 loss 5%"
        self.c("broker-2")["state"] = "paused"
        a = ops.audit_view()
        self.assertFalse(a["clean"])
        self.assertEqual(sorted(a["leftovers"]), ["bookie-1: netem", "broker-2: paused"])
        self.d.c[f"{P}-bookie-1"]["qdisc"] = "qdisc noqueue 0: root refcnt 2"
        self.c("broker-2")["state"] = "running"
        self.assertTrue(ops.audit_view()["clean"])

    def test_active_fault_is_not_a_leftover_and_unread_is_not_clean(self):
        self.inject(kind="isolate")
        a = ops.audit_view()
        self.assertTrue(a["clean"])
        self.assertEqual(a["active_faults"], ["bookie-3"])
        rows = [{"name": "x", "label": "x", "state": "running", "netem": None, "partition": None, "error": "boom"}]
        self.assertFalse(ops.audit_summary(rows, set())["clean"])
        self.d.down = True
        with self.assertRaises(RuntimeError):
            ops.audit_view()


class AuditRound2Test(Lab):
    """Audit-2 #18: an extant container whose namespace was not examined is unreadable, never
    clean; a read-back that raced a change of the fault list is not consistent, so not clean."""

    def test_stopped_container_with_a_sandbox_is_unreadable(self):
        rows = [{"name": "x", "label": "x", "state": "exited", "netem": None, "partition": None, "error": None}]
        a = ops.audit_summary(rows, set())  # the audit's reproduction: was clean=True
        self.assertFalse(a["clean"])
        self.assertIn("could not be examined", a["unreadable"][0])
        for st in ("created", "restarting", "dead", "removing"):
            self.assertFalse(ops.audit_summary([rows[0] | {"state": st}], set())["clean"], st)
        gone = [rows[0] | {"state": "missing"}]
        self.assertTrue(ops.audit_summary(gone, set())["clean"])  # nothing left to hold a namespace
        clear = [rows[0] | {"netem": False, "partition": False}]
        self.assertTrue(ops.audit_summary(clear, set())["clean"])

    def test_audit_examines_a_stopped_container_by_what_docker_reports(self):
        real = ops.inspect

        def inspect(ref, log=None):
            st = real(ref, log)
            return st | {"pid": 7, "sandbox": "/var/run/docker/netns/y"} if ref.endswith("bookie-1") else st
        ops.inspect = inspect
        try:
            self.c("bookie-1")["state"] = "exited"
            a = ops.audit_view()
        finally:
            ops.inspect = real
        self.assertFalse(a["clean"])
        self.assertTrue(any(u.startswith("bookie-1:") for u in a["unreadable"]))

    def test_a_fault_injected_during_the_audit_makes_it_inconsistent(self):
        real, done = ops.audit_one, []

        def audit_one(name):
            if not done:
                done.append(ops.inject({"what": "broker", "n": 2, "kind": "pause", "seconds": 10}, []))
            return real(name)
        ops.audit_one = audit_one
        try:
            a = ops.audit_view()
        finally:
            ops.audit_one = real
        self.assertFalse(a["consistent"])
        self.assertFalse(a["clean"])
        self.assertEqual(a["active_faults"], [])  # not listed throughout the read-back
        self.assertIn("changed", a["inconsistent"][0])
        b = ops.audit_view()
        self.assertTrue(b["consistent"])
        self.assertEqual(b["active_faults"], ["broker-2"])

    def test_audit_during_the_startup_leftover_check_is_not_consistent(self):
        ops.STARTUP["done_at"] = None
        a = ops.audit_view()
        self.assertFalse(a["consistent"])
        self.assertFalse(a["clean"])


class Server:
    """The real HTTP handler on a loopback port, over the fake Docker."""

    def __enter__(self):
        self.httpd = ops.ThreadingHTTPServer(("127.0.0.1", 0), ops.Handler)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()

    def post(self, path, body):
        import urllib.error
        import urllib.request
        req = urllib.request.Request(self.url + path, data=json.dumps(body).encode(), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            with e:
                return e.code, json.loads(e.read())


def wrapper_script() -> str:
    """The python the crashlab wrapper runs inside the ops container for status and down."""
    text = (pathlib.Path(__file__).parent.parent / "crashlab").read_text()
    body = text.split('exec -T ops python3 - "$@" <<\'EOF\'\n', 1)[1]
    return body.split("\nEOF\n", 1)[0]


class BarrierTest(Lab):
    """Audit-2 #18: restore, read-back and shutdown are not raced by new faults or operations."""

    def setUp(self):
        super().setUp()
        ops.print = lambda *a, **kw: None

    def test_barrier_refuses_faults_and_ops_but_not_restores(self):
        with Server() as srv:
            code, got = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
            self.assertEqual(code, 200)
            code, held = srv.post("/barrier", {"hold": 60, "reason": "test"})
            self.assertEqual(code, 200)
            for path, body in (("/fault", {"what": "broker", "n": 2, "kind": "pause", "seconds": 10}),
                               ("/op", {"op": "stop", "what": "broker", "n": 2})):
                code, got = srv.post(path, body)
                self.assertEqual(code, 409, got)
                self.assertIn("barrier", got["error"])
            self.assertEqual(self.c("broker-2")["state"], "running")
            code, got = srv.post("/restore", {"all": True})
            self.assertEqual(code, 200, got)
            self.assertEqual(ops.faults_view()["barrier"][0]["reason"], "held: test")
            self.assertNotIn("token", json.dumps(ops.faults_view()))
            self.assertEqual(srv.post("/barrier", {"release": "wrong"})[0], 400)
            self.assertEqual(srv.post("/barrier", {"release": "startup"})[0], 400)
            self.assertEqual(srv.post("/barrier", {"release": held["token"]})[0], 200)
            code, got = srv.post("/fault", {"what": "broker", "n": 2, "kind": "pause", "seconds": 10})
            self.assertEqual(code, 200, got)

    def test_barrier_expires_on_the_monotonic_clock(self):
        ops.barrier({"hold": 5, "reason": "x"})
        self.assertTrue(ops.blocked())
        real = ops.mono
        ops.mono = lambda: real() + 6
        try:
            self.assertEqual(ops.blocked(), "")
        finally:
            ops.mono = real
        for bad in ({"hold": 0}, {"hold": ops.MAX_HOLD + 1}, {"release": 5}):
            with self.assertRaises(ValueError):
                ops.barrier(bad)

    def test_barrier_waits_for_a_running_operation(self):
        got = []
        with ops.LOCK:
            t = threading.Thread(target=lambda: got.append(ops.barrier({"hold": 30})))
            t.start()
            t.join(0.3)
            self.assertEqual(got, [])  # not held while an operation runs
        t.join(5)
        self.assertIn("token", got[0])

    def run_wrapper(self, srv, *args):
        p = subprocess.Popen(["python3", "-I", "-", *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True, env={"CRASHLAB_OPS_URL": srv.url, "PATH": os.environ["PATH"]})
        out, _ = p.communicate(wrapper_script(), timeout=30)
        return p.returncode, out

    def test_wrapper_down_restores_under_the_barrier_and_requires_a_consistent_empty_read_back(self):
        with Server() as srv:
            ops.inject({"what": "bookie", "n": 3, "kind": "delay", "delay_ms": 100, "seconds": 30}, [])
            rc, out = self.run_wrapper(srv, "down")
            self.assertEqual(rc, 0, out)
            self.assertIn("held on for the shutdown", out)
            self.assertNotIn("netem", self.c("bookie-3")["qdisc"])
            self.assertTrue(ops.blocked())  # kept until ops is stopped
            code, _ = srv.post("/fault", {"what": "bookie", "n": 3, "kind": "pause", "seconds": 10})
            self.assertEqual(code, 409)
            ops.HOLDS.clear()

    def test_wrapper_fails_when_a_fault_appears_during_the_read_back(self):
        real = ops.audit_one

        def audit_one(name):  # a fault ops lists, from outside the barrier's reach (a startup leftover)
            with ops.STATE:
                if f"{P}-broker-1" not in ops.FAULTS:
                    ops.FAULTS[f"{P}-broker-1"] = ops.leftover(f"{P}-broker-1", None, "pause", "x", [])
                    ops.changed()
            return real(name)
        ops.audit_one = audit_one
        try:
            with Server() as srv:
                rc, out = self.run_wrapper(srv, "down")
        finally:
            ops.audit_one = real
        self.assertEqual(rc, 3, out)
        self.assertIn("read-back not consistent", out)
        self.assertIn("barrier released", out)
        self.assertEqual(ops.blocked(), "")

    def test_wrapper_checks_the_audits_own_fault_list(self):
        real = ops.audit_view
        ops.audit_view = lambda commands=False: real(commands) | {"active_faults": ["bookie-3"]}
        try:
            with Server() as srv:
                rc, out = self.run_wrapper(srv)
        finally:
            ops.audit_view = real
        self.assertEqual(rc, 3, out)
        self.assertIn("faults listed during the read-back: ['bookie-3']", out)

    def test_wrapper_status_is_clean_on_a_clean_lab(self):
        with Server() as srv:
            rc, out = self.run_wrapper(srv)
        self.assertEqual(rc, 0, out)
        self.assertEqual(ops.blocked(), "")


class ReplacementTest(Lab):
    """Audit-2 #19: a revert acts on the original container id only; a recreated namesake is
    reported, never started or unpaused."""

    def recreate(self, state):
        old = self.c("bookie-3")
        del self.d.c[old["name"]]
        self.d.add(old["name"], "192.0.2.77", state=state)
        return self.c("bookie-3")

    def test_stopped_namesake_is_not_started(self):
        self.inject(kind="stop")
        new = self.recreate("exited")
        n = len(self.d.ran)
        note = ops.revert(f"{P}-bookie-3", "expired")
        self.assertEqual(new["state"], "exited")
        self.assertFalse([a for a in self.d.ran[n:] if a[1] in ("start", "unpause")])
        self.assertIn("no longer exists", note)
        self.assertIn(f"another container has its name now (id {new['id'][:12]}, exited): not touched", note)
        h = ops.HISTORY[-1]
        self.assertTrue(h["removed"])
        self.assertEqual((h["replacement"]["id"], h["replacement"]["state"]), (new["id"], "exited"))

    def test_paused_namesake_is_not_unpaused_and_no_namesake_is_said(self):
        self.inject(kind="pause")
        new = self.recreate("paused")
        ops.revert(f"{P}-bookie-3", "expired")
        self.assertEqual(new["state"], "paused")
        new["state"] = "running"
        self.inject(kind="kill")
        del self.d.c[f"{P}-bookie-3"]
        self.assertIn("no container has its name now", ops.revert(f"{P}-bookie-3", "expired"))
        self.assertIsNone(ops.HISTORY[-1]["replacement"])

    def test_network_fault_reports_the_namesake(self):
        self.inject(kind="isolate")
        self.recreate("running")
        note = ops.revert(f"{P}-bookie-3", "expired")
        self.assertIn("went with it", note)
        self.assertIn("running): not touched", note)


class JournalTest(Lab):
    """Audit-2 #20: every command is journaled with its outcome; read-backs and startup are
    kept and saved; every eviction is counted; the final read-back stays in the history."""

    def test_periodic_checks_are_kept_saved_and_in_history(self):
        self.inject(kind="delay", delay_ms=100)
        name = f"{P}-bookie-3"
        f = ops.FAULTS[name]
        n0 = len(f["commands"])
        f["verified_at_m"] = ops.mono() - ops.CHECK_EVERY  # due
        self.assertEqual(ops.due_checks(ops.FAULTS, ops.mono()), [name])
        ops.check_one(name)
        ops.check_one(name)
        self.assertGreater(len(f["commands"]), n0)  # the read-backs' commands are on the fault
        self.assertEqual([c["by"] for c in f["checks"]], ["injection", "periodic", "periodic"])
        saved = self.saved()["faults"][name]
        self.assertEqual(len(saved["checks"]), 3)
        self.assertTrue(saved["check"]["ok"])
        self.assertNotIn("at_m", saved["check"])  # monotonic times are not saved
        ops.revert(name, "restored")
        h = ops.HISTORY[-1]
        self.assertTrue(h["check"]["ok"])
        self.assertEqual(len(h["checks"]), 3)
        self.assertEqual(ops.faults_view()["history"][-1]["n_checks"], 3)
        self.assertEqual(len(ops.faults_view(commands=True)["history"][-1]["checks"]), 3)
        self.assertGreater(len(h["commands"]), n0)

    def test_checks_are_bounded_and_counted(self):
        self.inject(kind="pause")
        f = ops.FAULTS[f"{P}-bookie-3"]
        for _ in range(ops.MAX_CHECKS + 4):
            ops.record_check(f, ops.check(f))
        self.assertEqual(len(f["checks"]), ops.MAX_CHECKS)
        self.assertEqual(f["checks_dropped"], 5)  # the injection's and four periodic ones
        self.assertEqual(ops.fault_view(f, ops.mono())["checks_dropped"], 5)

    def test_every_command_is_journaled_with_its_outcome(self):
        ops.CTX.by = "test"
        self.inject(kind="pause")
        ops.versions_view()
        j = ops.journal_view()
        cmds = [e["cmd"][:2] for e in j["entries"]]
        self.assertIn(["docker", "pause"], cmds)
        self.assertIn(["docker", "version"], cmds)  # read-only reads too
        self.assertTrue(all(e["rc"] is not None and e["dur_s"] is not None and e["state"] == "done"
                            for e in j["entries"]))
        # seq and rev from one counter: each command takes a number as it starts and another as it ends
        self.assertEqual([(e["seq"], e["rev"]) for e in j["entries"]], [(2 * i + 1, 2 * i + 2) for i in range(len(cmds))])
        self.assertEqual(j["entries"][0]["by"], "test")
        self.assertEqual(ops.journal_view(after=j["last"] - 1)["entries"][0]["rev"], j["last"])
        self.assertEqual(len(self.jlines()), 2 * len(cmds) + 1)  # a reservation, then start and end of each

    def test_journal_evictions_are_counted(self):
        for i in range(ops.JOURNAL_MAX + 7):
            ops.journal({"cmd": ["x"], "i": i})
        j = ops.journal_view(limit=1)
        self.assertEqual(j["dropped"], 7)
        self.assertEqual(j["first_kept"], 8)

    def test_command_that_cannot_run_or_times_out_is_recorded(self):
        def boom(args, **kw):
            raise FileNotFoundError("docker")
        ops.subprocess.run = boom
        log = []
        with self.assertRaises(RuntimeError):
            ops.call(log, ["docker", "ps"])
        self.assertIsNone(log[0]["rc"])
        self.assertIn("could not run", log[0]["out"])

        def slow(args, **kw):
            raise subprocess.TimeoutExpired(args, 1)
        ops.subprocess.run = slow
        with self.assertRaises(subprocess.TimeoutExpired):
            ops.call(log, ["docker", "ps"], timeout=1)
        self.assertEqual((log[1]["rc"], log[1]["out"]), (None, "timed out after 1s"))

    def test_environment_override_is_part_of_the_command_line(self):
        ops.op({"op": "start", "what": "bookie", "n": 4}, log := [])
        up = next(e for e in log if "up" in e["cmd"])
        self.assertTrue(up["line"].startswith("PULSAR_VERSION=4.0.14 docker compose "))
        self.assertEqual(ops.command_line(["sh", "-c", "a b"], {"X": "1 2"}), "X='1 2' sh -c 'a b'")
        plain = next(e for e in log if e["cmd"][:2] == ["docker", "inspect"])
        self.assertIsNone(plain["env"])

    def test_startup_record_is_saved_and_kept_after_a_restart(self):
        self.c("broker-1")["ipt"] = [f"-N {ops.CHAIN}", f"-A INPUT -j {ops.CHAIN}"]
        ops.startup()
        saved = self.saved()["startup"]
        self.assertTrue(saved["commands"])
        self.assertIsNotNone(saved["done_at"])
        ops.FAULTS.clear()
        ops.startup()
        prev = ops.STARTUP["previous"]
        self.assertTrue(any("removed leftover partition rules" in n for n in prev["notes"]))
        self.assertTrue(prev["commands"])
        view = ops.faults_view()["startup"]["previous"]  # polled every second: counts, not commands
        self.assertNotIn("commands", view)
        self.assertEqual(view["n_commands"], len(prev["commands"]))
        self.assertIn("commands", ops.faults_view(commands=True)["startup"]["previous"])

    def test_errors_are_bounded_and_counted(self):
        f = {}
        for i in range(ops.MAX_ERRORS + 3):
            ops.add_error(f, f"e{i}")
        self.assertEqual((len(f["errors"]), f["errors_dropped"], f["errors"][0]), (ops.MAX_ERRORS, 3, "e3"))


class ReadbackRound2Test(Lab):
    """Audit-2 #21: a read-back passes only if what is in place implements the fault as asked."""

    def rules(self, action="DROP"):
        return ops.partition_rules(["192.0.2.5"], action)

    def shown(self, jumps, rules, before=(), chain_first=()):
        return "\n".join(["-P INPUT ACCEPT", "-P OUTPUT ACCEPT", f"-N {ops.CHAIN}", *before, *jumps,
                          *chain_first, *rules])

    def test_exact_chain_with_jumps_first_passes(self):
        for action in ops.ACTIONS:
            jumps, rules = self.rules(action)
            self.assertEqual(ops.partition_mismatch(jumps, rules, self.shown(jumps, rules)), [])

    def test_an_earlier_return_in_the_chain_fails(self):
        jumps, rules = self.rules()
        bad = ops.partition_mismatch(jumps, rules, self.shown(jumps, rules, chain_first=[f"-A {ops.CHAIN} -j RETURN"]))
        self.assertTrue(bad)
        self.assertIn("not asked", bad[0])

    def test_an_earlier_accept_in_input_fails(self):
        jumps, rules = self.rules()
        bad = ops.partition_mismatch(jumps, rules, self.shown(jumps, rules, before=["-A INPUT -j ACCEPT"]))
        self.assertTrue(any("first rule of INPUT is -A INPUT -j ACCEPT" in b for b in bad), bad)

    def test_reordered_rules_fail(self):
        jumps, rules = self.rules("REJECT")
        bad = ops.partition_mismatch(jumps, rules, self.shown(jumps, list(reversed(rules))))
        self.assertIn("out of order", bad[0])

    def test_missing_jump_fails(self):
        jumps, rules = self.rules()
        self.assertTrue(ops.partition_mismatch(jumps, rules, self.shown(jumps[:1], rules)))

    def test_injection_refuses_rules_that_do_not_cut(self):
        real = self.d.helper

        def helper(args, stdin):
            r = real(args, stdin)
            if args[args.index("--entrypoint") + 1] == "iptables-restore":
                self.c("bookie-3")["ipt"].insert(1, "-A INPUT -j ACCEPT")
            return r
        self.d.helper = helper
        with self.assertRaises(RuntimeError) as cm:
            self.inject(kind="partition", peers=["zookeeper"], action="DROP")
        self.assertIn("a rule ahead of the jump", str(cm.exception))
        self.assertEqual(ops.FAULTS, {})

    def test_check_sees_a_bypass_added_later(self):
        self.inject(kind="partition", peers=["zookeeper"], action="DROP")
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.c("bookie-3")["ipt"].insert(1, "-A OUTPUT -j ACCEPT")
        chk = ops.check(f)
        self.assertFalse(chk["ok"])
        self.assertIn("first rule of OUTPUT", chk["detail"])

    def test_netem_correlation_and_other_settings_are_refused(self):
        want = ops.netem_wanted(["delay", "200ms", "30ms"])
        base = "qdisc netem 800b: root refcnt 9 limit 1000 delay 200ms  30ms seed 1"
        self.assertEqual(ops.netem_mismatch(want, base), [])
        corr = base.replace("30ms", "30ms 75%")  # the audit's reproduction
        self.assertIn("delay correlation 75%", ops.netem_mismatch(want, corr)[-1])
        lw = ops.netem_wanted(["loss", "20%"])
        self.assertTrue(ops.netem_mismatch(lw, "qdisc netem 1: root refcnt 2 limit 1000 loss 20% 25%"))
        self.assertEqual(ops.netem_mismatch(lw, "qdisc netem 1: root refcnt 2 limit 1000 loss random 20%"), [])
        self.assertTrue(ops.netem_mismatch(lw, "qdisc netem 1: root refcnt 2 limit 5 loss 20%"))
        self.assertTrue(ops.netem_mismatch(lw, "qdisc netem 1: root refcnt 2 limit 1000 loss 20% rate 1Mbit"))
        self.assertTrue(ops.netem_mismatch(lw, "qdisc netem 1: root refcnt 2 limit 1000 loss 20% ecn"))
        self.assertTrue(ops.netem_mismatch(lw, "qdisc netem 1: root refcnt 2 limit 1000 loss state 1 2"))
        child = "qdisc netem 1: root refcnt 2 limit 1000 loss 20%\nqdisc tbf 10: parent 1:1 rate 1Mbit"
        self.assertIn("another qdisc", ops.netem_mismatch(lw, child)[-1])
        self.assertTrue(ops.netem_mismatch(lw, "qdisc netem 1: root refcnt 2 limit 1000 delay 0ms loss 20% x"))

    def test_correlation_read_back_is_refused_at_injection(self):
        self.d.netem_shown = "qdisc netem 8001: root refcnt 2 limit 1000 delay 200ms  30ms 75%"
        with self.assertRaises(RuntimeError) as cm:
            self.inject(kind="delay", delay_ms=200, jitter_ms=30)
        self.assertIn("delay correlation", str(cm.exception))
        self.assertEqual(ops.FAULTS, {})


class StartupOrderTest(Lab):
    """Audit-2 #22: after a restart the watchdog and the status service run while the leftover
    check is still going, and the check takes each container's lock."""

    def test_expired_fault_is_reverted_and_shown_during_a_slow_leftover_check(self):
        self.inject(kind="stop", seconds=5)
        saved = self.saved()
        saved["faults"][f"{P}-bookie-3"]["until"] = time.time() - 30  # it expired while ops was down
        with open(ops.STATE_FILE, "w") as fh:
            json.dump(saved, fh)
        ops.FAULTS.clear()
        gate, listed = threading.Event(), threading.Event()
        real = self.d.__call__

        def run(args, **kw):
            if args[1] == "ps" and "{{.ID}}" in " ".join(args):  # the leftover check's listing
                listed.set()
                gate.wait(10)
            return real(args, **kw)
        ops.subprocess.run = run
        ops.start()
        t = threading.Thread(target=ops.finish_startup)
        t.start()
        try:
            self.assertTrue(listed.wait(5))
            v = ops.faults_view()
            self.assertIsNone(v["startup"]["done_at"])
            self.assertGreaterEqual(v["faults"][0]["overdue_s"], 0)  # shown overdue now, not after the check
            self.assertTrue(ops.blocked())  # no new fault until the check is done
            self.assertEqual(ops.due(ops.FAULTS, ops.mono()), [f"{P}-bookie-3"])
            ops.expire(f"{P}-bookie-3")  # the watchdog's revert does not wait for the check
            self.assertEqual(self.c("bookie-3")["state"], "running")
        finally:
            gate.set()
            t.join(10)
        self.assertEqual(ops.blocked(), "")
        self.assertIsNotNone(ops.STARTUP["done_at"])

    def test_leftover_check_skips_a_target_that_got_a_fault(self):
        self.c("broker-2")["state"] = "paused"
        ops.FAULTS[f"{P}-broker-2"] = {"label": "broker-2"}
        ops.clean_leftovers()
        self.assertEqual(self.c("broker-2")["state"], "paused")
        self.assertEqual(ops.FAULTS[f"{P}-broker-2"], {"label": "broker-2"})

    def test_leftover_is_acted_on_by_the_id_it_was_listed_with(self):
        self.c("bookie-1")["state"] = "paused"
        ops.clean_leftovers()
        self.assertIn(["docker", "unpause", self.c("bookie-1")["id"]], self.d.ran)


class ClockTest(Lab):
    """Audit-2 #27: timers run on the monotonic clock; wall time is for display and correlation."""

    def shifted(self, secs):
        real = ops.time

        class Clock:
            sleep = staticmethod(lambda s: None)
            monotonic = staticmethod(real.monotonic)

            @staticmethod
            def time():
                return real.time() + secs
        ops.time = Clock
        self.addCleanup(setattr, ops, "time", real)

    def test_a_wall_clock_step_does_not_expire_or_extend_a_fault(self):
        self.inject(kind="pause", seconds=30)
        self.shifted(3600)
        self.assertEqual(ops.due(ops.FAULTS, ops.mono()), [])
        self.assertGreater(ops.fault_view(ops.FAULTS[f"{P}-bookie-3"], ops.mono())["left"], 25)
        self.assertEqual(ops.due_checks(ops.FAULTS, ops.mono()), [])

    def test_check_age_is_monotonic(self):
        self.inject(kind="pause", seconds=30)
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.shifted(-3600)  # the wall clock went back: the check is not from the future
        e = ops.effective(f, ops.mono())
        self.assertTrue(e["ok"])
        self.assertLess(e["age_s"], 5)
        e = ops.effective(f, ops.mono() + ops.STALE_AFTER + 1)
        self.assertIsNone(e["ok"])
        self.assertIn("not known now", e["why"])
        f["checks"][-1]["ok"], f["checks"][-1]["error"] = None, "boom"
        self.assertIn("boom", ops.effective(f, ops.mono())["why"])

    def test_restart_reconciles_from_wall_time(self):
        now = 10_000.0
        self.assertEqual(ops.remaining({"since": now - 10, "until": now + 20, "seconds": 30}, now), (20, ""))
        left, note = ops.remaining({"since": now - 10, "until": now + 9999, "seconds": 30}, now)
        self.assertEqual(left, 30)  # never more than its timer
        left, note = ops.remaining({"since": now + 600, "until": now + 630, "seconds": 30}, now)
        self.assertEqual(left, 0)
        self.assertIn("clock went back", note)
        self.assertEqual(ops.remaining({"since": now - 100, "until": now - 70, "seconds": 30}, now)[0], 0)

    def test_restart_after_the_clock_went_back_reverts_at_once(self):
        self.inject(kind="pause", seconds=60)
        ops.FAULTS.clear()
        self.shifted(-600)
        ops.startup()
        f = ops.FAULTS[f"{P}-bookie-3"]
        self.assertEqual(ops.due(ops.FAULTS, ops.mono()), [f"{P}-bookie-3"])
        self.assertIn("clock went back", f["errors"][-1])
        self.assertIsNone(ops.fault_view(f, ops.mono())["effective"]["ok"])  # not read back since the restart


if __name__ == "__main__":
    unittest.main()
