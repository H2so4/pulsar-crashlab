"""A stream message in the lab's shape, for running the page's own renderers under node
(tests/run_page.js). Not cluster data: every value is set by the test that uses it, and each test
changes only the readings it is about.

    page(code)       run lab.html's whole script in the test DOM, then `code`; returns its JSON value
    message(t)       a full stream message holding one frame at time t, every reading current
"""

import copy
import json
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
LAB_HTML = HERE.parent / "pulsarlab" / "static" / "lab.html"
RUNNER = HERE / "run_page.js"

SOURCES = {"zookeeper": 3, "admin": 4, "bookie ports": 3, "bookie registry": 6, "ledger metadata": 10,
           "bookie nodes": 15, "versions": 40, "faults": 4}


# C35: the lab process's incarnation and the tick counter its frames and series points carry
INC = "lab-1700000000-1"


def seq_of(t: float) -> int:
    """A tick's seq for a fixture frame or point at wall time t (strictly increasing with t here; the lab's
    own counter does not follow the wall clock)."""
    return int(round(t * 1000))


def page(code: str):
    out = subprocess.run(["node", str(RUNNER), str(LAB_HTML)], input=code, capture_output=True, text=True, timeout=60)
    if out.returncode:
        raise AssertionError(out.stderr[-2000:])
    return json.loads(out.stdout)


def feed(msg: dict) -> str:
    """JS that sends msg through the page's stream handler, as the EventSource would."""
    return f"receive({json.dumps(json.dumps(msg))});\n"


def message(t: float = 1000.0) -> dict:
    # read_at (C1): when the source's latest successful read completed, exact; age is rounded for display
    sources = {k: {"age": 0.3, "read_at": t - 0.3, "stale": False, "every": 1, "stale_after": v, "err": "", "what": k}
               for k, v in SOURCES.items()}
    read = {"read_at": t - 0.5, "error": None}
    # C19: the partition-to-bundle mapping's own read (completion) and error
    partition = {"n": 0, "bundle": "0x00000000_0x80000000", "bundle_read_at": t - 0.4, "bundle_err": None, "state": "owned", "owner": "broker-1", "last_owner": "broker-1",
                 "ownership_read_at": t - 0.4, "claim_read_at": t - 0.4, "lock_known": True, "lock_listed": True,
                 "lock_owner": "broker-1", "lock_owner_id": "192.0.2.1:8080", "lock_read_at": t - 0.6, "claim_lock_gap_s": None,
                 "current_ledger": 7, "current_ledger_why": None,
                 # the newest ledger's metadata (C2: ledger_read_at is when that read completed; C3: kept as
                 # it was, with ledger_error, when a re-read fails)
                 "ledger": 7, "ledger_state": "OPEN", "ledger_read_started": t - 1.2, "ledger_read_at": t - 1,
                 "ledger_error": None, "ensemble_changes": 0,
                 "fresh": True, "stats_read_at": t - 0.4, "stats_from": "broker-1", "stats_error": None,
                 "rate_in": 5.0, "rate_out": 5.0, "backlog": 0, "publishers": 1, "consumers": 1, "unacked": 0, "blocked": False,
                 "subs": [{"name": "consumer-1", "permits": 90, "unacked": 0, "blocked": False}],
                 "subs_read_at": t - 0.4, "subs_generated_after": t - 5, "subs_error": None,
                 "ensemble": ["bookie-1"]}
    bundles = [{"range": "0x00000000_0x80000000", "state": "owned", "owner": "broker-1", "lock_known": True,
                "lock_owner": "broker-1", "lock_read_at": t - 0.6, "claim_read_at": t - 0.4},
               {"range": "0x80000000_0xffffffff", "state": "unowned", "owner": None, "lock_known": True,
                "lock_owner": None, "lock_read_at": t - 0.6, "claim_read_at": t - 0.4}]
    zk_members = [{"name": f"zk{i}", "reachable": True, "serving": True, "state": "follower" if i != 3 else "leader",
                   "role": "follower" if i != 3 else "leader", "zxid": "0x1", "epoch": 1, "counter": 1, "connections": 3,
                   "znodes": 100, "ephemerals": 9, **read,
                   # srvr's numbers and mntr's ephemerals, each dated by its own read (finding 6, round 8 #13)
                   "stats_read_at": t - 0.5, "ephemerals_read_at": t - 0.55} for i in (1, 2, 3)]
    # C25 as lab.read_conns produces it: a listed session carries the member that listed it and that
    # read's completion; the aggregate carries the earliest completed list, the members read (a list)
    # and the error
    # C34: the span the lists were read over (conns_from, the earliest list's start; conns_to, the latest
    # completion), on the zookeeper view, the registry and each registration
    span = {"conns_from": t - 0.48, "conns_to": t - 0.41}
    listed = {"connected": True, "connected_by": "zk3", "connected_at": t - 0.45, **span}
    conns = {"conns_read_at": t - 0.45, "conns_started_at": t - 0.48, "conns_member": ["zk3"], "conns_err": None, **span}
    regs = {"broker-1": {"expire": t + 20, "sid": "0x1", **listed, "bundles": []},
            "broker-2": {"expire": t + 20, "sid": "0x2", **listed, "bundles": []}}
    registry = {"from": "zk3", "read_at": t - 0.5, "error": None, "connected_error": None, **conns,
                "brokers": [{"name": "broker-1", "id": "192.0.2.1:8080", "session": "0x1", "expire": t + 20, **listed}],
                "bookies": [], "bookies_readonly": [], "bundles": []}
    bookie = {"name": "bookie-1", "state": {"mode": "RW", "running": True, "shutting_down": False, **read},
              "adds": {"total": 100, "per_s": 4.0, "window_s": 5.0, **read},
              "disk": {"free_bytes": 2 ** 33, "total_bytes": 2 ** 34, **read}}
    ledgers = [{"n": 0, "current_ledger": 7, "current_ledger_why": None, "current_ledger_read_at": t - 1, "ledger_count": 1,
                "ledgers_seen": 1, "unresolved": 0, "read_at": t - 1, "error": None, "unread": None,
                "ledgers": [{"id": 7, "state": "OPEN", "open": True, "E": 1, "Qw": 1, "Qa": 1, "entries": None, "size": None,
                             "segments": [{"first_entry": 0, "bookies": ["bookie-1"], "bookie_ids": ["192.0.2.3:3181"]}],
                             "read_at": t - 1, "error": None}],
                "cursors": []}]
    client = {"status": "running", "alive": True, "crashed": None, "connected": True, "conn_read_at": t - 0.2,
              "conn_err": None, "reconnects": 0, "down_secs": 0, "sent": 10, "acked": 10, "errors": 0, "recv": 10,
              "dups": 0, "ooo": 0, "reordered": 0, "dup_reordered": 0, "redelivered": 0, "unclassified": 0, "last_error": "", "parts_seen": [0],
              "ended": False, "stopping": False, "close": None, "unclosed": 0, "fenced": None}
    frame = {"t": t, "inc": INC, "seq": seq_of(t), "mode": "direct", "sub_type": "Key_Shared", "keys": {}, "trace": None, "samples": [], "quorum": None,
             "run": None,
             "cluster": {"brokers": ["broker-1", "broker-2"], "bookies": ["bookie-1"],
                         # C5: the partition list as a whole, and each admin list's own read (readings)
                         "inventory": {"partitions_known": True, "count": 1, "error": None, "read_at": t - 0.4},
                         # C17: reachable true/false(refused)/null, with the connect error in reachable_err
                         # C18: each fact with its own read (wall completion) and error
                         "bookie_facts": {"bookie-1": {"reachable": True, "reachable_err": None, "registered": True,
                                                       "port_read_at": t - 0.3, "port_err": None, "port_age_s": 0.3,
                                                       "rw_read_at": t - 0.5, "rw_err": None, "rw_age_s": 0.5}},
                         "backlog_precise": True,  # C21
                         "down": {}, "orphans": {}, "broker_errors": {}, "bundles": bundles, "partitions": [partition], "error": None,
                         "zk": {"up": True, "quorum": True, "leader": "zk3", "znodes": 100, "leader_stats_read_at": t - 0.5, "members": zk_members,
                                "regs": regs, "regs_at": t - 0.5,
                                # C25: the connection lists' own read, separate from the dump's
                                **conns},
                         "internals": {"bookies": [bookie], "zk_members": zk_members, "zk_registry": registry,
                                       "ledgers": ledgers, "disk_scope": "/pulsar/data"},
                         "readings": {k: {"read_at": t - 0.4, "error": None} for k in ("bundle_ranges", "part_bundle", "partition_count")},
                         "sources": sources, "faults": []},
             "clients": [{**client, "name": "producer-1", "role": "producer", "inflight": 3, "flow": {"0": 5.0}},
                         {**client, "name": "consumer-1", "role": "consumer", "inflight": 0, "flow": {"0": 5.0},
                          "assigned": [0], "assigned_generated_after": t - 5}]}
    # C32: the message's age_s, lab-monotonic seconds from its newest frame's measurement to when it was built
    # C35: the message's inc, the seq of the last frame it carries, and age_seq, the frame age_s describes
    return {"full": True, "age_s": 0.05, "inc": INC, "seq": seq_of(t), "age_seq": seq_of(t), "workload": {"mode": "direct", "producers": 1, "consumers": 1, "rate": 5, "sub_type": "Key_Shared",
                                       "work_ms": 0, "conversations": 10, "seed": 0},
            "limits": {}, "sub_types": ["Key_Shared"], "url": "pulsar://192.0.2.1:6650", "cluster_name": "lab",
            "receiver_queue": 100, "max_pending": 1000, "session_timeout": 30, "ops": True, "samples_per_sec": 2,
            "samples_mismatched": 0, "samples_mismatched_fields": {"epoch": 0, "key": 0, "seq": 0},
            "versions": None, "producer_config": {"batching_enabled": False},
            "delivery": {"epoch": "e1", "attempted": 10, "acked": 10, "rejected": 0, "ambiguous": 0, "pending": 0,
                         "received": 10, "acked_received": 10, "unreceived": 0, "processed": 10, "unprocessed": 0,
                         "dup_deliveries": 0, "reordered": 0, "dup_reordered": 0,
                         # C31b: this epoch's deliveries the classifier did not check, and whether it checked all
                         "unclassified": 0, "classification_complete": True, "coverage": {"complete": True, "runs": 1, "max_runs": 10},
                         "fenced": 0, "fenced_deliveries": 0, "caveats_dropped": 0, "left_behind": []},
            "recon": {}, "experiments": [], "runs_store": {"dir": "/data"},
            "fault_options": {"kinds": ["stop", "kill", "pause", "delay", "loss", "isolate", "partition"],
                              "peers": ["brokers"], "actions": ["DROP"], "check_every": 5, "max_seconds": 300},
            "frames": [frame], "series": [], "events": []}


def with_frame(msg: dict, fn) -> dict:
    """A copy of msg whose frame fn changed (fn gets the frame and its cluster)."""
    m = copy.deepcopy(msg)
    fn(m["frames"][0], m["frames"][0]["cluster"])
    return m
