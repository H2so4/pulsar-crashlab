"""Client behavior lab for a multi-node Pulsar cluster on docker compose.

    python -m pulsarlab     # UI on http://$WEB_HOST:$WEB_PORT (default 127.0.0.1:8091)

Runs client apps, each with its own pulsar.Client like a separate service,
plus independent collectors (ZooKeeper, admin API, bookie ports, bookie registry, ledger
metadata), each on its own thread, so one that hangs only ages its own readings.
Scale or break the cluster from the page or a terminal and
watch how clients react: reconnects, publish latency, errors, redeliveries, ordering, and
who owns what.

The observer only reads. It never asks the cluster to look a topic up (an HTTP lookup of
an unowned bundle assigns it), so ownership it shows is what brokers report, not something
it caused. Pure logic lives in logic.py.

ZooKeeper sessions: the lab itself reads ZooKeeper only with four-letter words and opens no
ZooKeeper session of its own. The bookies' HTTP service, which the compose file enables so the
lab can read them, is not session-free: in the BookKeeper version Pulsar 4.0.14 declares, that
service builds an admin client at bookie startup whose metadata driver holds its own ZooKeeper
connection. That happens once per bookie start, not per poll, and exists whether or not the lab
polls; it is not verified against the running image here, so the observation setup is not
claimed to add no session to what the ZooKeeper view shows.

Environment:
    LAB_CLUSTER       Pulsar cluster name (default lab)
    PULSAR_ADMIN_URL  admin REST base (default http://localhost:8080)
    LAB_DIRECT_URL    pulsar:// URL clients use in direct mode (default pulsar://broker:6650)
    LAB_PROXY_URL     pulsar:// URL clients use in proxy mode (default pulsar://proxy:6650)
    BOOKIE_HOST       first bookie to ask for the bookie list (default bookie), HTTP on :8000
    SESSION_TIMEOUT   seconds (default 30): the session ring's scale only while no broker's runtime
                      configuration gives its session timeout; shown as assumed, never as read (C24)
    ZK_HOSTS          ZooKeeper members, host:port comma-separated, read only with four-letter
                      words: mntr and srvr on every member, dump on the leader, cons on serving
                      members (default zk1:2181,zk2:2181,zk3:2181)
    LAB_OPS_URL       the ops helper that runs the buttons, faults and version reads
    LAB_DATA_DIR      where guided experiment runs are kept, one JSON file each (default /data/runs)
    WEB_HOST, WEB_PORT  where the UI listens (default 127.0.0.1, 8091)
"""

import hashlib
import http.client
import io
import json
import logging
import math
import os
import platform
import queue
import re
import secrets
import socket
import threading
import time
import urllib.error
import zlib
import urllib.request
from importlib.metadata import version as pkg_version
from urllib.parse import parse_qs, urlencode, urlparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import NamedTuple

import pulsar

from .admin import NO_REDIRECT, Admin
from .convo import Ledger, Picker, classified, classify_failure, conv_id
from .runs import Busy, Records, Runner, Store, delivery_evidence
from .samples import Sampler
from . import logic
from .logic import (post_allowed, CONFLICT, OWNED, UNKNOWN, Incarnations, Names, ZkReplyError, bookie_facts,
                    bookie_mode, broker_stats_consumers, bundle_states, cons_sessions, counter_rate, ensemble_for_entry,
                    freshness, held_bundles, ledger_summary, ledger_tags, ledger_view, lite, managed_ledger_name,
                    owner_events, parse_jars, parse_mntr, parse_srvr, parse_srvr_stats, parse_version_metrics,
                    parse_zk_dump, partition_ledgers, partition_state, partition_stats, pct, per_second, process_start,
                    short_name, snapshot_seen, topic_metrics, write_set, zk_quorum, zk_registrations, zk_stats, zk_tree)

STATIC = Path(__file__).parent / "static"
MANUAL = "a request to the lab's API (the page or a script)"


ADMIN_STALE = 4.0  # seconds: the admin source's stale_after, and the oldest backlog a total may use


def total_backlog(parts: list, inventory: dict | None, now_mono: float | None = None, max_age: float = ADMIN_STALE):
    """The subscription backlog over all partitions, or None unless the partition inventory is
    complete and every partition's backlog was read from its owner within max_age seconds (a hung
    collector leaves old readings in place)."""
    return logic.total_backlog(parts, inventory, time.monotonic() if now_mono is None else now_mono, max_age)


def inventory_view(reading: dict | None, count: int | None) -> dict:
    """The partition inventory (contract C5) from the latest partition-count sub-reading: known only
    when that read succeeded; count is what it read (None otherwise); read_at is its last success."""
    r = reading or {}
    known = r.get("read_at") is not None and not r.get("error") and type(count) is int
    return {"partitions_known": known, "count": count if known else None,
            "error": None if known else (r.get("error") or "the partition count was never read"),
            "read_at": r.get("read_at"), "read_mono": r.get("read_mono")}


UNREAD_INVENTORY = {"partitions_known": False, "count": None, "error": "the partition count was never read",
                    "read_at": None, "read_mono": None}


def drain_inventory(cluster: dict, acked_parts: set) -> tuple[int | None, str, set]:
    """The topic's backlog from one admin pass, only if that pass read a complete inventory:
    the partition count read successfully in it, every partition that acknowledged a send of the
    epoch within that count, and every partition's backlog read from its owner in that pass.
    -> (backlog, '', brokers whose /metrics gave it) or (None, why, set())."""
    if cluster.get("error"):
        return None, f"the admin pass failed ({cluster['error']})", set()
    pc = (cluster.get("readings") or {}).get("partition_count")
    if not pc or pc.get("error") or pc.get("read_at") is None:
        why = (pc or {}).get("error") or "never read"
        return None, f"the partition count was not read in that pass ({why}), so the inventory may be incomplete", set()
    parts = cluster.get("partitions") or []
    if not parts:
        return None, "that pass listed no partitions", set()
    count = len(parts)
    outside = sorted(acked_parts - set(range(count)), key=repr)
    if outside:
        return None, (f"partitions {outside} acknowledged sends but are not in the {count} partitions read, "
                      "so the inventory is incomplete"), set()
    unread = [p["n"] for p in parts if not p.get("fresh") or p.get("backlog") is None or p.get("stats_error")
              or not p.get("stats_from")]
    if unread:
        return None, f"the backlog of partitions {unread[:16]} was not read from their owners in that pass", set()
    return sum(p["backlog"] for p in parts), "", {p["stats_from"] for p in parts}


URLS = {"direct": os.environ.get("LAB_DIRECT_URL", "pulsar://broker:6650"),
        "proxy": os.environ.get("LAB_PROXY_URL", "pulsar://proxy:6650")}
CLUSTER = os.environ.get("LAB_CLUSTER", "lab")
BOOKIE_HOST = os.environ.get("BOOKIE_HOST", "bookie")
OPS_URL = os.environ.get("LAB_OPS_URL", "")  # the ops helper behind the buttons
# Names besides IP addresses and localhost the UI may be reached by ("lab.example" exact, ".example" suffix)
ALLOWED_HOSTS = tuple(h.strip() for h in os.environ.get("LAB_ALLOWED_HOSTS", "").split(",") if h.strip())
# Read with four-letter words (mntr, srvr, dump, cons), never written.
ZK_HOSTS = [h.strip() for h in os.environ.get("ZK_HOSTS", "zk1:2181,zk2:2181,zk3:2181").split(",") if h.strip()]
# C51: a ZooKeeper member's wall stamps' lab-monotonic twins, and the ages zk_view publishes from them
ZK_MEMBER_MONO = ("read_mono", "mntr_read_mono", "srvr_read_mono", "stats_read_mono", "ephemerals_read_mono")
ZK_MEMBER_AGES = tuple((m, m.replace("_mono", "_age_s")) for m in ZK_MEMBER_MONO)
# The ZooKeeper view's connection-list fields (Lab.read_conns, contract C25; conns_read_mono: C51)
CONNS_KEYS = ("conns_read_at", "conns_read_mono", "conns_started_at", "conns_started_mono", "conns_member",
              "conns_err", "conns_from", "conns_from_mono", "conns_to", "conns_to_mono")
# C54: the connection lists' span (and its start) as lab-monotonic ages, on the zookeeper view,
# the registry and each registration; connected_age_s dates the observation that listed the session
CONNS_SPAN_AGES = (("conns_started_mono", "conns_started_age_s"), ("conns_from_mono", "conns_from_age_s"),
                   ("conns_to_mono", "conns_to_age_s"))
REG_AGES = (("connected_mono", "connected_age_s"), ("conns_from_mono", "conns_from_age_s"),
            ("conns_to_mono", "conns_to_age_s"))
# The session ring's scale when no broker's runtime configuration gave its session timeout
# (logic.session_timeout_conf): a lab setting, published as source "assumed" (contract C24).
SESSION_TIMEOUT = int(os.environ.get("SESSION_TIMEOUT", "30"))
NS, TOPIC_NAME, SUB = "lab/demo", "orders", "lab"
TOPIC = f"persistent://{NS}/{TOPIC_NAME}"
SUB_TYPES = ("Shared", "Key_Shared", "Failover", "Exclusive")
DATA_DIR = os.environ.get("LAB_DATA_DIR", "/data/runs")
RECON_KEYS = 1000  # message ids per finding a reconciliation hands to the message records
DRAIN_S, STILL_S = 120, 20  # a drain gives up after this long, or once nothing moved for STILL_S
BARRIER_S = 5  # how long a producer may take to acknowledge a pause (it is between two sends)
# A consumer's connection observation older than this (lab monotonic) does not show it connected when
# a drain is judged (drain_gap); the tick observes every client once a second. Same bound as runs'.
DRAIN_CONN_FRESH_S = 6.0
HANDOVER_S = 40  # producer count change: wait this long for in-flight sends (send timeout is 30 s)
JOIN_S = 45  # how long a stopped app may take to flush and close before it is left behind, fenced
# ooo: every delivery that came after a later message of its conversation; of those, reordered were
# first deliveries (the contract's order) and dup_reordered repeated deliveries. ooo = their sum.
SERIES_KEYS = ("acked", "errors", "recv", "recv_errors", "dups", "ooo", "reordered", "dup_reordered", "redelivered")
# Counted per point (counts) but given no rate (contract C31). unclassified: deliveries received (in
# recv) that the anomaly classifier (Ledger.received) did not check: past the accounting limit
# ("untracked"), of another epoch or an unknown conversation ("foreign"), or any other unchecked
# path. While it is above 0 the anomaly counts (dups, ooo, reordered, dup_reordered) of that
# interval are lower bounds: anomalies_lower_bound.
COUNT_ONLY_KEYS = ("unclassified",)
# the classifier's own outputs: lower bounds whenever unclassified > 0 (C31)
ANOMALY_KEYS = ("dups", "ooo", "reordered", "dup_reordered")
LIMITS = {"producers": (0, 8), "consumers": (0, 8), "rate": (1, 2000), "work_ms": (0, 1000),
          "conversations": (1, 200000), "seed": (0, 999999)}
# The wheel's ticks: the first 64 conversation IDs (conv_id(0) .. conv_id(63)), a fixed choice, not
# a measured ranking; each is drawn once a delivery of it has been observed (keys: its partition and
# consumer at the latest such delivery).
KEYS = 64
WHEEL_KEYS = {conv_id(i) for i in range(KEYS)}
HISTORY = 300  # seconds of series and map frames kept
# Real messages followed end to end and drawn on the map, at most this many a second.
CLIENT_VERSION = pkg_version("pulsar-client")
SAMPLES_PER_SEC = float(os.environ.get("LAB_SAMPLES_PER_SEC", "8"))
RECEIVER_QUEUE, MAX_PENDING = 100, 2000  # consumer receiver_queue_size, producer max_pending_messages (per partition)
# The producer settings, passed as given to create_producer and reported in meta.producer_config.
# Batching is off (the pinned client's default, stated explicitly): each message is its own entry,
# so ledger entry ids and the sampled messages map one to one, and Key_Shared needs no key-based
# batching to keep a key on one consumer.
PRODUCER_CONFIG = {"send_timeout_millis": 30000, "block_if_queue_full": False, "max_pending_messages": MAX_PENDING,
                   "batching_enabled": False}
LOCK_MAX_AGE = 6.0  # s: a ZooKeeper dump older than this does not decide whether a claim holds its lock
LOCK_FIELDS = ("claim_read_at", "claim_read_mono", "lock_known", "lock_listed", "lock_owner", "lock_owner_id",
               "lock_read_at", "lock_read_mono", "lock_err",
               "claimed_by", "lock_last",
               "claim_lock_gap_s")  # logic.lock_check's comparison of a claim with its lock
BUNDLE_REFRESH = 10  # observer ticks between partition -> bundle refreshes (bundles can split)
LEDGERS_KEPT = 4  # per partition in each frame: newest ledgers
LEDGER_READS_PER_PASS = 400  # ledger metadata reads per ledger pass, shared fairly by the three queues
LEDGER_RETRY_S, LEDGER_RETRY_MAX_S = 3.0, 60.0  # backoff of a failed or unplaceable ledger read (doubles)
LEDGER_RETRY_DOUBLINGS = math.ceil(math.log2(LEDGER_RETRY_MAX_S / LEDGER_RETRY_S))  # past this the cap holds
LEDGER_CATALOG_MAX = 50000  # newest ledgers kept classified; older ones are counted as beyond retention
TOPIC_PREFIX = f"persistent://{NS}/{TOPIC_NAME}-partition-"
CLOSE_RETRY_S = 10  # how often an app's failed client close is tried again (running or removed)
UNCLOSED_MAX = 2  # an app creates no new client while this many earlier ones could not be closed
TRACE_DELIVERIES = 8  # later deliveries of the traced message kept, each with its own acknowledgement
# Why a delivery's send-to-receive latency was not measured (meta delivery.e2e_unmeasured counts each):
# sent by another lab process (its monotonic clock is not this one's), sent without a monotonic stamp,
# or this process's monotonic clock reads earlier than the stamp.
E2E_REASONS = ("foreign_process", "no_monotonic_stamp", "clock_went_backwards")
DOCKER_MAX_AGE = 30.0  # s: the oldest container inspection (ops /versions) that binds a broker to its container
PRECISE_TTL_S, PRECISE_RETRY_S = 60.0, 5.0  # re-read a broker's backlog precision setting; retry a failed read
MAX_BODY, MAX_DEPTH = 64 * 1024, 16  # a POST body: bytes, JSON nesting (every request the page sends is far smaller)
REQUEST_TIMEOUT_S = 15  # s: an absolute deadline: a request's line, headers and body must all arrive within this
STREAM_SEND_S = 60  # s: an event-stream client that takes longer than this to accept one message is dropped

ML_PREFIX = managed_ledger_name(NS, f"{TOPIC_NAME}-partition-")  # this topic's managed ledgers
# What a bookie's freeSpace/totalSpace measure here: every container's volume sits on the same disk.
DISK_SCOPE = "ledger directories of the bookie: a container volume on the one host disk all containers share"
# Client library log lines worth surfacing: where clients connect, and why they move.
LOG_HINTS = ("Created producer on broker", "Created consumer on broker",
             "Broker notification", "Closed connection", "Reconnect", "Schedule reconnection",
             "Disconnected", "Error", "error", "Topic was terminated", "Partitions number")

name_of = Names()


def zk_word(cmd: str, host_port: str, timeout: float = 1.0) -> str:
    """Send a ZooKeeper four-letter word and read the reply until the server closes."""
    host, _, port = host_port.rpartition(":")
    with socket.create_connection((host, int(port)), timeout) as s:
        s.settimeout(timeout)
        s.sendall(cmd.encode())
        chunks = []
        while chunk := s.recv(65536):
            chunks.append(chunk)
    return b"".join(chunks).decode(errors="replace")


def _clock(t) -> str:
    """A wall time for an event message, or "at an unknown time"."""
    return f"at {time.strftime('%H:%M:%S', time.localtime(t))}.{int(t % 1 * 10)}" if logic.finite(t) else "at an unknown time"


REDIRECTS = (301, 302, 303, 307, 308)


def ops_containers() -> dict:
    """The ops helper's /versions reply, checked to carry a containers list of named entries."""
    got = http_json(f"{OPS_URL}/versions", timeout=30)
    if not isinstance(got, dict) or not isinstance(got.get("containers"), list) or not all(
            isinstance(c, dict) and isinstance(c.get("name"), str) for c in got["containers"]):
        raise ValueError("versions reply has no containers list")
    return got


def open_no_redirect(req, timeout: float):
    """urlopen that never follows a redirect: every request the lab makes goes to the server it
    names. A broker redirecting an admin read to another (its bundle's owner, say) would make the
    lab's read reach a server it did not choose, and a redirect into a lookup can assign a bundle;
    a 3xx is an error (RuntimeError naming where it pointed)."""
    try:
        return NO_REDIRECT.open(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        if e.code in REDIRECTS:
            e.close()
            raise RuntimeError(f"HTTP {e.code}: redirected to {(e.headers.get('Location') or '?')[:200]}; "
                               "redirects are not followed") from None
        raise


def http_json(url, timeout=3.0):
    """A GET's JSON body; NaN/Infinity are refused, redirects never followed. An empty body is
    None: callers validate the shape, so None is never read as an empty answer."""
    with open_no_redirect(url, timeout) as r:
        return logic.loads_strict(r.read() or b"null")


class SendAge:
    """An age measured when the message holding it is serialized (contract C54: client_log.age_s):
    lab-monotonic seconds from mono (a capture) to the end of serialization. to_json writes a
    placeholder token unique to this object; fill_send_ages replaces it with the age once the
    whole message is serialized, and resolve_send_ages with the age now for callers that do not
    serialize."""
    __slots__ = ("mono", "token")

    def __init__(self, mono: float | None):
        self.mono, self.token = mono, f"\x00send-age:{secrets.token_hex(8)}"

    def age(self) -> float | None:
        return age_since(self.mono)


def _json_default(o):
    if isinstance(o, (set, frozenset)):
        return sorted(o)
    if isinstance(o, SendAge):
        return o.token
    return str(o)


# Where a message may hold a SendAge: client_log.age_s (C54) and, in a live run's GET answer, its
# snap_age_s (C53b: the capture of its distances).
SEND_AGE_PATHS = (("client_log", "age_s"), ("snap_age_s",))


def _send_ages_of(msg) -> list:
    """(path, SendAge) for each SEND_AGE_PATHS place in msg holding one."""
    out = []
    for path in SEND_AGE_PATHS:
        v = msg
        for k in path:
            v = v.get(k) if isinstance(v, dict) else None
        if isinstance(v, SendAge):
            out.append((path, v))
    return out


def fill_send_ages(body: bytes, msg) -> bytes:
    """body (to_json(msg)) with each SendAge placeholder (client_log.age_s, snap_age_s) replaced by
    the age measured now, after the serialization (C54, C53b)."""
    for _, a in _send_ages_of(msg):
        body = body.replace(json.dumps(a.token).encode(), json.dumps(a.age(), allow_nan=False).encode(), 1)
    return body


def resolve_send_ages(msg: dict) -> dict:
    """msg with each SendAge replaced by the age now: for callers that keep the dict."""
    for path, a in _send_ages_of(msg):
        if len(path) == 1:
            msg = {**msg, path[0]: a.age()}
        else:
            msg = {**msg, path[0]: {**msg[path[0]], path[1]: a.age()}}
    return msg


def served_run(rec: dict) -> dict:
    """A run record as GET /api/runs/{id} serves it (C53b). A live run's answer from Runner.get
    carries snap_mono, the lab-monotonic capture of its distances (phase_elapsed_s,
    deadline_in_s), never served: its snap_age_s becomes the age from that capture to the end of
    the reply's serialization (SendAge), so reassessing and serializing the record are counted.
    A record without one is served as it is."""
    if not isinstance(rec, dict) or "snap_mono" not in rec:
        return rec
    out = {k: v for k, v in rec.items() if k != "snap_mono"}
    m = rec["snap_mono"]
    out["snap_age_s"] = SendAge(m) if logic.finite(m) else None
    return out


def nonfinite_path(obj, path="$") -> str | None:
    """Where the first non-finite float is in obj, or None."""
    if isinstance(obj, float) and not math.isfinite(obj):
        return path
    items = obj.items() if isinstance(obj, dict) else enumerate(obj) if isinstance(obj, (list, tuple)) else ()
    for k, v in items:
        hit = nonfinite_path(v, f"{path}.{k}" if isinstance(obj, dict) else f"{path}[{k}]")
        if hit:
            return hit
    return None


def to_json(obj) -> bytes:
    """Strict JSON for the API and the event stream: a NaN or Infinity raises ValueError naming
    where it is, instead of reaching the page as invalid JSON."""
    try:
        return json.dumps(obj, allow_nan=False, default=_json_default).encode()
    except ValueError:
        raise ValueError(f"non-finite number at {nonfinite_path(obj)}") from None


def with_age(body: bytes, age: float | None) -> bytes:
    """A serialized JSON object with "age_s" (contract C32) added as its last member."""
    if not body.endswith(b"}"):
        raise ValueError("not a JSON object")
    return body[:-1] + (b',' if body != b"{}" else b"") + b'"age_s":' + to_json(age) + b"}"


ADMIN_OK = (200, 204)  # the statuses Admin.call accepts by default


def action_record(kind: str, scope: str, target, accepted: bool | None = None, status: int | None = None,
                  **extra) -> dict:
    """Contract C46: the structured form of an action event (Lab.event's action). kind: what was
    asked ("unload", "add_partition", "reconcile", an ops helper path's verb such as "fault",
    "restore", "reset", "op", "ack"; "fault_ended" for a fault the helper no longer lists);
    scope: what kind of thing it acted on ("namespace", "partition", "topic", "workload", "fault",
    "cluster", ...); target: which one (the namespace, the partition number, the topic, a fault
    label; None when the scope has only one); accepted: true when the API answered that it
    accepted the request (2xx), false when it refused (status says with what), None when no answer
    came (whether it arrived is unknown) or when the entry is an observation, not a request
    (fault_ended); status: the HTTP status, None without one. Acceptance is the API's answer, never
    an observation of what followed. extra: kind-specific keys (e.g. topic, count_from, count_to,
    instance, origin path)."""
    return {"kind": kind, "scope": scope, "target": target, "accepted": accepted, "status": status, **extra}


# The ops helper's top-level saturation marks (a count that stopped at its bound: the true count is
# at least it), forwarded with the faults options; per-fault, per-history-entry and store marks
# travel inside faults, history and store unchanged.
FAULT_OPTION_SATURATED = ("history_dropped_saturated", "journal_dropped_saturated")

OPS_ACTION_KIND = {"/op": "op", "/fault": "fault", "/restore": "restore", "/reset": "reset",
                   "/unresolved/ack": "ack"}


def ops_action_record(path: str, req: dict) -> dict:
    """C46 for a request forwarded to the ops helper: kind from its path (op, fault, restore,
    reset, ack); scope the kind of target it names (req "what": broker, bookie, zookeeper, ...;
    "all" for restore-all; "cluster" for reset; "obligation" for an acknowledgement); target the
    fault label it names (e.g. "broker-1", "zk2"), the obligation id, or None. op, fault_kind,
    seconds, count, members, expect_id, instance: as requested, when given."""
    kind = OPS_ACTION_KIND.get(path, path.strip("/") or "op")
    what, n = req.get("what"), req.get("n")
    if path == "/reset":
        scope, target = "cluster", None
    elif path == "/unresolved/ack":
        scope, target = "obligation", req.get("id")
    elif req.get("all"):
        scope, target = "all", None
    elif isinstance(what, str):
        n = 1 if n is None else n
        scope, target = what, f"zk{n}" if what == "zookeeper" else f"{what}-{n}"
    else:
        scope, target = "unknown", None
    extra = {k: v for k, v in (("op", req.get("op")), ("fault_kind", req.get("kind") if path == "/fault" else None),
                                ("seconds", req.get("seconds")), ("count", req.get("count")),
                                ("members", req.get("members")), ("expect_id", req.get("expect_id")),
                                ("instance", req.get("instance"))) if v is not None}
    return action_record(kind, scope, target, path=path, **extra)


def fault_ending_msg(f: dict, h: dict | None, seen_at, listed_at) -> str:
    """The event for a fault no longer listed by the ops helper (audit 9 #14). f: the fault as last
    listed; h: its history entry, joined by its immutable instance (contract C15), or None.
    seen_at: when the read that no longer listed it completed; listed_at: when the read that last
    listed it completed (the ops helper's wall clock, as both reads state).

    The requested duration (seconds) is reported as requested, never as how long it ran. How long
    it ran comes only from the retained history entry: its since and ended_at (the ops helper's
    wall clock, so a clock step between them would show in the difference; overdue_s is the
    helper's own monotonic measure). Without one, the text says when the disappearance was observed
    and that how and when it ended, and how long it ran, are not known."""
    secs = f.get("seconds")
    asked = f"requested for {shown_s(secs)}" if logic.finite(secs) else "no requested duration recorded"
    head = f"{f['label']}: {f.get('kind')} ({asked})"
    if h is None:
        why = ("its instance is not recorded, so no history entry can be joined to it"
               if not isinstance(f.get("instance"), str) or not f["instance"]
               else f"the ops helper's history has no entry for its instance {f['instance']}")
        return (f"{head} is no longer listed by the read completed {_clock(seen_at)} (last listed by the read "
                f"completed {_clock(listed_at)}; the ops helper's clock): {why}; how and when it ended, and how "
                "long it ran, are not known")
    how = h.get("ended") or "ended (how not recorded)"
    how = "reverted by the watchdog" if how == "expired" else how
    since, end = h.get("since"), h.get("ended_at")
    if logic.finite(since) and logic.finite(end) and end >= since:
        # C57: two wall stamps give no elapsed time (a wall step moves either); the history has no
        # monotonic length, so the times are shown and the length is said to be unknown
        ran = (f"ran from {_clock(since).removeprefix('at ')} to {_clock(end).removeprefix('at ')} by the ops "
               "helper's wall clock; how long it ran is not measured (no monotonic length is recorded)")
    else:
        ran = (f"ended {_clock(end)}" if logic.finite(end) else "when it ended is not recorded") + \
            "; how long it ran is not known"
    late = h.get("overdue_s")
    late = (f"; {shown_s(late)} past its timer's deadline (the ops helper's monotonic clock)"
            if logic.finite(late) and late > 0 else "")
    return f"{head} ended: {how}; {ran}{late}"


def shown_s(v) -> str:
    """Seconds for an event message: nonzero never shown as 0 (logic.sig)."""
    return f"{logic.sig(v, 3):g}s"


def fault_endings(prev: dict | None, cur: dict) -> list:
    """The faults of the previous faults generation `prev` that the current one `cur` no longer
    lists, each with its event message (fault_ending_msg). Faults are told apart by their immutable
    instance (C15), so a fault replaced by another on the same label still ended; one without an
    instance falls back to its label. History is joined by instance only, never by label."""
    def inst(f):  # an instance is a non-empty string (C15); anything else is no instance
        return f.get("instance") if isinstance(f.get("instance"), str) and f["instance"] else None

    def key(f):
        return ("instance", inst(f)) if inst(f) else ("label", f["label"])
    now = {key(f) for f in cur["faults"]}
    labels_now = {f["label"] for f in cur["faults"]}
    hist = {inst(h): h for h in cur.get("history") or [] if inst(h)}
    out = []
    for f in (prev or {}).get("faults") or []:
        k = key(f)
        if k in now or (k[0] == "label" and f["label"] in labels_now):
            continue
        h = hist.get(inst(f)) if inst(f) else None
        # ended: how the history says it ended (C46's fault_ended), None without a joined entry
        out.append({**f, "msg": fault_ending_msg(f, h, cur.get("at"), (prev or {}).get("at")),
                    "ended": (h or {}).get("ended")})
    return out


def report_identity(rep: dict) -> bool | None:
    """Contract C41's identity, from the one implementation (runs.delivery_evidence, which the
    page's tests share through tests/c41_cases.json): False when any unreadable count is above 0
    or any identity flag is False; True only from an explicit flag with nothing against it."""
    return delivery_evidence(rep)["identity"]


def loss_established(report: dict) -> bool:
    """Contracts C37/C41: loss is established only when runs.delivery_evidence says so (drained,
    accounting complete and identity complete, each explicitly true, no contradiction)."""
    return delivery_evidence(report)["loss"] is True


def mono_age(mono, now_mono: float | None) -> float | None:
    """Seconds on the lab's monotonic clock from `mono` (a reading's own monotonic completion) to
    now_mono (a frame's capture): the *_age_s fields a frame carries, so the page ages a reading
    as this age plus the frame's own age (C32) and never subtracts two wall stamps. None when
    either is unknown. A reading stored after the frame's capture (its thread does not hold the
    lab lock) is at most a few milliseconds newer: 0, never negative. Not a wall-clock clamp:
    both times are on the same monotonic clock. Rounded to the nearest millisecond, so an age can
    read up to 0.5 ms younger or older than measured: not exact, and never a bound."""
    if now_mono is None or not logic.finite(mono):
        return None
    return round(max(0.0, now_mono - mono), 3)


def aged(d, now_mono: float | None, pairs: tuple) -> dict | None:
    """A copy of d with each (mono_key, age_key) of pairs added as age_key = mono_age(d[mono_key]).
    d itself is never changed (it may be a published generation's value); a non-dict is None."""
    if not isinstance(d, dict):
        return None
    return {**d, **{age: mono_age(d.get(m), now_mono) for m, age in pairs}}


def ledger_detail_view(detail, now_mono: float | None):
    """Contract C54: the ledger catalog's per-partition detail as of now_mono (a frame's capture),
    each reading aged from its own completion on the lab's monotonic clock: the partition's
    membership listing (read_age_s), its newest ledger's metadata read (current_ledger_read_age_s)
    and every chain entry and cursor (read_age_s). Null when the completion's monotonic time is
    unknown. Copies: the source's reading is never changed."""
    if not isinstance(detail, list):
        return detail
    out = []
    for d in detail:
        if not isinstance(d, dict):
            out.append(d)
            continue
        v = aged(d, now_mono, (("read_mono", "read_age_s"), ("current_ledger_read_mono", "current_ledger_read_age_s")))
        for k in ("ledgers", "cursors"):
            if isinstance(d.get(k), list):
                v[k] = [aged(x, now_mono, (("read_mono", "read_age_s"),)) if isinstance(x, dict) else x for x in d[k]]
        out.append(v)
    return out


def listing_failed(prev: dict, err: str, at: float, mono: float) -> dict:
    """The ledger catalog kept after a failed listing (audit 16 #5): prev (never changed) with the
    failure, and when it completed (wall and lab-monotonic), in its coverage (listing_error,
    listing_failed_at, listing_failed_mono) and in every partition's detail (listing_error). The
    last successful listing's own times (listed_at, read_at) stay: the catalog is that old."""
    out = dict(prev)
    if isinstance(prev.get("coverage"), dict):
        out["coverage"] = {**prev["coverage"], "listing_error": err, "listing_failed_at": at,
                           "listing_failed_mono": mono}
    if isinstance(prev.get("detail"), list):
        out["detail"] = [{**d, "listing_error": err} if isinstance(d, dict) else d for d in prev["detail"]]
    return out


# Contract C51: each partition's wall-stamped readings with the lab-monotonic twin they were taken
# with, published as *_age_s at a frame's (or a guided-run reading's) capture.
PARTITION_AGES = (("subs_generated_after_mono", "subs_generated_after_age_s"),
                  ("stats_read_mono", "stats_read_age_s"),  # stats_read_at: the owner's /metrics read
                  ("subs_read_mono", "subs_read_age_s"),  # subs_read_at: the owner's broker-stats read
                  ("ownership_read_mono", "ownership_read_age_s"),  # every broker's ownership answer in
                  ("claim_read_mono", "claim_read_age_s"),  # the claimant's own ownership reply
                  ("lock_read_mono", "lock_read_age_s"),  # the ZooKeeper dump (null unless lock_known)
                  ("bundle_lookup_mono", "bundle_lookup_age_s"),  # its latest successful bundle lookup
                  ("bundle_read_mono", "bundle_read_age_s"),  # the later of that and the ranges read
                  ("ledger_read_mono", "ledger_read_age_s"),  # its newest ledger's metadata read
                  # the ledger catalog's membership listing those ledger fields were drawn from (audit
                  # round 17, finding 4: a guided run gates current-ledger evidence on it, as the page does)
                  ("ledger_listed_mono", "ledger_listed_age_s"))
ORPHAN_AGES = (("since_mono", "since_age_s"), ("left_mono", "left_age_s"), ("done_mono", "done_age_s"))
BUNDLE_AGES = (("claim_read_mono", "claim_read_age_s"), ("lock_read_mono", "lock_read_age_s"))


def partition_view(p: dict, now_mono: float | None) -> dict:
    """One partition with its PARTITION_AGES, and its quorum's read_age_s (C54: the newest
    ledger's metadata read that gave E/Qw/Qa)."""
    v = aged(p, now_mono, PARTITION_AGES)
    if isinstance(p.get("quorum"), dict):
        v["quorum"] = aged(p["quorum"], now_mono, (("read_mono", "read_age_s"),))
    return v


def admin_view(c, now_mono: float | None) -> dict:
    """An admin generation's value (the cluster reading) for a frame captured at now_mono, with
    lab-monotonic ages (round 13, C51): each partition's PARTITION_AGES (subs_generated_after_age_s,
    the snapshot rebuild bound; stats_read_age_s, subs_read_age_s, ownership_read_age_s,
    claim_read_age_s, lock_read_age_s, bundle_lookup_age_s, bundle_read_age_s, ledger_read_age_s:
    each from the monotonic completion of the read its *_read_at dates, null when that is
    unknown), each bundle's claim_read_age_s and lock_read_age_s (bundles and bundle_states), each
    sub-reading's read_age_s (cluster.readings, kept with its error after a failed read),
    inventory.read_age_s, and (C57) down_age_s {label: seconds silent} from down_mono and each
    orphan's since_age_s, left_age_s and done_age_s. The value itself is never changed."""
    c = dict(c or {})
    if isinstance(c.get("partitions"), list):
        c["partitions"] = [partition_view(p, now_mono) if isinstance(p, dict) else p for p in c["partitions"]]
    if isinstance(c.get("bundles"), list):
        c["bundles"] = [aged(b, now_mono, BUNDLE_AGES) if isinstance(b, dict) else b for b in c["bundles"]]
    if isinstance(c.get("bundle_states"), dict):
        c["bundle_states"] = {r: aged(v, now_mono, BUNDLE_AGES) if isinstance(v, dict) else v
                              for r, v in c["bundle_states"].items()}
    if isinstance(c.get("readings"), dict):
        c["readings"] = {k: aged(v, now_mono, (("read_mono", "read_age_s"),)) if isinstance(v, dict) else v
                         for k, v in c["readings"].items()}
    if isinstance(c.get("inventory"), dict):
        c["inventory"] = aged(c["inventory"], now_mono, (("read_mono", "read_age_s"),))
    # C57: how long each silent broker has been silent, and each orphan's silence and wait, as of
    # the capture on the lab's monotonic clock (down / since / left_at / done_at stay wall times)
    if isinstance(c.get("down"), dict):
        dm = c.get("down_mono") if isinstance(c.get("down_mono"), dict) else {}
        c["down_age_s"] = {label: mono_age(dm.get(label), now_mono) for label in c["down"]}
    if isinstance(c.get("orphans"), dict):
        c["orphans"] = {k: aged(o, now_mono, ORPHAN_AGES) if isinstance(o, dict) else o
                        for k, o in c["orphans"].items()}
    return c


def age_since(mono: float | None) -> float | None:
    """Contract C32: lab-monotonic seconds from a frame's measurement to now (never negative);
    None when there is no measurement."""
    return None if mono is None else max(0.0, time.monotonic() - mono)


def retainable(obj: dict) -> dict:
    """obj as it may be kept in the series or the frames: strict JSON. A non-finite number that got
    in (a bad observation) is replaced by null where it is, each place named in "invalid", so one
    bad reading can neither reach the page as a number nor make every later stream message that
    carries the history unsendable."""
    try:
        json.dumps(obj, allow_nan=False, default=_json_default)
        return obj
    except ValueError:
        bad: list = []
        return {**_nulled(obj, "$", bad), "invalid": bad}


def _nulled(obj, path, bad):
    if isinstance(obj, float) and not math.isfinite(obj):
        bad.append(path)
        return None
    if isinstance(obj, dict):
        return {k: _nulled(v, f"{path}.{k}", bad) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_nulled(v, f"{path}[{i}]", bad) for i, v in enumerate(obj)]
    return obj


def http_text(url, timeout=3.0):
    """A GET's body as text; redirects never followed (open_no_redirect)."""
    with open_no_redirect(url, timeout) as r:
        return r.read().decode().strip().strip('"')


class Mutation:
    """Contract C29: what one /api change request is known to have changed, for its error reply's
    `mutated`. The handler's code marks explicitly when validation has finished and something may
    change (begins: before anything is sent, any local state changes or producers pause), when
    the lab knows it changed something (made), and what the ops helper said of its own work
    (helper: its C22 mutated). outcome(): False only for a failure before begins (or when the
    helper said false and the lab changed nothing itself); True when the lab knows it changed
    something or the helper said true; None otherwise. Never inferred from an exception's class
    or an HTTP status. One per request, on the handling thread (Mutation.current); code run
    outside a request (a guided run, the lab starting) has none, and the marks do nothing."""

    _local = threading.local()

    def __init__(self):
        self.begun, self.changed, self.helper = False, False, None

    @classmethod
    def current(cls) -> "Mutation | None":
        return getattr(cls._local, "m", None)

    def __enter__(self):
        Mutation._local.m = self
        return self

    def __exit__(self, *exc):
        Mutation._local.m = None
        return False

    def outcome(self) -> bool | None:
        if self.changed or self.helper is True:
            return True
        if not self.begun or self.helper is False:
            return False
        return None


def change_begins():
    """C29: validation is over; from here something may change (see Mutation)."""
    m = Mutation.current()
    if m is not None:
        m.begun = True


def change_made():
    """C29: the lab has changed something (sent a mutating request that was accepted, changed its
    own state, or paused producers)."""
    m = Mutation.current()
    if m is not None:
        m.begun = m.changed = True


def change_helper(mutated):
    """C29: the ops helper answered a forwarded request with an error saying mutated (C22)."""
    m = Mutation.current()
    if m is not None:
        m.begun, m.helper = True, mutated if mutated in (True, False) else None


class Generation(NamedTuple):
    """One publication of a source (contract C11), immutable: its value with the times of the
    successful read that produced it and the source's error, replaced as a whole under the lock,
    so a reader that takes one generation never pairs a value with another read's times.

    n: increases with every publication (a successful read, or a failure that changes the error
    or publishes a failure value); started_at/read_at: wall start and completion of the latest
    successful read (None before one); started_mono/ok_mono: the same on the monotonic clock;
    err: why the latest read failed, '' when it succeeded."""
    n: int
    value: object
    started_at: float | None
    read_at: float | None
    started_mono: float | None
    ok_mono: float | None
    err: str


class FailedRead(Exception):
    """A read that failed but has a value to publish with its error (the admin source's error
    frame: every ownership unknown). The source keeps the last successful read's times."""

    def __init__(self, value, err: str):
        super().__init__(err)
        self.value, self.err = value, err


class Source:
    """One collector on its own thread. A call that hangs stalls only this source: its last good
    reading stays, ages, and the UI greys what came from it once it is older than stale_after.
    Each read is published as one Generation (gen) under `lock`, the lab's lock."""

    def __init__(self, name: str, every: float, stale_after: float, fn, what: str, lock=None, value=None):
        self.name, self.every, self.stale_after, self.fn, self.what = name, every, stale_after, fn, what
        self.lock = lock if lock is not None else threading.RLock()
        self.gen = Generation(0, value, None, None, None, None, "")

    # the current generation's parts; a reader that needs two of them takes gen once instead
    value = property(lambda self: self.gen.value)
    ok_at = property(lambda self: self.gen.read_at or 0.0)
    ok_mono = property(lambda self: self.gen.ok_mono)
    err = property(lambda self: self.gen.err)

    def start(self):
        threading.Thread(target=self.run, daemon=True, name=self.name).start()
        return self

    def publish(self, value, ok: bool, err: str = "", started: tuple = (None, None)) -> Generation:
        """Replace the generation: a successful read (value, its start, completion now) or a failure
        (err, and value: the last one, or a failure value), keeping the last success's times."""
        with self.lock:
            g = self.gen
            if ok:
                self.gen = Generation(g.n + 1, value, started[0], time.time(), started[1], time.monotonic(), "")
            elif err != g.err or value is not g.value:
                self.gen = g._replace(n=g.n + 1, value=value, err=err)
            return self.gen

    def read_once(self) -> Generation:
        """One read, published as the next generation."""
        t0w, t0 = time.time(), time.monotonic()
        try:
            value = self.fn(self.gen.value)
        except FailedRead as e:
            return self.publish(e.value, ok=False, err=e.err[:200])
        except Exception as e:  # noqa: BLE001 - a failed read is a reading too: keep the last good one
            return self.publish(self.gen.value, ok=False, err=f"{type(e).__name__}: {e}"[:200])
        return self.publish(value, ok=True, started=(t0w, t0))

    def run(self):
        while True:
            t0 = time.monotonic()
            self.read_once()
            time.sleep(max(0.2, self.every - (time.monotonic() - t0)))

    def view(self, now: float, gen: Generation | None = None, now_mono: float | None = None) -> dict:
        """One generation (the current one by default) as the sources view shows it, aged at now_mono
        (a frame's capture on the lab's monotonic clock; now by default)."""
        g = self.gen if gen is None else gen
        mono = time.monotonic() if now_mono is None else now_mono
        fr = (freshness(g.ok_mono, mono, self.stale_after) if g.ok_mono is not None
              else freshness(0.0, now, self.stale_after))
        # read_at: exact wall time the latest successful read completed (contract C1); age is display
        return {**fr, "read_at": g.read_at, "read_started": g.started_at, "generation": g.n, "every": self.every,
                "stale_after": self.stale_after, "err": g.err, "what": self.what}


NOW = object()  # Lab.meta: no reference given, so now


class Lab:
    def __init__(self):
        self.lock = threading.RLock()
        self.admin = Admin()
        self.pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="observer")
        self.workload = {"mode": "proxy", "producers": 2, "consumers": 2, "rate": 2,
                         "sub_type": "Key_Shared", "work_ms": 0, "conversations": 5000, "seed": 1}
        self.draining = False  # a reconciliation is draining
        self.holds: set = set()  # why producers are paused now (reconcile, handover); empty: sending
        self.recon: dict = {"state": "idle", "epoch": None, "report": None, "previous": None}
        self.apps: list = []
        # One lifecycle change at a time: a workload change (stops and joins apps, may start an epoch)
        # and a reconciliation (pauses producers, drains) exclude each other. Held by the thread doing
        # the change; a reconciliation started from the API releases it from its own thread.
        self.lifecycle = threading.Lock()
        self.left: list = []  # apps removed but still running, or whose client close failed
        self.fenced_deliveries = 0  # deliveries a stopped or left-behind consumer refused (not counted, not acked)
        self.life = dict.fromkeys((*SERIES_KEYS, *COUNT_ONLY_KEYS), 0)  # since the lab started, never reset: the series' baseline
        self.fenced = 0  # callbacks of an earlier epoch's apps that arrived late and were not counted
        # deliveries whose send-to-receive latency was not measured, by why (e2e)
        self.e2e_unmeasured = dict.fromkeys(E2E_REASONS, 0)
        self.epochs = Incarnations()  # one id per workload epoch; messages of older epochs are not scored
        self.events: deque = deque(maxlen=400)
        self.event_id = 0
        self.series: deque = deque(maxlen=HISTORY)
        # Nothing read yet: bundles null (unread, not "no bundles"), the inventory unknown. The
        # cluster reading is the admin source's generation value (self.cluster).
        starting: dict = {"brokers": [], "bookies": [], "partitions": [], "bundles": None, "error": "starting",
                          "inventory": dict(UNREAD_INVENTORY)}
        self.frames: deque = deque(maxlen=HISTORY)  # what the map showed each second, for the time scrubber
        self.frame_mono: float | None = None  # the newest frame's measurement (tick_once), lab monotonic
        # Delivery cursors (contract C35): inc, this lab process's incarnation (its random boot id,
        # fixed at start), and seq, one counter shared by the point and the frame of a tick, strictly
        # increasing within inc. Wall t stays the measurement time and is never a delivery cursor.
        self.inc: str = self.epochs.boot
        self.seq = 0
        # (seq, lab-monotonic measurement) of each retained frame, so a message states the age of the
        # exact frame it carries (C32), never another frame's
        self.frame_meas: deque = deque(maxlen=HISTORY)
        self.ticked = threading.Condition(self.lock)  # notified once per second, wakes the SSE streams
        # by broker id: a broker's label can change (its name becoming last known) while it stays
        self.down_since: dict[str, float] = {}  # broker id -> when its HTTP stopped answering
        self.down_mono: dict[str, float] = {}  # the same instants on the lab's monotonic clock (C57)
        self.last_owned: dict[str, set] = {}  # broker id -> bundles it last reported owning
        self.orphans: dict[str, dict] = {}  # broker id -> what happened to its bundles after it went
        self.part_bundle: dict[int, str] = {}  # partition -> bundle range
        self.part_bundle_at: dict[int, float] = {}  # partition -> when that mapping's lookup completed (wall)
        self.part_bundle_mono: dict[int, float] = {}  # the same completion on the monotonic clock
        self.precise_seen: dict[str, dict] = {}  # broker id -> its backlog precision setting, per process start
        self.part_bundle_err: dict[int, str | None] = {}  # partition -> its latest lookup's error (None: it succeeded)
        self.good_base = self.admin.base  # admin base that answered last
        self.trace, self.trace_armed = None, None
        self.sampler = Sampler(SAMPLES_PER_SEC)
        self.quorum: dict | None = None  # E, Qw, Qa of the last ledger whose metadata was read
        self.md_cache: dict = {}  # ledger id -> (allEnsembles, wall time it was read, ledger closed then)
        self.md_lock = threading.Lock()
        self.known_bookies: dict[str, float] = {}  # bookie id -> monotonic time it was last registered or reachable
        self.port_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="ports")
        # Own pool: a hung bookie HTTP call never starves the admin reads.
        self.ledger_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="ledgers")
        self.node_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="bookie-nodes")
        self.obs_prev: dict = {}
        self.obs_tick = 0
        self.catalog: dict[int, dict] = {}  # ledger id -> what its metadata says it is (read_ledgers)
        self.first_listed: dict[int, float] = {}  # ledger id -> monotonic time a listing first had it
        self._zk_lost_mono: float | None = None  # monotonic time ZooKeeper was seen losing its quorum
        self.adds_mono: dict[str, float] = {}  # bookie id -> monotonic time of its last counter read
        self.snaps: dict[str, dict] = {}  # broker id -> its broker-stats snapshot: hash, when it last changed
        self.readings: dict = {}  # admin sub-readings (bundle ranges, partition count, ...) -> read_at, error
        # Each source reads one thing on its own thread; nothing waits on another source. Each
        # publishes its readings as generations under the lab's lock (contract C11).
        self.sources = {s.name: s for s in (
            Source("zookeeper", 1, 3, self.read_zk,
                   "mntr and srvr on every member; dump on the leader for registrations and their sessions, "
                   "cons for which sessions are connected"),
            Source("admin", 1, ADMIN_STALE, self.observe_once,
                   "brokers and bundles from the admin API; what each broker reports owning; per partition, its "
                   "owner's /metrics (rates, backlog, counts) and broker-stats snapshot (consumers). Never a "
                   "topic's stats endpoint, which can make a broker take ownership", value=starting),
            Source("bookie ports", 1, 3, self.read_bookie_ports, "a TCP connect to each known bookie's data port"),
            Source("bookie registry", 2, 6, self.read_bookie_registry,
                   "writable bookies listed by a bookie's HTTP API (read through ZooKeeper)"),
            Source("ledger metadata", 3, 10, self.read_ledgers,
                   "every ledger's metadata from a bookie's HTTP API, grouped by the managed ledger it names: "
                   "each partition's ledgers, their state and ensembles, and its cursor ledgers"),
            Source("bookie nodes", 5, 15, self.read_bookie_nodes,
                   "each bookie's mode (HTTP state), entries added (its /metrics) and ledger disk space (HTTP info)"),
            Source("versions", 10, 40, self.read_versions,
                   "what each server reports it runs (broker metrics, ZooKeeper srvr) and, from the ops helper, "
                   "each container's image, digest and installed jars"),
            *([Source("faults", 1, 4, self.read_faults, "active faults and their timers, from the ops helper")]
              if OPS_URL else []))}
        for src in self.sources.values():
            src.lock = self.lock
        self.restored: set = set()  # faults restored from the UI, so their end is not logged twice
        self.records = Records()  # messages with a delivery finding, for the drill-down
        self.reset_stats()
        self.runs = Runner(self, Store(DATA_DIR))

    # ---- generations (contract C11) ----------------------------------------
    @property
    def cluster(self) -> dict:
        """The latest cluster reading: the admin source's generation value."""
        return self.sources["admin"].gen.value

    @cluster.setter
    def cluster(self, value: dict):
        """Publish a cluster reading as a successful admin read completing now (tests and tools;
        the admin source publishes its own)."""
        self.sources["admin"].publish(value, ok=True)

    @property
    def observed_mono(self) -> float | None:
        """Monotonic completion of the latest successful admin read."""
        return self.sources["admin"].gen.ok_mono

    @property
    def versions(self) -> dict | None:
        return self.sources["versions"].gen.value

    @property
    def docker_seen(self) -> dict | None:
        """The containers' identities of the versions source's current generation (read_versions)."""
        return (self.versions or {}).get("docker")

    def _faults_value(self) -> dict:
        src = self.sources.get("faults")
        return (src.gen.value if src is not None else None) or {}

    @property
    def fault_history(self) -> list | None:
        """Ended faults, as the ops helper keeps them (the faults source's generation)."""
        return self._faults_value().get("history")

    @property
    def fault_options(self) -> dict | None:
        """Kinds, partition peers and actions the ops helper accepts (the faults source's generation)."""
        return self._faults_value().get("options")

    def generations(self) -> dict:
        """Source name -> the number of its current generation."""
        with self.lock:
            return {name: s.gen.n for name, s in self.sources.items()}

    # ---- bookkeeping -------------------------------------------------------
    def event(self, kind: str, msg: str, origin: str | None = None, action: dict | None = None):
        """One event-log entry. msg is the text shown; action (contract C46), on every admin or ops
        action event, is the same fact in structured form (action_record), so a reader counts
        actions from it and never by parsing msg. Events without one carry no "action" key."""
        with self.lock:
            self.event_id += 1
            self.events.append({"id": self.event_id, "t": time.time(), "kind": kind, "msg": msg,
                                **({"origin": origin} if origin else {}),
                                **({"action": action} if action is not None else {})})

    def reset_stats(self):
        """A new epoch: new ledger and per-client counters. Only after the old apps were joined,
        and their late callbacks are fenced by epoch. The current reconciliation report belongs
        to the old epoch: it moves to `previous`."""
        with self.lock:
            self.c = {}  # per client counters
            self.ledger = Ledger(self.epochs.new("epoch"))  # every message of this epoch, per conversation
            self.acked_parts: set = set()  # partitions that acknowledged a send of this epoch
            self.pub_lat: list = []
            self.e2e_lat: list = []
            self.flow: dict = {}  # client -> {partition: msgs/s over the last tick}
            self.keys: dict = {}  # key -> [partition, consumer that last received it]
            old = self.recon
            self.recon = {"state": "idle", "epoch": self.ledger.epoch, "report": None,
                          "previous": old.get("report") or old.get("previous")}

    def _recon(self, state: str, **kw):
        with self.lock:
            self.recon = {"state": state, "epoch": self.recon.get("epoch"), "previous": self.recon.get("previous"),
                          **kw}

    def counters(self, name: str) -> dict:
        return self.c.setdefault(name, {"sent": 0, "acked": 0, "errors": 0, "recv": 0, "dups": 0, "ooo": 0,
                                        "reordered": 0, "dup_reordered": 0, "redelivered": 0, "unclassified": 0,
                                        "last_error": "",
                                        "by_part": {}})

    def _current(self, epoch: str) -> bool:
        """Whether a callback belongs to the current epoch; an older one is counted as fenced only."""
        if epoch == self.ledger.epoch:
            return True
        self.fenced += 1
        return False

    def on_ack(self, name, t0, res, led, cid, seq, part=None, ledger=None, t0_mono=None, at=None, at_mono=None):
        """A send's answer. t0 is the send's wall time (correlation); its latency is measured on the
        monotonic clock from t0_mono to at_mono, and not at all without t0_mono. at / at_mono: when
        the answer arrived (the callback's entry), stamped by the caller before any lock, so time
        spent waiting for the workload lock (or any bookkeeping) is never counted as latency; now
        when not given."""
        at_mono = time.monotonic() if at_mono is None else at_mono
        at = time.time() if at is None else at
        with self.lock:
            if not self._current(led.epoch):
                return
            c, now = self.counters(name), at
            if res == pulsar.Result.Ok:
                c["acked"] += 1
                self.life["acked"] += 1
                c["by_part"][part] = c["by_part"].get(part, 0) + 1
                self.acked_parts.add(part)
                led.acked(cid, seq)
                if t0_mono is not None:
                    ms = (at_mono - t0_mono) * 1000
                    self.pub_lat.append(ms)
                    self.runs.on_ack(now, part, ledger, ms)
            else:
                c["errors"] += 1
                self.life["errors"] += 1
                c["last_error"] = str(res)
                kind = "rejected" if isinstance(res, Exception) else classify_failure(str(res))
                led.failed(cid, seq, kind)
                self.records.note(led.epoch, cid, seq, "send_error", now, producer=name, result=str(res)[:120])
                self.records.note(led.epoch, cid, seq, "ambiguous_send" if kind == "ambiguous" else "rejected_send",
                                  now, producer=name)

    def on_receive_error(self, name, epoch, err):
        with self.lock:
            if not self._current(epoch):
                return
            c = self.counters(name)
            c["errors"] += 1
            self.life["recv_errors"] += 1
            c["last_error"] = str(err)

    def on_message(self, name, epoch, data: dict, partition: str, redelivery: int, at=None, at_mono=None):
        """One delivery to consumer `name` of app epoch `epoch`; data is a checked payload(). at /
        at_mono: when it was received (stamped by the caller before any lock; now when not given):
        its send-to-receive latency is measured to at_mono, never to when the lock was free."""
        at_mono = time.monotonic() if at_mono is None else at_mono
        at = time.time() if at is None else at
        with self.lock:
            if not self._current(epoch):
                return
            c = self.counters(name)
            c["recv"] += 1
            self.life["recv"] += 1
            tail = partition.rsplit("-", 1)[-1]
            part = int(tail) if tail.isdigit() else None
            c["by_part"][part] = c["by_part"].get(part, 0) + 1
            if data["k"] in WHEEL_KEYS:
                self.keys[data["k"]] = [part, name]
            now = at
            if redelivery:
                c["redelivered"] += 1
                self.life["redelivered"] += 1
                self.records.note(data["e"], data["k"], data["s"], "redelivered", now, consumer=name, partition=part,
                                  redelivery_count=redelivery)
            ms, why = self.e2e(data, at_mono)
            if ms is None:
                self.e2e_unmeasured[why] += 1
            else:
                self.e2e_lat.append(ms)
            got = self.ledger.received(data["e"], data["k"], data["s"])
            if not classified(got):  # counted in recv, never checked for anomalies (C31)
                c["unclassified"] += 1
                self.life["unclassified"] += 1
            if "dup" in got:  # each finding on its own: a late duplicate is both
                c["dups"] += 1
                self.life["dups"] += 1
                self.records.note(data["e"], data["k"], data["s"], "duplicate", now, consumer=name, partition=part)
            for flag, key, delivery in (("reorder", "reordered", "first"), ("dup_reorder", "dup_reordered", "repeat")):
                if flag in got:
                    for k in ("ooo", key):
                        c[k] += 1
                        self.life[k] += 1
                    self.records.note(data["e"], data["k"], data["s"], "out_of_order", now, consumer=name,
                                      partition=part, delivery=delivery)

    def on_unreadable(self, name, epoch, partition: str):
        """A delivery to consumer `name` whose payload is not one this lab writes (payload() is
        None): received, so in recv, and not checked for anomalies, so unclassified (C31) in the
        interval and in the epoch's ledger (C31b)."""
        with self.lock:
            if not self._current(epoch):
                return
            c = self.counters(name)
            c["recv"] += 1
            self.life["recv"] += 1
            tail = partition.rsplit("-", 1)[-1]
            part = int(tail) if tail.isdigit() else None
            c["by_part"][part] = c["by_part"].get(part, 0) + 1
            c["unclassified"] += 1
            self.life["unclassified"] += 1
            self.ledger.unchecked()

    def e2e(self, data: dict, now_mono: float | None = None) -> tuple[float | None, str | None]:
        """Send-to-receive latency on one clock, (ms, None), or (None, why: one of E2E_REASONS).
        Timed from the payload's monotonic send time ("m"), only for a message this lab process
        sent (its epoch id starts with this process's random boot id), so both ends read the same
        monotonic clock. The wall "t" is kept for correlation only: two processes' wall clocks are
        two clocks. now_mono: the receipt (the callback's entry); now when not given."""
        if not data["e"].startswith(f"{self.epochs.boot}."):
            return None, "foreign_process"
        m = data.get("m")
        if m is None:
            return None, "no_monotonic_stamp"
        ms = ((time.monotonic() if now_mono is None else now_mono) - m) * 1000
        return (ms, None) if ms >= 0 else (None, "clock_went_backwards")

    def e2e_ms(self, data: dict, now_mono: float | None = None) -> float | None:
        return self.e2e(data, now_mono)[0]

    def on_fenced_delivery(self):
        with self.lock:
            self.fenced_deliveries += 1

    def on_processed(self, epoch: str, data: dict):
        with self.lock:
            if self._current(epoch):
                self.ledger.processed(data["e"], data["k"], data["s"])

    # ---- workload ----------------------------------------------------------
    def claim_lifecycle(self, what: str, wait: float = 0.0):
        """Take the lifecycle lock for a workload change or a reconciliation, or refuse (Busy)."""
        got = self.lifecycle.acquire(timeout=wait) if wait > 0 else self.lifecycle.acquire(blocking=False)
        if not got:
            raise Busy(f"{what}: another workload change or a reconciliation is in progress; try again when it is done")

    def apply(self, wanted: dict, origin: str = MANUAL):
        """Change the workload. A restart joins every old app, and fences every consumer that did
        not stop, before the new epoch starts; a producer count change pauses the producers, needs
        every one to acknowledge the pause and waits for their in-flight sends, so a conversation
        never has two writers at once. Excludes a reconciliation (one lifecycle lock)."""
        with self.lock:
            if self.draining:
                raise Busy("a reconciliation is draining; change the workload when it is done")
        self.claim_lifecycle("workload change", wait=2 * JOIN_S + HANDOVER_S + 2 * BARRIER_S)
        try:
            return self._apply(wanted, origin)
        finally:
            self.lifecycle.release()

    def _apply(self, wanted: dict, origin: str):
        with self.lock:
            w, before = dict(self.workload), dict(self.workload)
            for k, (lo, hi) in LIMITS.items():
                if k in wanted:
                    v = int(wanted[k])
                    if not lo <= v <= hi:
                        raise ValueError(f"{k} must be {lo} to {hi}")
                    w[k] = v
            if wanted.get("mode", w["mode"]) not in URLS or wanted.get("sub_type", w["sub_type"]) not in SUB_TYPES:
                raise ValueError(f"mode is one of {list(URLS)}, sub_type one of {SUB_TYPES}")
            w["mode"], w["sub_type"] = wanted.get("mode", w["mode"]), wanted.get("sub_type", w["sub_type"])
            keys = ("mode", "sub_type", "conversations", "seed")
            restart = any(w[k] != before[k] for k in keys) or not self.apps
            handover = (not restart and w["producers"] != before["producers"]
                        and any(isinstance(a, ProducerApp) for a in self.apps))
        change_begins()  # C29: validated; from here apps stop, producers pause, the workload changes
        if restart:
            change_made()
            stuck = self.stop_all()
            unfenced = self.fence(self.left)
            if unfenced:
                msg = (f"{', '.join(unfenced)} did not stop within {JOIN_S}s and could not be fenced (it is busy "
                       "with a delivery and may still acknowledge it): the new epoch was not started and no app "
                       "runs; try again")
                self.event("lab", f"workload restart refused: {msg}", origin)
                raise RuntimeError(msg)
            with self.lock:
                self.workload = w
                self.reset_stats()
            self.event("lab", f"workload restarted: {w['mode']} connections, {w['sub_type']} subscription, "
                              f"{w['conversations']} conversations (seed {w['seed']}); a new epoch is scored "
                              "from here" + self._stuck(stuck), origin)
            self.resize(ProducerApp, w["producers"], origin)
            self.resize(ConsumerApp, w["consumers"], origin)
            return w
        if handover:
            barrier = self.hold_producers("handover")
            if barrier["unacknowledged"]:
                self.release_producers("handover")
                raise Busy(f"{', '.join(barrier['unacknowledged'])} did not acknowledge the pause within "
                           f"{BARRIER_S}s, so sending may not have stopped: the producer count was not changed")
        try:
            if handover:
                left = self.wait_inflight(HANDOVER_S)
                if left:
                    note = (f"producer count changed with {left} sends still unanswered after {HANDOVER_S}s: "
                            "their conversations changed writer with sends in flight, so an ordering finding "
                            "in them may come from the handover")
                    with self.lock:
                        self.ledger.caveat(note)
                    self.event("lab", note, origin)
            change_made()
            with self.lock:
                self.workload = w
            if w != before:
                self.event("lab", "workload changed: " + ", ".join(f"{k} {before[k]} -> {w[k]}" for k in w
                                                                    if w[k] != before[k]), origin)
            self.resize(ProducerApp, w["producers"], origin)
        finally:
            if handover:
                self.release_producers("handover")
        self.resize(ConsumerApp, w["consumers"], origin)
        return w

    @staticmethod
    def _stuck(names: list, unfenced: list | None = None) -> str:
        if not names:
            return ""
        fenced = [n for n in names if n not in (unfenced or [])]
        return (f"; {', '.join(names)} did not stop within {JOIN_S}s and are left behind"
                + (f"; fenced (they neither count nor acknowledge deliveries): {', '.join(fenced)}" if fenced else "")
                + (f"; NOT fenced (their gate could not be taken, so they may still acknowledge): {', '.join(unfenced)}"
                   if unfenced else ""))

    def resize(self, cls, n, origin: str = MANUAL):
        """Stop and join the apps beyond n, then start new ones up to n."""
        with self.lock:
            mine = [a for a in self.apps if isinstance(a, cls)]
            gone = mine[n:]
            for a in gone:
                self.apps.remove(a)
        stuck, unfenced = self.join_apps(gone, fenced_out=True)
        if stuck:
            self.event("lab", "removed apps" + self._stuck(stuck, unfenced), origin)
        with self.lock:
            used = {a.idx for a in self.apps if isinstance(a, cls)}
            for _ in range(n - len(mine)):
                idx = next(i for i in range(1, 100) if i not in used)
                used.add(idx)
                app = cls(self, idx)
                self.apps.append(app)
                app.start()

    def join_apps(self, apps: list, fenced_out: bool = False):
        """Stop the apps and wait for each to flush and close. Names of those still running; they,
        and any whose client close failed, are kept in `left` and fenced."""
        for a in apps:
            a.stop()
        deadline = time.monotonic() + JOIN_S
        for a in apps:
            a.join(max(0.0, deadline - time.monotonic()))
        stuck = [a for a in apps if a.is_alive()]
        unfenced = self.fence(stuck)
        with self.lock:
            self.left += [a for a in apps if a.is_alive() or a.unclosed]
        names = [a.name for a in stuck]
        return (names, unfenced) if fenced_out else names

    def stop_all(self) -> list[str]:
        with self.lock:
            apps, self.apps = self.apps, []
        return self.join_apps(apps)

    def fence(self, apps: list) -> list[str]:
        """Make sure no stopped app can count or acknowledge a delivery any more. A consumer
        checks that it is not stopped, then counts and acknowledges, all under its gate; once the
        gate is taken after the stop, nothing is between that check and an acknowledgement, and
        every later delivery is refused. Names of the consumers whose gate could not be taken."""
        out = []
        for a in apps:
            if isinstance(a, ConsumerApp) and a.is_alive():
                if a.gate.acquire(timeout=BARRIER_S):
                    a.gate.release()
                    a.fenced = True
                else:
                    a.fenced = False
                    out.append(a.name)
            else:
                a.fenced = True  # a producer checks the epoch under the lab lock before each send
        return out

    def hold_producers(self, why: str) -> dict:
        """Pause every producer and wait for each to acknowledge. A producer sends only while it
        holds its gate and checks the pause under it, so taking the gate proves that no send is
        in progress and none will start until release_producers()."""
        change_made()  # C29: pausing the producers is a change
        with self.lock:
            self.holds.add(why)
            prods = [a for a in self.apps if isinstance(a, ProducerApp)]
        acked, missing = [], []
        for p in prods:
            if p.gate.acquire(timeout=BARRIER_S):
                p.gate.release()
                acked.append(p.name)
            else:
                missing.append(p.name)
        return {"at": time.time(), "acknowledged": acked, "unacknowledged": missing}

    def release_producers(self, why: str):
        with self.lock:
            self.holds.discard(why)

    def wait_inflight(self, timeout: float) -> int:
        """Wait until no producer has a send in flight; how many are left."""
        deadline = time.monotonic() + timeout
        while True:
            with self.lock:
                left = sum(a.inflight for a in self.apps if isinstance(a, ProducerApp))
            if not left or time.monotonic() > deadline:
                return left
            time.sleep(0.2)

    # ---- admin actions (safe ones; scaling happens in the terminal) --------
    def action(self, body: dict, origin: str = MANUAL) -> str:
        # Every message says what the admin API answered (its HTTP status), never what followed:
        # release, reload, re-ownership and clients' pick-up are shown only from later readings.
        # Every request that may have reached the admin API gets an event with its structured
        # action (C46): accepted true with its status, false with the status that refused it, or
        # null when no HTTP answer came (whether it arrived is unknown).
        what = body.get("action")
        got: dict = {}
        if what == "unload_namespace":
            act = action_record("unload", "namespace", NS)
            change_begins()
            self.admin_action(act, got, origin, lambda: self.admin.call(
                "PUT", f"namespaces/{NS}/unload", accepted=change_made, reply=got))
            msg = (f"unload of namespace {NS} accepted by the admin API (HTTP {got.get('status')}); whether its "
                   "bundles were released and who owns them now is shown only from the lab's later ownership "
                   "readings")
        elif what == "unload_partition":
            n = int(body.get("partition", 0))
            act = action_record("unload", "partition", n, topic=f"persistent://{NS}/{TOPIC_NAME}")
            change_begins()
            self.admin_action(act, got, origin, lambda: self.admin.call(
                "PUT", f"persistent/{NS}/{TOPIC_NAME}-partition-{n}/unload", accepted=change_made, reply=got))
            msg = (f"unload of partition {n} accepted by the admin API (HTTP {got.get('status')}); whether its "
                   "topic was closed and reloaded, and which broker owns it now, is shown only from the lab's "
                   "later ownership readings")
        elif what == "reconcile":
            self.start_drain()
            act = action_record("reconcile", "workload", None, accepted=True, phase="requested")
            self.event("action", "reconciliation started: the producers are asked to pause; whether each "
                                 "acknowledged is reported with the result", origin, act)
            threading.Thread(target=self._drain, daemon=True, name="reconcile").start()
            return ("draining started: the producers are asked to pause, then the lab waits for every send's "
                    "answer and for the consumers; whether each producer acknowledged the pause and whether the "
                    "drain completed are in the reconciliation result")
        elif what == "add_partition":
            self.claim_lifecycle("add a partition")
            try:
                have = self.partition_count()  # a read: nothing changed yet
                n = have + 1
                act = action_record("add_partition", "topic", f"persistent://{NS}/{TOPIC_NAME}", count_from=have,
                                    count_to=n)
                change_begins()
                self.admin_action(act, got, origin, lambda: self.admin.call(
                    "POST", f"persistent/{NS}/{TOPIC_NAME}/partitions", n, accepted=change_made, reply=got))
            finally:
                self.lifecycle.release()
            msg = (f"partition count change {have} -> {n} accepted by the admin API (HTTP {got.get('status')}; "
                   f"{have} is the count read from the topic's partitioned metadata just before). Clients "
                   "refresh topic metadata on their own timer (about 60s by default); whether they use the new "
                   "partition is shown only from the lab's later partition and client readings")
        else:
            raise ValueError("action is unload_namespace, unload_partition, add_partition or reconcile")
        self.event("action", msg, origin, {**act, "accepted": True, "status": got.get("status")})
        return msg

    def admin_action(self, act: dict, got: dict, origin: str, call):
        """Run one mutating admin request (call). When it fails, the event log says so with its
        structured action (C46) before the error goes on: refused (an HTTP status outside ok:
        accepted false, the status) or no answer (accepted null: whether it arrived is unknown)."""
        try:
            return call()
        except Exception as e:
            st = got.get("status")
            what = f"{act['kind'].replace('_', ' ')} of {act['scope']} {act['target']}"
            if st in ADMIN_OK:  # accepted (C29), then its reply could not be decoded
                accepted, msg = True, (f"{what} accepted by the admin API (HTTP {st}), but its reply could not "
                                       f"be read: {type(e).__name__}: {e}")
            elif st is not None:
                accepted, msg = False, f"{what} refused by the admin API (HTTP {st}): {e}"
            else:
                accepted, msg = None, (f"{what}: no answer from the admin API ({type(e).__name__}: {e}); whether "
                                       "the request arrived, and what it did, is unknown")
            self.event("action", msg[:400], origin, {**act, "accepted": accepted, "status": st,
                                                     "error": f"{type(e).__name__}: {e}"[:200]})
            raise

    def partition_count(self) -> int:
        """The topic's partition count, read now from its partitioned metadata (the metadata store:
        no ownership involved). Raises unless the reply is an object with a non-negative int."""
        got = self.admin.call("GET", f"persistent/{NS}/{TOPIC_NAME}/partitions")
        n = got.get("partitions") if isinstance(got, dict) else None
        if type(n) is not int or n < 0:
            raise RuntimeError(f"the topic's partitioned metadata did not give a partition count: {got!r}"[:200])
        return n

    def start_drain(self):
        """Claim the lifecycle for a reconciliation, or refuse (Busy). The caller then runs _drain,
        which releases it."""
        self.claim_lifecycle("reconcile")
        change_made()  # C29: draining starts
        with self.lock:
            self.draining = True

    def drain_and_reconcile(self, since: dict | None = None) -> dict | None:
        """start_drain() then _drain(): refuses (Busy) while a workload change or another
        reconciliation holds the lifecycle."""
        self.start_drain()
        return self._drain(since)

    def _drain(self, since: dict | None = None) -> dict | None:
        """Pause the producers and wait until each acknowledges (the barrier), then wait until every
        send is answered and every acked message is received and processed (or nothing moves for
        STILL_S), then classify every message of the epoch. Loss is claimed only if the drain
        completed: every producer acknowledged the pause, no send is unanswered, and if acked
        messages are missing, every consumer is alive and connected, and an admin pass that began
        after the drain read a complete partition inventory and a precise backlog of 0 (drain_gap).
        Processing that did not finish is reported on its own.
        since: a ledger mark (a guided run's window); without one the window is the whole epoch.
        Messages never received or never answered go to the records. Runs holding the lifecycle
        lock (start_drain) and releases it."""
        t0, m0 = time.time(), time.monotonic()  # wall time for display; durations are monotonic
        try:
            with self.lock:
                led = self.ledger
                self._recon("draining", since=t0, since_mono=m0, report=self.recon.get("report"))
            self.event("action", "reconcile: the producers are asked to pause; waiting for each to acknowledge, "
                                 "for answers and for the consumers",
                       action=action_record("reconcile", "workload", None, accepted=True, phase="draining"))
            barrier = self.hold_producers("reconcile")
            last, still = None, time.monotonic()
            while time.monotonic() - m0 < DRAIN_S:
                with self.lock:
                    cur = (led.pending(), led.unreceived(), led.unprocessed())
                if cur == (0, 0, 0):
                    break
                if cur != last:
                    last, still = cur, time.monotonic()
                elif time.monotonic() - still > STILL_S:
                    break
                time.sleep(0.5)
            with self.lock:
                pending, unreceived = led.pending(), led.unreceived()
            why = self.drain_gap(barrier, pending, unreceived, m0)
            report = led.reconcile(drained=not why, why_not=why, keep=RECON_KEYS, lock=self.lock,
                                   since=since or {"epoch": None, "next": {}, "n": {}})
            # C37: a record is "lost" only when the report establishes loss (drained, accounting
            # complete, every delivery identified); otherwise unresolved, with the report's why_not
            # (which names unidentified deliveries), never the drain's reason alone
            lost = loss_established(report)
            with self.lock:
                now, keys = time.time(), report["window"]["keys"]
                for k in keys["not_received"]:
                    cid, _, s = k.rpartition("#")
                    self.records.note(led.epoch, cid, int(s), "lost" if lost else "unresolved", now,
                                      why="" if lost else report["why_not"] or why)
                for k in keys["unanswered"]:
                    cid, _, s = k.rpartition("#")
                    self.records.note(led.epoch, cid, int(s), "unresolved", now, why="send never answered")
            report.update(t=time.time(), took=round(time.monotonic() - m0, 1), workload=dict(self.workload),
                          producers=barrier)
            self._recon("done", report=report)
            self.event("action", f"reconciled {report['totals']['attempted']} messages in "
                                 f"{report['totals']['conversations']} conversations: contract "
                                 f"{report['verdict'].upper()}" +
                                 (f" ({report['why_not']})" if report["why_not"] else "") +
                                 ("" if report["processing"]["complete"] is not False else
                                  f"; {report['processing']['unprocessed']} received messages not processed"),
                       action=action_record("reconcile", "workload", None, accepted=True, phase="done",
                                            verdict=report.get("verdict")))
            return report
        except Exception as e:  # noqa: BLE001 - report it, and never leave the producers held
            self._recon("failed", error=str(e), report=self.recon.get("report"))
            self.event("action", f"reconcile failed: {e}",
                       action=action_record("reconcile", "workload", None, accepted=True, phase="failed",
                                            error=f"{type(e).__name__}: {e}"[:200]))
            return None
        finally:
            self.release_producers("reconcile")
            with self.lock:
                self.draining = False
            self.lifecycle.release()

    def drain_gap(self, barrier: dict, pending: int, unreceived: int | None, began_mono: float | None = None) -> str:
        """Why the drain cannot establish loss, or '' if it can. began_mono: when the drain began, on
        the lab's monotonic clock. With acked messages missing, every consumer must be alive and
        shown connected by an observation taken after the drain began and no older than
        DRAIN_CONN_FRESH_S now (both on the lab's monotonic clock: conn_mono); a cached
        observation from before the drain, or a stale one (a stalled tick, a blocked connection
        check), leaves the drain inconclusive with that reason. Without began_mono nothing can be
        dated after the drain: inconclusive.

        The consumers are checked again after the backlog is verified (audit 15 #5): that read
        waits for later admin passes, and a consumer that disconnected, or whose observation went
        stale, meanwhile fails the drain. Each check reads one consumer's observation as one
        snapshot (App.conn_obs), never its fields one by one."""
        if barrier["unacknowledged"]:
            return (f"{', '.join(barrier['unacknowledged'])} did not acknowledge the pause within {BARRIER_S}s, "
                    "so sending may not have stopped")
        if pending:
            return f"{pending} sends never got an answer"
        if unreceived is None:
            return "delivery accounting is past its limit"
        if not unreceived:
            return ""
        gap = self.consumers_gap(began_mono)
        if gap:
            return gap
        backlog, err = self.backlog_after()
        if backlog is None:
            return f"the subscription backlog does not establish the drain ({err})"
        if backlog:
            return f"the subscription still has a backlog of {backlog}"
        # again, now: the backlog read waited for later admin passes (audit 15 #5)
        gap = self.consumers_gap(began_mono)
        return f"after the backlog was verified: {gap}" if gap else ""

    def consumers_gap(self, began_mono: float | None) -> str:
        """Why the current consumers do not establish the drain now, or '' (drain_gap's consumer
        rule): every one alive, and connected by an observation taken after began_mono and no
        older than DRAIN_CONN_FRESH_S, on the lab's monotonic clock."""
        with self.lock:
            consumers = [a for a in self.apps if isinstance(a, ConsumerApp)]
        if not consumers:
            return "no consumers to receive"
        for a in consumers:
            if not a.is_alive():
                return f"{a.name} stopped" + (f" ({a.crashed})" if a.crashed else "")
            obs = getattr(a, "conn_obs", None)  # one snapshot: (connected, conn_at, conn_mono, conn_err)
            if obs is None:
                obs = (a.connected, getattr(a, "conn_at", None), getattr(a, "conn_mono", None), a.conn_err)
            connected, _, at_m, err = obs
            now_m = time.monotonic()  # after the observation is read: the tick may store a newer one meanwhile
            if connected is None:
                return f"whether {a.name} is connected is unknown ({err or 'not read'})"
            if not connected:
                return f"{a.name} is disconnected"
            if not logic.finite(at_m):
                return f"when {a.name}'s connection was last observed is not known on the lab's monotonic clock"
            if not logic.finite(began_mono):
                return f"when the drain began is not known, so {a.name}'s connection cannot be dated after it"
            if at_m < began_mono:
                return (f"{a.name}'s connection was last observed {began_mono - at_m:.1f}s before the drain began; "
                        "no observation since")
            if not 0 <= now_m - at_m <= DRAIN_CONN_FRESH_S:
                return (f"{a.name}'s connection was last observed {now_m - at_m:.1f}s ago (current for "
                        f"{DRAIN_CONN_FRESH_S:g}s)")
        return ""

    def backlog_after(self) -> tuple[int | None, str]:
        """The subscription backlog over the whole topic, from an admin pass that began after this
        call (the second cluster reading published after it: the source runs one pass at a time),
        and only where it is complete and exact (drain_inventory, backlog_precision). (None, why)
        otherwise. Pass order, not clocks, says what was read after the drain."""
        src = self.sources["admin"]
        timeout = 3 * src.stale_after
        deadline = time.monotonic() + timeout
        with self.lock:
            n0 = src.gen.n
        while time.monotonic() < deadline:
            with self.lock:
                g = src.gen
                if g.n - n0 >= 2:  # every publication is one pass (or a failure)
                    cur, acked, ids = g.value, set(self.acked_parts), list(g.value.get("broker_ids") or [])
                    break
            time.sleep(0.1)
        else:
            return None, (f"no admin pass that began after the drain completed within {timeout:g}s "
                          f"(last error: {src.err or 'none'})")
        backlog, why, brokers = drain_inventory(cur, acked)
        if backlog is None:
            return None, why
        why = self.backlog_precision(brokers, ids)
        return (None, why) if why else (backlog, "")

    def backlog_precision(self, brokers: set, broker_ids: list) -> str:
        """'' if every broker whose /metrics gave a partition's backlog reports it exactly, else why not.

        pulsar_subscription_back_log is a subscription's msgBacklog. Pulsar's Prometheus aggregator
        (NamespaceStatsAggregator, 4.0) asks the subscriptions for it with getPreciseBacklog set to
        the broker's exposePreciseBacklogInPrometheus: true counts the entries between the
        subscription's mark-delete position and the end of the topic, less those acknowledged
        individually; false (the default) gives an estimate the broker's documentation calls
        possibly inaccurate. With batching off an entry is one message. The setting is read from
        each broker's own GET admin/v2/brokers/configuration/runtime (broker-local, read-only, no
        topic or ownership involved) and is not dynamic, so it holds for the process that answered."""
        id_of = {name_of(b): b for b in broker_ids}
        bad = []
        for name in sorted(brokers):
            if name not in id_of:
                bad.append(f"{name}: not in the broker list, so its settings were not read")
                continue
            precise, err = self.read_precise(id_of[name])
            if precise is None:  # unknown precision: the backlog cannot decide
                bad.append(f"{name}: {err}")
            elif not precise:
                bad.append(f"{name} reports exposePreciseBacklogInPrometheus=false, so its backlog is an estimate")
        return "; ".join(bad)

    def read_versions(self, prev) -> dict:
        """Versions as the running servers report them, next to what their containers hold.
        Each part is read on its own, and carries its own read_at (when it was read; None if it
        failed) and err; one that fails says so and the rest still show.

        docker (contracts C9, C20): the containers' identities from the latest successful read of
        the ops helper's /versions, {"containers": [{"name", "status", "ips", "id", "inspected_at",
        "inspect_age_s"}], "mono": when the lab received that reply (monotonic), "read_at" (wall)},
        or None before one. It is part of this source's generation, published with it; a failed
        read keeps the previous one (its own mono says how old it is) and says why in docker_err.
        inspect_age_s is the helper's monotonic age of each inspection when it built the reply."""
        def timed(fn, *args):
            try:
                got = fn(*args)
                return {**got, "read_at": time.time()} if "err" not in got else {**got, "read_at": None}
            except Exception as e:  # noqa: BLE001
                return {"err": str(e)[:120], "read_at": None}

        def metrics(base):
            return parse_version_metrics(http_text(f"{base}/metrics/", timeout=3)) or {"err": "no version metrics"}

        def srvr(hp):
            return parse_srvr(zk_word("srvr", hp)) or {"err": "no version in srvr"}

        ids = list(self.cluster.get("broker_ids") or [])
        names = name_of.label_all(ids)
        brokers = {names[b]: {"addr": b, **timed(metrics, f"http://{b}")} for b in ids}
        zk = {f"zookeeper-{i + 1}": {"addr": hp, **timed(srvr, hp)} for i, hp in enumerate(ZK_HOSTS)}
        out = {"brokers": brokers, "zookeeper": zk,
               "proxy": timed(metrics, f"http://{urlparse(URLS['proxy']).hostname}:8080"),
               "client": {"pulsar-client": CLIENT_VERSION, "python": platform.python_version()},
               "containers": None, "engine": None, "containers_read_at": None,
               "docker": (prev or {}).get("docker"), "docker_err": "no ops helper here" if not OPS_URL else None}
        if OPS_URL:
            try:
                got = ops_containers()
                # each container's identity as docker inspected it (contracts C9, C20), kept with when
                # the lab received the reply on its own monotonic clock: it binds broker names to
                # containers, aged from each inspection (inspect_age_s), not from the reply
                seen = {"containers": [{k: c.get(k) for k in ("name", "status", "ips", "id", "inspected_at",
                                                              "inspect_age_s")}
                                       for c in got["containers"]],
                        "mono": time.monotonic(), "read_at": time.time()}
                # a node that stopped, started, restarted or was recreated since the last read: an event, with
                # whether a fault was active on it (a bookie that exits on its own after its ZooKeeper session
                # expired, say, is otherwise only a box turning grey)
                prev_rows, since = getattr(self, "last_containers", None), getattr(self, "last_containers_at", None)
                if logic.container_changes(prev_rows, got["containers"], []):
                    # judged against a fault list read now, after the inspection: the observer's cached list can
                    # predate the change (a fault that just started would be missing from it)
                    try:
                        fl = http_json(f"{OPS_URL}/faults", timeout=2)
                        faults, hist = fl.get("faults"), fl.get("history")
                        if not isinstance(faults, list):
                            faults = None
                    except Exception:  # noqa: BLE001
                        faults, hist = None, None
                    ended = [h for h in hist or [] if isinstance(h, dict) and since is not None
                             and logic.finite(h.get("ended_at")) and h["ended_at"] >= since - 2]
                    for msg in logic.container_changes(prev_rows, got["containers"], faults, ended):
                        self.event("cluster", msg)
                # the last successful read, whatever failed since: a change during an ops outage is still seen
                self.last_containers, self.last_containers_at = [dict(c) for c in got["containers"]], time.time()
                for c in got["containers"]:
                    lib = c.pop("lib", None)
                    c["jars"] = None if lib is None else parse_jars(lib)  # unread stays unknown (lib_error)
                out.update(containers=got["containers"], engine=got.get("engine"),
                           engine_error=got.get("engine_error") or (None if got.get("engine") else "no engine in reply"),
                           containers_read_at=got.get("read_at") if logic.finite(got.get("read_at")) else None,
                           docker=seen)
            except Exception as e:  # noqa: BLE001
                out["containers_err"] = out["docker_err"] = str(e)[:120]
        return out

    def read_faults(self, prev) -> dict:
        """Active faults, the ended ones (history) and the helper's options, as one generation:
        {"faults", "history", "options", "at", "mono"}. One that disappears ended on its timer (or
        was restored from the UI). The reply must be an object with a list of labelled faults; its
        read_at (the helper's clock, "at") and when the lab received it ("mono") date the
        read-backs in it (logic.process_down)."""
        got = http_json(f"{OPS_URL}/faults", timeout=2)
        if not isinstance(got, dict) or not isinstance(got.get("faults"), list) or not all(
                isinstance(f, dict) and isinstance(f.get("label"), str) for f in got["faults"]):
            raise ValueError("faults reply has no list of labelled faults")
        hist = got.get("history")
        if hist is not None and (not isinstance(hist, list) or not all(
                isinstance(h, dict) and isinstance(h.get("label"), str) for h in hist)):
            raise ValueError("faults reply: history is not a list of labelled faults")
        cur = got["faults"]
        out = {"faults": cur, "history": hist, "at": got.get("read_at") if logic.finite(got.get("read_at")) else None,
               "mono": time.monotonic(),
               "options": {k: got.get(k) for k in ("kinds", "peers", "actions", "max_seconds", "check_every",
                                                   "store", "startup", "history_dropped", "read_at",
                                                   "barrier", "stale_after", "journal_seq", "journal_dropped",
                                                   "journal_store", "incarnation",
                                                   # C14 saturation: the count beside each is at least that
                                                   *FAULT_OPTION_SATURATED)}}
        for f in fault_endings(prev, out):
            if f["label"] in self.restored:
                self.restored.discard(f["label"])
            else:
                self.event("action", f["msg"], action=action_record(
                    "fault_ended", "fault", f["label"], instance=f.get("instance"), fault_kind=f.get("kind"),
                    ended=f.get("ended")))
        return out

    def ops(self, body: dict, path: str = "/op", full: bool = False):
        """Forward to the ops helper. full: its whole reply (message, the commands run with their
        exit codes and output, per-fault results); otherwise just the message."""
        got = self.ops_call(body, path)
        return got if full else got["message"]

    def ops_call(self, body: dict, path: str = "/op", origin: str = MANUAL) -> dict:
        """Forward an operation or a fault to the ops helper, which validates it. Its whole reply.
        origin: who asked (a guided run, or a request to this API), kept on the event."""
        if not OPS_URL:
            raise ValueError("no ops helper here; run the command shown instead")
        # expect_id (contract C16): the container a run targeted; ops refuses if it was replaced.
        # instance (C23): a restore of exactly that fault instance; ops refuses if another one is active.
        keys = ("op", "what", "n", "count", "seconds", "members", "kind", "delay_ms", "jitter_ms", "loss_pct",
                "peers", "action", "all", "expect_id", "instance", "id", "note")
        req = {k: body[k] for k in keys if k in body}
        r = urllib.request.Request(f"{OPS_URL}{path}", data=json.dumps(req).encode(), method="POST",
                                   headers={"Content-Type": "application/json"})
        marked = set()  # labels this restore marks as restored from the UI: unmarked again if it fails
        if path in ("/restore", "/reset"):
            active = {f["label"] for f in self.faults() or []}
            what, n = body.get("what"), body.get("n", 1)
            marked = (active if body.get("all") or path == "/reset" else {f"zk{n}" if what == "zookeeper" else f"{what}-{n}"}) - self.restored
            self.restored |= marked
        change_begins()  # C29: the request may now reach the helper
        try:
            return self._ops_send(r, origin, ops_action_record(path, req))
        except BaseException:
            self.restored -= marked
            raise

    def _ops_send(self, r, origin: str, act: dict | None = None) -> dict:
        """ops_call's request and reply handling. Every outcome goes to the event log with its
        structured action (C46, act): the helper's message when it answered 2xx with one; its error
        and status when it refused (accepted false); no answer (accepted null)."""
        act = act or action_record("op", "unknown", None)

        def failed(err, status, accepted, text):
            self.event("action", text[:400], origin,
                       {**act, "accepted": accepted, "status": status, "error": str(err)[:200],
                        "mutated": err.reply.get("mutated")})
            return err
        try:
            resp = NO_REDIRECT.open(r, timeout=320)  # a redirect is the HTTPError below
        except urllib.error.HTTPError as e:
            try:
                body = e.read()
            except (OSError, http.client.HTTPException) as bad:  # the status stands; its body is lost
                body, lost = None, f"{type(bad).__name__}: {bad}"
            try:
                reply = (logic.loads_strict(body or b"{}") if body is not None else
                         {"error": f"{e} (its reply could not be read: {lost})"[:300]})
            except ValueError as bad:
                reply = {"error": f"{e} (its reply is not valid JSON: {bad})"[:300]}
            if not isinstance(reply, dict):
                reply = {"error": f"{e} (its reply is not an object)"}
            err = {400: ValueError, 409: Busy}.get(e.code, RuntimeError)(reply.get("error") or str(e))
            err.reply = ops_error_reply(reply)  # shown with the error; mutated passed on unchanged (C22)
            err.noop = err.reply.get("mutated") is False  # only the helper's own word that nothing changed
            change_helper(err.reply["mutated"])
            raise failed(err, e.code, False, f"ops helper refused {act['kind']} (HTTP {e.code}): {err}") from None
        except (OSError, http.client.HTTPException) as e:  # no status line: whether it arrived, and what it did, is unknown
            err = RuntimeError(f"ops helper unreachable: {type(e).__name__}: {e}")
            err.reply, err.noop = {"mutated": None}, False
            raise failed(err, None, None, f"{act['kind']}: {err}; whether the request arrived, and what it did, "
                                          "is unknown") from None
        # C46: the status is known from here, before the body is read; a body that then fails
        # (http.client.IncompleteRead, a reset) keeps it: accepted (2xx), what it did unknown
        status = getattr(resp, "status", None)
        try:
            with resp:
                raw = resp.read()
        except Exception as e:  # noqa: BLE001 - IncompleteRead is not an OSError: every failure is logged
            acc = True if isinstance(status, int) and 200 <= status < 300 else None
            err = RuntimeError(f"the ops helper answered HTTP {status}, but its reply could not be read "
                               f"({type(e).__name__}: {e}); what it did is unknown")
            err.reply, err.noop = {"mutated": None}, False
            raise failed(err, status, acc, f"{act['kind']}: {err}") from None
        try:  # it ran: an unreadable reply is a failure whose outcome is unknown, never a 400
            got = logic.loads_strict(raw)
        except ValueError as e:
            err = RuntimeError(f"the ops helper's reply is not valid JSON ({e}); what it did is unknown")
            err.reply, err.noop = {"mutated": None}, False
            raise failed(err, status, True, f"{act['kind']}: {err}") from None
        if not isinstance(got, dict) or not isinstance(got.get("message"), str):
            err = RuntimeError(f"the ops helper's reply has no message; what it did is unknown: {str(got)[:120]}")
            err.reply, err.noop = {"mutated": None}, False
            raise failed(err, status, True, f"{act['kind']}: {err}")
        inst = got.get("instance", (got.get("fault") or {}).get("instance") if isinstance(got.get("fault"), dict) else None)
        inst = inst if isinstance(inst, str) and inst else None  # the fault instance the reply names (C15)
        self.event("action", got["message"], origin, {**act, "accepted": True, "status": status,
                                                       **({"instance": inst} if inst else {})})
        return got

    # ---- what a guided run reads and does (runs.Runner) --------------------
    def reading(self) -> dict:
        """The latest reading of every source, in one place, for a guided run.

        Every source's data comes from one generation, all taken under one acquisition of the lock
        (contract C11); generation names them. broker_identity (C9): broker name -> {"resolved",
        "container", "container_id", "why"}: resolved only when its address resolves, on the latest
        attempt, to its own compose broker name, and a container list (ops /versions) completed in
        the last DOCKER_MAX_AGE s lists that container running with the address among its inspected
        IPs; only such a broker may be targeted by number. broker_resolved (C4) mirrors resolved.
        The DNS checks use the broker ids and names captured with the generations; the container
        identities are the versions generation's own (C20, each aged by its inspection). inventory
        (C5): whether the partition list is the topic's whole list. zk members (C12) keep each
        member's read_at, error, serving and process_down, with their ages (C51: read_age_s and the
        other ZK_MEMBER_AGES); clients carry conn_read_at, conn_read_age_s (C51: the observation's
        lab-monotonic age at this reading's capture) and conn_err. Partitions carry PARTITION_AGES
        (stats_read_age_s, subs_read_age_s, ...: C51); bookie facts carry rw_age_s and port_age_s.
        bookies (C17, C18): label -> facts built from this reading's registry and port generations
        (bookie_facts_of), with bookie_names label -> id beside broker_names (C14). Partitions carry
        their bundle mapping's provenance (C19) and backlog_precise (C21). capture_mono (C59): the
        lab-monotonic time this capture began, after the lock was acquired: every age above is as of
        it, so a consumer re-ages the reading by now - capture_mono (never from its request, which
        may have waited for the lock)."""
        with self.lock:
            now_wall, now_mono = time.time(), time.monotonic()
            gens = {name: s.gen for name, s in self.sources.items()}
            sources = {name: self.sources[name].view(now_wall, g) for name, g in gens.items()}
            c = admin_view(gens["admin"].value, now_mono)  # C51: partition ages at this reading's capture
            zk = self.zk_view(gens["zookeeper"].value, now_mono)
            docker = (gens["versions"].value or {}).get("docker")  # C20: this versions generation's
            facts = self.bookie_facts_of(gens["bookie registry"], gens["bookie ports"], now_wall, now_mono)
            fv = gens["faults"].value if "faults" in gens else None
            # capture_mono (C59): this capture's lab-monotonic time, taken after the lock was
            # acquired, the reference of every *_age_s below; a consumer re-ages the reading from it
            out = {"t": now_wall, "capture_mono": now_mono, "sources": sources, "generation": {name: g.n for name, g in gens.items()},
                   "faults": (fv or {}).get("faults") if "faults" in gens else None,
                   # the ops process that gave that list (same reply): a different one is a new instance
                   "faults_incarnation": ((fv or {}).get("options") or {}).get("incarnation") if "faults" in gens else None,
                   "workload": dict(self.workload), "quorum": self.quorum,
                   # conn_read_age_s (C51): the connection observation's age on the lab's monotonic
                   # clock at this reading's capture; conn_read_at is for placing it in a window only
                   "clients": [{"name": a.name, "role": a.role, "connected": a.connected, "conn_read_at": a.conn_at,
                                "conn_read_age_s": mono_age(getattr(a, "conn_mono", None), now_mono),
                                "conn_err": a.conn_err or None} for a in self.apps],
                   "draining": self.draining, "epoch": self.ledger.epoch}
        id_of = dict(c.get("broker_names") or {})  # label -> id, as that admin pass named them
        identity = {name: self.broker_identity(bid, name, docker, now_mono) for name, bid in id_of.items()}
        bookie_label = name_of.label_all(facts)  # DNS after the lock, on the ids captured in it
        # C9 for bookies too: label -> {"resolved", "container", "container_id", "why"}, same rules
        bookie_identity = {bookie_label[b]: self.broker_identity(b, bookie_label[b], docker, now_mono, "bookie")
                           for b in facts}
        return {**out, "bookie_identity": bookie_identity, "brokers": list(c.get("brokers") or []), "down": sorted(c.get("down") or {}),
                    "broker_ids": id_of, "broker_names": id_of,
                    "bookie_names": {bookie_label[b]: b for b in facts},
                    "broker_identity": identity,
                    "broker_resolved": {name: x["resolved"] for name, x in identity.items()},
                    "inventory": dict(c.get("inventory") or UNREAD_INVENTORY),
                    "partitions": [{k: p.get(k) for k in ("n", "state", "owner", "holders", "bundle", "ledger",
                                                          "ledger_state", "ensemble", "ensemble_changes", "backlog",
                                                          "fresh", "stats_read_at", "stats_error", "ledger_read_at",
                                                          "ledger_read_started", "ledger_error", "claim_read_at",
                                                          "claim_err",
                                                          "lock_known", "lock_owner", "lock_read_at", "lock_err",
                                                          "lock_last", "claimed_by",
                                                          "current_ledger", "current_ledger_why", "last_owner",
                                                          "bundle_read_at", "bundle_lookup_at", "bundle_err",
                                                          "backlog_precise", "quorum",
                                                          "ledger_listed_at", "ledger_listing_error",
                                                          "ledger_unresolved",
                                                          *(age for _, age in PARTITION_AGES))}
                                   for p in c.get("partitions") or []],
                    "readings": dict(c.get("readings") or {}),
                    # C18: built here from the registry and port generations this reading took,
                    # never the copy an earlier admin pass made
                    "bookies": {bookie_label[b]: {**f, "id": b} for b, f in facts.items()},
                    "backlog_precise": c.get("backlog_precise"),
                    "zk": {"up": zk.get("up"), "members": list(zk.get("members") or []), "regs": dict(zk.get("regs") or {}),
                           "regs_at": zk.get("regs_at"), **{k: zk.get(k) for k in CONNS_KEYS},
                           "conns_read_age_s": zk.get("conns_read_age_s"),
                           **{age: zk.get(age) for _, age in CONNS_SPAN_AGES},
                           "regs_age_s": zk.get("regs_age_s")}}

    @staticmethod
    def broker_identity(bid: str, label: str, docker: dict | None, now_mono: float, role: str = "broker") -> dict:
        """Contract C9: whether node `label` (id bid; a broker, or with role "bookie" a bookie) is
        the compose container its name says. DNS first (Names.resolved, which also must name this
        very node), then the inspected container list (logic.docker_identity), the same rules for
        both roles."""
        got = name_of.resolved(bid, role)
        none = {"resolved": False, "container": None, "container_id": None}
        if not got["resolved"]:
            return {**none, "why": f"{label}'s address did not resolve to a compose {role} container: {got['why']}"}
        named = short_name(got["dns"])
        if named != label:
            return {**none, "why": f"{label}'s address now resolves to {named}, not to {label}"}
        if docker is None:
            why = ("no ops helper here to inspect containers" if not OPS_URL else
                   "no successful read of the ops helper's container list (/versions) yet")
            return {**none, "why": f"{label}: {why}"}
        idn = logic.docker_identity(got["dns"], got["ip"], docker["containers"], now_mono - docker["mono"],
                                    DOCKER_MAX_AGE, role)
        return {**idn, "why": f"{label}: {idn['why']}" if idn["why"] else ""}

    def series_since(self, since) -> list:
        """Retained series points after `since`. A delivery cursor (contract C35): an (inc, seq)
        pair (tuple or list) gives the points of this incarnation with seq above it, or, when inc is
        another incarnation's (or None), every retained point (series_after says whether the cursor
        was reset). A number: the points measured after that wall time, for a query by time only
        (a wall-clock step can hide or repeat points: never use it to follow the stream)."""
        if isinstance(since, (tuple, list)):
            return self.series_after(since)["points"]
        with self.lock:
            return [p for p in self.series if p["t"] > since]

    def series_after(self, cursor) -> dict:
        """Contract C35: {"points", "inc", "seq", "cursor_reset"}: the retained points after the
        (inc, seq) cursor; inc/seq: this incarnation and its newest seq (the cursor to pass next);
        cursor_reset: true when the cursor's inc is not this incarnation (another lab process, or
        None for no cursor yet), and every retained point is returned."""
        inc, seq = (tuple(cursor) + (None, None))[:2] if isinstance(cursor, (tuple, list)) else (None, None)
        with self.lock:
            if inc == self.inc and isinstance(seq, int) and not isinstance(seq, bool):
                pts, reset = [p for p in self.series if isinstance(p.get("seq"), int) and p["seq"] > seq], False
            else:
                pts, reset = list(self.series), True
            return {"points": pts, "inc": self.inc, "seq": self.seq, "cursor_reset": reset}

    def last_event_id(self) -> int:
        with self.lock:
            return self.event_id

    def events_since(self, after: int) -> tuple[list, int]:
        """Events after id `after`, and how many of them the bounded log no longer holds."""
        with self.lock:
            evs = [e for e in self.events if e["id"] > after]
            first = evs[0]["id"] if evs else self.event_id + 1
            return evs, max(0, first - after - 1)

    def ledger_mark(self) -> dict:
        with self.lock:
            return self.ledger.mark()

    def reconcile(self, mark: dict) -> dict:
        """Drain and reconcile now, for a guided run; the report counts the run window apart."""
        report = self.drain_and_reconcile(since=mark)
        if report is None:
            raise RuntimeError(self.recon.get("error") or "reconcile failed")
        return report

    def records_window(self, since: float, until: float, limit: int) -> dict:
        with self.lock:
            return self.records.query(since=since, until=until, limit=limit)

    def fault_commands(self, labels: list, since: float) -> dict:
        """The ops helper's faults with these labels that began after `since` (a run's start), active
        or ended, with every command it ran for them (injection, checks, the watchdog's revert),
        read fresh with ?commands=1."""
        if not OPS_URL:
            return {"labels": labels, "read_at": None, "error": "no ops helper here", "active": None, "ended": None}
        got = http_json(f"{OPS_URL}/faults?commands=1", timeout=5)
        if not isinstance(got, dict) or not all(
                isinstance(got.get(k), list) and all(isinstance(f, dict) for f in got[k]) for k in ("faults", "history")):
            raise ValueError("faults reply has no faults and history lists")

        def mine(f):
            return f.get("label") in labels and logic.finite(f.get("since")) and f["since"] >= since - 5
        return {"labels": labels, "read_at": time.time(), "error": None,
                "active": [f for f in got["faults"] if mine(f)],
                "ended": [h for h in got["history"] if mine(h)]}

    def container_status(self, what: str, n: int) -> str:
        """running, paused, exited, ... from a fresh read of the ops helper; '' if there is none."""
        if not OPS_URL:
            raise RuntimeError("no ops helper")
        got = ops_containers()
        name = f"-{what}-{n}"
        found = next((c for c in got["containers"] if c["name"].endswith(name)), None)
        if found is not None and not isinstance(found.get("status"), str):
            raise ValueError(f"versions reply: {found['name']} has no status")
        return "" if found is None else found["status"]

    def probe_broker(self, broker_id: str) -> dict:
        """Ask one broker itself what it owns of our namespace. None if it does not answer."""
        got = self.owned_by_read(broker_id)
        return {"owned": None if got["owned"] is None else sorted(got["owned"]), "broker": name_of(broker_id),
                "error": got["error"], "read_at": got["read_at"]}  # null when no reply was read

    # ---- trace one message -------------------------------------------------
    def arm_trace(self) -> str:
        with self.lock:
            if not any(isinstance(a, ProducerApp) for a in self.apps):
                raise ValueError("start at least one producer first")
            tid = secrets.token_hex(4)  # in the payload, so an old redelivery cannot update a new trace
            self.trace, self.trace_armed = {"id": tid, "armed": time.time()}, tid
        return "tracing the next message a producer sends"

    def traced(self, tid, **kw):
        with self.lock:
            if self.trace is None or self.trace.get("id") != tid:
                return
            self.trace.update(kw)

    def trace_received(self, tid, epoch: str, key: str, seq: int, consumer: str, t: float,
                       recv_ms: float | None = None, sent_t=None) -> int | None:
        """A delivery of the traced message (matched by trace id and message identity): its number,
        0 for the first, or None. The first fills consumer and t_recv; later ones are listed in
        `redeliveries` (at most TRACE_DELIVERIES; the rest counted), each with its own ack.
        recv_ms: send to this receipt on the monotonic clock (None when not measurable: e2e_ms).
        sent_t: the payload's own wall send stamp; it fills t_send when the producer has not yet
        recorded it (the delivery proves the send happened: audit 17 #5)."""
        with self.lock:
            tr = self.trace
            if tr is None or tr.get("id") != tid or (tr.get("epoch"), tr.get("key"), tr.get("seq")) != (epoch, key, seq):
                return None
            if tr.get("t_send") is None and logic.finite(sent_t):
                tr["t_send"] = sent_t
            if "t_recv" not in tr:
                tr.update(consumer=consumer, t_recv=t, recv_ms=recv_ms)
                return 0
            n = tr["redelivered"] = tr.get("redelivered", 0) + 1
            later = tr.setdefault("redeliveries", [])
            if len(later) < TRACE_DELIVERIES:
                later.append({"n": n, "consumer": consumer, "t_recv": t, "recv_ms": recv_ms, "t_cack": None,
                              "cack_ms": None, "cack_error": None})
            else:
                tr["redeliveries_dropped"] = tr.get("redeliveries_dropped", 0) + 1
            return n

    def trace_acked(self, tid, delivery: int, t: float, error: str | None = None, cack_ms: float | None = None):
        """Delivery number `delivery` of the traced message was acknowledged at t (or the
        acknowledge call failed with error). Only that delivery's record changes: t_cack is the
        first delivery's own acknowledgement, never a later one's. cack_ms: send to this
        acknowledgement on the monotonic clock, or None."""
        with self.lock:
            tr = self.trace
            if tr is None or tr.get("id") != tid:
                return
            got = {"t_cack": None if error else t, "cack_ms": None if error else cack_ms, "cack_error": error}
            if delivery == 0:
                tr.update(got)
            else:
                for d in tr.get("redeliveries") or []:
                    if d["n"] == delivery:
                        d.update(got)

    def where(self, part, at_mono: float | None = None) -> dict:
        """Bundle and owner of a partition at the observer's last sample (not at the instant of the
        send), with when that ownership was read (owner_read_at: the owner's own reply, or the
        ownership pass when there is no owner), how old the observation was at the reference
        (owner_age_s, monotonic), and owner_error when it was not a current reading then. An
        observation older than the admin source's stale_after, one that failed, or one published
        after the reference gives no owner: owner is null, owner_state unknown, and last_owner
        keeps what it last said.

        at_mono: the reference, the message's receipt as stamped on entry to the client callback
        (audit 15 #7); now when not given. The generation is the one published when this is
        called (read without waiting for the lab's lock: a generation is replaced whole), and
        at_receipt (C54 note in the report) gives each constituent's lab-monotonic age at the
        reference, from that constituent's own read completion: owner_age_s (the generation's
        publication), claim_read_age_s, ownership_read_age_s, lock_read_age_s (null unless the
        lock is known), bundle_read_age_s, bundle_lookup_age_s; null when its monotonic time is
        unknown or it completed after the reference (not evidence at the receipt). basis: "receipt"
        (at_mono given) or "lookup"."""
        g = self.sources["admin"].gen  # one generation, replaced whole by its source: no lock needed
        ref = time.monotonic() if at_mono is None else at_mono
        cluster, mono = g.value, g.ok_mono
        p = next((p for p in cluster.get("partitions") or [] if p.get("n") == part), None)
        age = None if mono is None else ref - mono
        stale_after = self.sources["admin"].stale_after
        err = (cluster.get("error") or None) if p is not None else f"partition {part} is not in the last observation"
        if err is None and (age is None or age > stale_after):
            err = ("ownership never observed" if age is None else
                   f"ownership last observed {age:.1f}s before the receipt (current for {stale_after:g}s)"
                   if at_mono is not None else f"ownership last observed {age:.1f}s ago (current for {stale_after:g}s)")
        if err is None and age < 0:  # published after the receipt: not the evidence there was then
            err, age = "the ownership observation was published after the receipt", None
        p = p or {}

        def at_ref(m):  # a constituent's age at the reference; a read completed after it is not evidence there
            return round(ref - m, 3) if logic.finite(m) and ref >= m else None
        at_receipt = {"basis": "receipt" if at_mono is not None else "lookup",
                      "owner_age_s": None if age is None else round(age, 3),
                      **{k.replace("_mono", "_age_s"): at_ref(p.get(k))
                         for k in ("claim_read_mono", "ownership_read_mono", "bundle_read_mono", "bundle_lookup_mono")},
                      "lock_read_age_s": at_ref(p.get("lock_read_mono")) if p.get("lock_known") else None}
        out = {"owner": p.get("owner"), "owner_state": p.get("state") or UNKNOWN, "last_owner": p.get("last_owner"),
               "owner_read_at": p.get("claim_read_at") or p.get("ownership_read_at"), "owner_age_s": age,
               "owner_error": err, "bundle": p.get("bundle"), "at_receipt": at_receipt,
               # C26: every constituent of the ownership evidence with its own time and error, so a
               # reader ages each at its instant: the claim (owner_read_at / owner_error, and
               # claim_read_at itself), the lock (lock_at / lock_err) and the mapping (C19)
               "claim_read_at": p.get("claim_read_at"),
               "claim_err": p.get("claim_err") if p else "partition not in the last observation",
               "bundle_read_at": p.get("bundle_read_at"),
               "bundle_err": p.get("bundle_err") if p else "partition not in the last observation",
               "lock_known": p.get("lock_known"), "lock_owner": p.get("lock_owner"), "lock_read_at": p.get("lock_read_at"),
               "lock_at": p.get("lock_read_at"), "lock_last": p.get("lock_last"),
               "lock_err": (p.get("lock_err") or (None if p.get("lock_known") else "lock not read")) if p else
               "partition not in the last observation",
               **({"owner_holders": p["holders"]} if p.get("state") == CONFLICT else {}),
               **({"claimed_by": p.get("claimed_by")} if p.get("state") == logic.UNLOCKED else {})}
        if err:
            out.update(owner=None, owner_state=UNKNOWN, last_owner=p.get("owner") or p.get("last_owner"))
        return out

    def trace_ensemble(self, tid, ledger, entry):
        """The traced message's ensemble and write set, from its own ledger's metadata read after
        the receipt. Placement only: which bookies acknowledged or stored it is not readable.
        Retried a few times; a failure leaves the ensemble null with the error."""
        err = None
        for attempt in range(4):
            if attempt:
                time.sleep(1.5)
            md, err = self.ledger_metadata(ledger)
            t_read = time.time()  # the read completed: when this metadata was observed
            if md is None:
                continue
            try:
                view = ledger_view(md, ledger_id=ledger)
            except ValueError as e:
                err = str(e)
                continue
            ens = ensemble_for_entry(md["allEnsembles"], entry)
            if not ens:
                err = f"no ensemble in the metadata covers entry {entry}"
                continue
            self.traced(tid, ensemble=[name_of(x) for x in ens], ensemble_ids=list(ens),
                        write_set=[name_of(x) for x in write_set(ens, entry, view["Qw"]) or []] or None,
                        ensemble_from="ledger metadata", ensemble_read_at=t_read, ensemble_error=None)
            return
        self.traced(tid, ensemble=None, ensemble_ids=None, write_set=None, ensemble_from=None, ensemble_read_at=None,
                    ensemble_error=err)

    def ledger_metadata(self, ledger) -> tuple[dict | None, str | None]:
        """A ledger's metadata from the first bookie that answers: (metadata, None) or (None, why)."""
        hosts = list(dict.fromkeys([b.split(":")[0] for b in self.cluster.get("bookie_ids") or []] + [BOOKIE_HOST]))
        err = "no bookie to ask"
        for host in hosts:
            try:
                got = http_json(f"http://{host}:8000/api/v1/ledger/metadata/?ledger_id={ledger}", timeout=2)
                md = got[str(ledger)]
                if not isinstance(md, dict):
                    raise ValueError(f"no metadata for ledger {ledger} in the reply")
                if str(md.get("ledgerId")) != str(ledger) or type(md.get("ledgerId")) is not int:
                    # another ledger's metadata must never be placed (or tagged) as this one's
                    raise ValueError(f"asked for ledger {ledger}, the reply's ledgerId is {str(md.get('ledgerId'))[:40]}")
                return md, None
            except Exception as e:  # noqa: BLE001 - try the next bookie
                err = f"{host}: {type(e).__name__}: {e}"[:200]
        return None, err

    def remember_md(self, ledger, md, t_read, started_mono) -> dict:
        """Cache a ledger's metadata. read_at: wall time the read completed; started_mono: when it
        began (monotonic), which is what says whether it covers an entry acknowledged before."""
        hit = {"md": md, "read_at": t_read, "started_mono": started_mono, "closed": md.get("state") == "CLOSED"}
        with self.md_lock:
            self.md_cache[ledger] = hit
            while len(self.md_cache) > 4096:
                self.md_cache.pop(next(iter(self.md_cache)))
        return hit

    def resolve_samples(self):
        """Look up each sampled message's ensemble in its ledger's metadata. Metadata read after a
        receipt covers that entry, so one read per ledger serves every sample acked before it. A
        failed read is recorded on the samples and retried until they time out."""
        while True:
            time.sleep(0.5)
            with self.lock:
                need = self.sampler.need_ensemble()
                self.sampler.sweep()
            for ledger, (ack_mono, xs) in need.items():
                hit = self.md_cache.get(ledger)
                err = None
                if hit is None or hit["started_mono"] < ack_mono:  # a read begun before a receipt may miss it
                    started = time.monotonic()
                    md, err = self.ledger_metadata(ledger)
                    t_read = time.time()
                    if md is not None:
                        try:
                            ledger_view(md, ledger_id=ledger)
                            hit = self.remember_md(ledger, md, t_read, started)
                        except ValueError as e:
                            md, err = None, f"unexpected ledger metadata: {e}"
                    if md is None:
                        with self.lock:
                            for sid, _ in xs:
                                self.sampler.ensemble_failed(sid, err)
                        continue
                    self.quorum = {"ledger": ledger, "E": md.get("ensembleSize"), "Qw": md.get("writeQuorumSize"),
                                   "Qa": md.get("ackQuorumSize"), "read_at": t_read, "read_mono": time.monotonic()}
                md = hit["md"]
                # Names first, without the workload lock: name_of can ask reverse DNS, which may
                # take seconds, and producers, consumers and acknowledgements wait for that lock.
                named = []
                for sid, entry in xs:
                    ens = ensemble_for_entry(md["allEnsembles"], entry)
                    if not ens:
                        named.append((sid, None, None, f"no ensemble covers entry {entry}"))
                        continue
                    ws = write_set(ens, entry, md.get("writeQuorumSize"))
                    named.append((sid, [name_of(x) for x in ens], None if ws is None else [name_of(x) for x in ws],
                                  None))
                with self.lock:
                    for sid, ens_names, ws_names, why in named:
                        if why:
                            self.sampler.ensemble_failed(sid, why)
                        else:
                            self.sampler.set_ensemble(sid, ens_names, ws_names, "ledger metadata", hit["read_at"])

    # ---- observer ----------------------------------------------------------
    def observe_once(self, _prev):
        """One admin reading, merged with the latest readings of the other sources: the admin
        source publishes it, with its read times, as one generation (self.cluster). A failed pass
        publishes an error frame (FailedRead) in which every ownership is unknown. Event generation
        never stops a publication (emit_events)."""
        prev = self.obs_prev
        self.obs_tick += 1
        try:
            cur = self.snapshot_cluster(self.obs_tick, prev)
        except Exception as e:  # the cluster being down is a lesson, not a crash
            # We could not read brokers/<cluster>: every ownership becomes unknown (never "moved").
            err = f"{type(e).__name__}: {e}"
            # Nothing in the previous frame was read now: stats are not fresh, readings keep their times.
            # The claim/lock comparison was of the old reading too: not current either.
            unread = {"state": UNKNOWN, "owner": None, "holders": [], **dict.fromkeys(LOCK_FIELDS),
                      "lock_err": f"the admin pass failed: {err}"[:200]}
            inv = prev.get("inventory") or UNREAD_INVENTORY
            cur = {**prev, "error": err,
                   # the kept partition list is the last pass's, not a current inventory
                   "inventory": {**inv, "partitions_known": False, "count": None,
                                 "error": f"the admin pass failed: {err}"[:200]},
                   "partitions": [{**p, **partition_state(None, {}, p.get("owner") or p.get("last_owner")),
                                   **dict.fromkeys(LOCK_FIELDS), "lock_err": f"the admin pass failed: {err}"[:200],
                                   "claim_err": f"the admin pass failed: {err}"[:200],
                                   "fresh": False, "rate_in": None, "rate_out": None, "publishers": None,
                                   "consumers": None, "backlog_precise": None, "stats_from": None,
                                   "bundle_err": f"the admin pass failed: {err}"[:200]}
                                  for p in prev.get("partitions", [])],
                   "backlog_precise": None,
                   "bundles": None if prev.get("bundles") is None else [{**b, **unread} for b in prev["bundles"]],
                   "bundle_states": {r: {**v, **unread} for r, v in (prev.get("bundle_states") or {}).items()}}
            if not prev.get("error"):
                self.event("cluster", f"admin API unreachable: {err}; ownership unknown until it answers")
            self.emit_events(self.diff, prev, cur)
            self.obs_prev = cur
            raise FailedRead(cur, err) from e
        self.emit_events(self.diff, prev, cur)
        self.obs_prev = cur
        return cur

    def emit_events(self, fn, *args):
        """Run an event generator; one that fails is reported as such and never stops the reading
        it describes from being published."""
        try:
            fn(*args)
        except Exception as e:  # noqa: BLE001 - an event is a description; the reading stands without it
            self.event("lab", f"events not generated ({getattr(fn, '__name__', 'events')}): {type(e).__name__}: {e}"[:300])

    def get(self, path, text=False, timeout=2.0):
        """A read-only GET against PULSAR_ADMIN_URL, falling back to each answering broker directly.

        The proxy (or a broker Service) can route a request to a broker that just died, which
        fails or hangs; any live broker can answer these reads. The base that worked last is
        tried first.
        """
        live = [f"http://{b}" for b in self.cluster.get("broker_ids") or [] if b not in self.down_since]
        bases = list(dict.fromkeys([self.good_base, self.admin.base, *live]))
        err = None
        for base in bases:
            try:
                got = (http_text if text else http_json)(f"{base}/{path}", timeout)
            except Exception as e:  # noqa: BLE001 - try the next one
                err = err or e
                continue
            self.good_base = base
            return got
        raise err

    def adm(self, path, timeout=2.0):
        return self.get(f"admin/v2/{path}", timeout=timeout)

    @property
    def zk(self) -> dict:
        return self.sources["zookeeper"].value or {}

    def zk_view(self, zk: dict | None = None, now_mono: float | None = None) -> dict:
        """The ZooKeeper reading (the current one, or the given generation value) as of now_mono
        (now by default; contract C6): each member's process_down evidence with
        read_back_mono_age_s recomputed from the lab's monotonic clock against the read-back's own
        time, so a frame that repackages an old reading never makes its evidence younger. A copy:
        the source's reading is never changed."""
        zk = self.zk if zk is None else zk
        now = time.monotonic() if now_mono is None else now_mono
        # *_age_s (round 13): lab-monotonic ages at now_mono of the quorum loss / unknown quorum
        # first seen, the registration dump and the registry read; the page adds the frame's age
        out = aged(zk, now, (("down_since_mono", "down_since_age_s"), ("unknown_since_mono", "unknown_since_age_s"),
                             ("regs_mono", "regs_age_s"),
                             ("members_read_to_mono", "members_read_age_s"),
                             ("leader_stats_read_mono", "leader_stats_read_age_s"),
                             ("conns_read_mono", "conns_read_age_s"), *CONNS_SPAN_AGES))
        # C54: each registration's connection observation (connected_age_s) and its lists' span
        if isinstance(zk.get("regs"), dict):
            out["regs"] = {k: aged(r, now, REG_AGES) if isinstance(r, dict) else r for k, r in zk["regs"].items()}
        if isinstance(zk.get("registry"), dict):
            reg = aged(zk["registry"], now, (("read_mono", "read_age_s"),
                                             ("conns_read_mono", "conns_read_age_s"), *CONNS_SPAN_AGES))
            for kind in ("brokers", "bookies", "bookies_readonly", "bundles"):
                if isinstance(reg.get(kind), list):
                    reg[kind] = [aged(x, now, REG_AGES) if isinstance(x, dict) else x for x in reg[kind]]
            out["registry"] = reg
        if zk.get("members"):
            # C51: each member's read_at, mntr_read_at, srvr_read_at, stats_read_at and
            # ephemerals_read_at with its age (read_age_s, ...) from its own monotonic twin
            out["members"] = [{**aged(m, now, ZK_MEMBER_AGES), "process_down": logic.evidence_age(m.get("process_down"), now)}
                              for m in zk["members"]]
        return out

    def read_zk(self, prev: dict | None) -> dict:
        """Each ZooKeeper member's state, whether the ensemble has a quorum, and, per broker and
        bookie, its session: the expiry deadline the leader's dump records for it (a deadline that
        is renewed while the session is in contact; when it actually expires is ZooKeeper's
        decision, not observed here) and whether the process is still connected (cons).
        Read-only (mntr and srvr on every member, dump on the leader, cons on serving members). If
        ZooKeeper expires a session it deletes its ephemeral nodes (the registration, owned
        bundles); they can also be deleted earlier. leader_stats_read_at: when the leader's mntr
        that gave the ensemble-wide numbers (znodes, sessions, latency_ms, outstanding) completed.

        Three separate facts: reachable (the lab could connect to the member), serving (the member
        said so itself; null when it could not be asked) and the quorum (logic.zk_quorum: true,
        false, or null when these reads do not establish it). A member the lab cannot reach is never
        taken as down: the fault may be between the lab and it.
        """
        prev = prev or {}
        started, started_mono = time.time(), time.monotonic()
        members, leader, stats, stats_at, stats_mono = [], None, {}, None, None
        was = {m["name"]: m for m in prev.get("members", [])}
        for hp in ZK_HOSTS:
            member, m = self.zk_member(hp, was.get(short_name(hp.rpartition(":")[0]), {}))
            members.append(member)
            if member["serving"] and member["state"] in ("leader", "standalone"):
                leader, stats, stats_at, stats_mono = hp, m, member.get("mntr_read_at"), member.get("mntr_read_mono")
        fr = self.faults_current()
        # now / mono: when the last member read (reply or failure) and the faults list that decide
        # the quorum below were in hand. A condition first seen in this read is dated from here,
        # never from before the reads that established it (audit 13 #7); the reads' span is kept
        # as members_read_from / members_read_to (and their *_mono twins).
        now, mono = time.time(), time.monotonic()
        down = logic.process_down(fr and fr["faults"], fr and fr["at"], fr and mono - fr["mono"], now_mono=mono)
        for member in members:  # unreachable, and docker read back its process is not running
            member["process_down"] = down.get(member["name"]) if member["serving"] is None else None
        quorum = zk_quorum(members, len(ZK_HOSTS))
        serving = sum(1 for x in members if x["serving"])
        for m in members:
            w = was.get(m["name"])
            if not w:
                continue
            if w.get("reachable", True) != m["reachable"]:
                self.event("cluster", f"ZooKeeper {m['name']} " + ("can be reached from the lab again" if m["reachable"] else
                                      "cannot be reached from the lab (whether it is serving is unknown)"))
            if m["serving"] is not None and w.get("serving") is not None and w["serving"] != m["serving"]:
                self.event("cluster", f"ZooKeeper {m['name']} {'is serving again' if m['serving'] else 'says it is not serving'}"
                                      f" ({serving}/{len(members)} members say they serve)")
        was_q = prev.get("quorum", prev.get("up")) if prev else quorum  # no event on the first read
        if was_q is not False and quorum is False:
            self._zk_lost_mono = mono
            self.event("cluster", "ZooKeeper lost its quorum: so many members said they are not serving, or docker "
                                  "read back their process stopped, that the rest cannot form a majority. Expected from "
                                  "how Pulsar works, not measured here: clients already connected to a broker can keep "
                                  "producing and consuming, while anything that needs metadata (a new owner, a ledger "
                                  "rollover, an admin change) waits.")
        elif was_q is True and quorum is None:
            self.event("cluster", "ZooKeeper quorum not established from these reads: no member answered as leader "
                                  f"and {sum(1 for x in members if not x['reachable'])} cannot be reached from the lab")
        elif was_q is False and quorum is True:
            lost = self._zk_lost_mono
            self.event("cluster", "ZooKeeper has a quorum again" + (f" after {mono - lost:.0f}s" if lost else ""))
        # each since with its twin on the lab's monotonic clock (*_mono), for its age (zk_view)
        lost_kept, unk_kept = prev.get("down_since") is not None, prev.get("unknown_since") is not None
        base = {"up": quorum, "quorum": quorum, "members": members, "serving": serving,
                "members_read_from": started, "members_read_to": now,
                "members_read_from_mono": started_mono, "members_read_to_mono": mono,
                "down_since": (prev["down_since"] if lost_kept else now) if quorum is False else None,
                "down_since_mono": (prev.get("down_since_mono") if lost_kept else mono) if quorum is False else None,
                "unknown_since": (prev["unknown_since"] if unk_kept else now) if quorum is None else None,
                "unknown_since_mono": (prev.get("unknown_since_mono") if unk_kept else mono) if quorum is None else None}
        last_registry = prev.get("registry") or {"read_at": None, "from": None, "brokers": None, "bookies": None,
                                                 "bookies_readonly": None, "bundles": None}
        if leader is None:
            return {**base, "leader": None, "znodes": None, "sessions": None, "latency_ms": None, "outstanding": None,
                    "leader_stats_read_at": None, "leader_stats_read_mono": None,
                    "stats_error": "no member answered as leader", "regs": prev.get("regs", {}),
                    "regs_at": prev.get("regs_at"), "regs_mono": prev.get("regs_mono"),
                    **{k: prev.get(k) for k in CONNS_KEYS},
                    "registry": {**last_registry, "error": "no member answered as leader: dump not read"}}
        try:
            sessions = parse_zk_dump(zk_word("dump", leader, 2.0))
            read_at, read_mono = time.time(), time.monotonic()
            # the leader's own ephemeral count, before (its mntr above) and after: the listing is complete
            logic.dump_complete(sessions, stats.get("ephemerals_count"),
                                parse_mntr(zk_word("mntr", leader)).get("ephemerals_count"))
            conns = self.read_conns(members)
            connected = conns.pop("connected")
            held = zk_registrations(sessions)
            label = name_of.label_all(held)
            regs = {label[k]: {"id": k, "expire": v["expire"], "expire_error": v["expire_error"], "sid": v["sid"],
                               **connected(v["sid"]), "bundles": held_bundles(v["paths"], NS)}
                    for k, v in held.items()}
            tree = zk_tree(sessions, NS, name_of)
            for kind in ("brokers", "bookies", "bookies_readonly", "bundles"):
                tree[kind] = [{**x, **connected(x["session"])} for x in tree[kind]]
            # read_mono: the lab's monotonic clock at the read, for its age (meaningless outside the lab)
            registry = {**tree, "from": short_name(leader.rpartition(":")[0]), "read_at": read_at, "read_mono": read_mono,
                        "error": None, "connected_error": conns["conns_err"], **conns}
            regs_at, regs_mono = read_at, read_mono
        except (OSError, ZkReplyError) as e:
            regs, regs_at, regs_mono = prev.get("regs", {}), prev.get("regs_at"), prev.get("regs_mono")
            conns = {k: prev.get(k) for k in CONNS_KEYS}  # the connection reads that went with those registrations
            registry = {**last_registry, "error": f"dump: {type(e).__name__}: {e}"}
        else:
            for msg in logic.bookie_registry_changes(last_registry, registry):
                self.event("cluster", msg)
            now_ids = {r["id"] for r in regs.values()}
            for name, r in (prev.get("regs") or {}).items():  # by raw id: a name can change, the id cannot
                if r.get("id") is not None and r["id"] not in now_ids and r.get("connected") is False:
                    self.event("cluster", f"{name}'s registration is no longer in ZooKeeper's dump; its session was "
                                          "last seen not listed in the members' connection lists read between "
                                          f"{_clock(r.get('conns_from')).removeprefix('at ')} and "
                                          f"{_clock(r.get('conns_to')).removeprefix('at ')} (read one after another, "
                                          "so that does not establish it was disconnected). Whether that "
                                          "session itself ended is not observed here")

        return {**base, "leader": short_name(leader.rpartition(":")[0]), **zk_stats(stats),
                "leader_stats_read_at": stats_at, "leader_stats_read_mono": stats_mono,
                "regs": regs, "regs_at": regs_at, "regs_mono": regs_mono, **conns, "registry": registry}

    @staticmethod
    def read_conns(members: list) -> dict:
        """Which sessions each serving member lists as connected, from `cons` on every serving
        member, read one after another after the dump (contract C25): a time of their own, never
        the dump's.

        {"conns_read_at": the wall completion of the earliest successful cons read, so the
        connection state is never dated later than any part of it was read (None when none
        succeeded); "conns_started_at": the wall start of the first; "conns_member": the members
        whose cons was read, in order; "conns_err": why the connection state is incomplete (a
        member's cons failed, or a member's list was not read for any other reason: it could not be
        asked, or it said it is not serving, which is an answer about serving, not a connection
        list), None when every member's list was read;
        "conns_from": the wall start of the earliest successful cons read, "conns_to": the wall
        completion of the latest one (contract C34: the span those lists were read over; None when
        none succeeded);
        "connected": sid -> {"connected", "connected_by", "connected_at", "conns_from", "conns_to"}}.
        Each wall stamp has its lab-monotonic twin, taken with it (conns_started_mono,
        conns_from_mono, conns_to_mono, connected_mono), for the ages zk_view publishes (C54).
        connected is True when a member listed the session (connected_by that member, connected_at
        that member's own read's completion: each registration keeps its own); False only when
        every member's list was read and none listed it (dated by conns_read_at); None when not
        listed and any member's list is missing (audit 7 #8).

        False is NOT evidence of disconnection (contract C34, audit 8 #5): the lists are read one
        after another, so a session that moves from a member not read yet to one already read is
        in none of them while connected throughout. It means only "not listed in the connection
        lists read over [conns_from, conns_to]"; whether it is connected now is not established."""
        live, members_read, err, first_at, first_mono = {}, [], None, None, None
        started_at, started_mono = time.time(), time.monotonic()
        span_from = span_to = from_mono = to_mono = None
        for hp, m in zip(ZK_HOSTS, members):
            if m["serving"]:
                began, began_mono = time.time(), time.monotonic()
                try:
                    got = cons_sessions(zk_word("cons", hp))
                except (OSError, ZkReplyError) as e:
                    err = err or f"cons on {m['name']}: {type(e).__name__}: {e}"[:200]
                    continue
                at, at_mono = time.time(), time.monotonic()  # this list's completion, both clocks together
                first_mono = at_mono if first_at is None else first_mono
                first_at = at if first_at is None else first_at
                # the span, from the reads' own order: the first read began first, the last completed last
                span_from, from_mono = (began, began_mono) if span_from is None else (span_from, from_mono)
                span_to, to_mono = at, at_mono
                members_read.append(m["name"])
                for sid in got:
                    live.setdefault(sid, (m["name"], at, at_mono))
            else:  # its list was not read: it might hold connections nobody else lists
                err = err or (f"{m['name']} could not be asked" if m["serving"] is None else
                              f"{m['name']} said it is not serving: its connection list was not read")

        span = {"conns_from": span_from, "conns_to": span_to, "conns_from_mono": from_mono, "conns_to_mono": to_mono}

        def connected(sid):  # a member whose cons failed might hold it: unknown, not False
            if sid in live:
                return {"connected": True, "connected_by": live[sid][0], "connected_at": live[sid][1],
                        "connected_mono": live[sid][2], **span}
            unk = err or first_at is None
            return {"connected": None if unk else False, "connected_by": None,
                    "connected_at": None if unk else first_at, "connected_mono": None if unk else first_mono, **span}
        return {"conns_read_at": first_at, "conns_read_mono": first_mono,
                "conns_started_at": started_at if first_at is not None else None,
                "conns_started_mono": started_mono if first_at is not None else None,
                "conns_member": members_read, "conns_err": err if err or first_at is not None else
                "no serving member's connection list was read", **span, "connected": connected}

    @staticmethod
    def zk_member(hp: str, was: dict) -> tuple[dict, dict]:
        """One member: reachable (the lab connected to it), serving (its own answer; null when it
        could not be asked), plus its role, zxid, connections, ephemerals and znodes from mntr and
        srvr, and the last error. Also returns the parsed mntr (empty unless it said it serves and
        srvr did not contradict it).

        Times (contract C12): read_at is the completion of the latest reply of this member that
        said what serving is (mntr, or srvr after it), so a serving answer is never dated by
        another read; mntr_read_at and srvr_read_at are each command's own completion (the latest
        reply of either kind, even a not-serving one); stats_read_at dates the numbers srvr gave
        (role, zxid, epoch, counter, connections, znodes); ephemerals comes from the earlier mntr
        and is dated by its own ephemerals_read_at (mntr's completion), never by srvr. On a
        failed read the last good values stay with their times. A srvr that says the member is not
        serving after its mntr said it serves is the later answer: not serving, and inconsistent
        names both replies with their times. Never a fresh serving answer."""
        name = short_name(hp.rpartition(":")[0])
        keep = {k: was.get(k) for k in ("role", "zxid", "epoch", "counter", "connections", "ephemerals",
                                         "znodes", "read_at", "mntr_read_at", "srvr_read_at", "stats_read_at",
                                         "ephemerals_read_at", *ZK_MEMBER_MONO)}
        base = {"name": name, **keep, "inconsistent": None, "note": None}
        try:
            m = parse_mntr(zk_word("mntr", hp))
        except OSError as e:
            return {**base, "reachable": False, "serving": None, "state": "unreachable",
                    "error": f"mntr: the lab could not connect: {e}"}, {}
        except ZkReplyError as e:
            return {**base, "reachable": True, "serving": None, "state": "unreadable", "error": str(e)}, {}
        mntr_at, mntr_m = time.time(), time.monotonic()
        state = m.get("server_state")
        if not m:
            return {**base, "reachable": True, "serving": False, "state": "not serving", "read_at": mntr_at,
                    "read_mono": mntr_m, "mntr_read_at": mntr_at, "mntr_read_mono": mntr_m, "error": None,
                    "note": "mntr: the member says it is not serving requests"}, m
        out = {**base, "reachable": True, "serving": state in logic.ZK_ROLES,  # parse_mntr refuses others
               "state": state, "read_at": mntr_at, "read_mono": mntr_m, "mntr_read_at": mntr_at,
               "mntr_read_mono": mntr_m}
        try:
            st = parse_srvr_stats(zk_word("srvr", hp))
        except (OSError, ZkReplyError) as e:
            return {**out, "error": f"srvr: {e}"}, m
        srvr_at, srvr_m = time.time(), time.monotonic()
        if not st:  # the later reply says it is not serving: that is the newer answer, and they disagree
            return {**out, "serving": False, "state": "not serving", "read_at": srvr_at, "read_mono": srvr_m,
                    "srvr_read_at": srvr_at, "srvr_read_mono": srvr_m,
                    "inconsistent": {"mntr": state, "mntr_read_at": mntr_at, "srvr": "not serving",
                                     "srvr_read_at": srvr_at},
                    # an answer, not a failed read: the later reply is this member's own answer
                    "error": None,
                    "note": (f"srvr says the member is not serving requests; its mntr just before said {state}: "
                             "the two replies disagree, the later one is taken")}, {}
        mode = st.get("mode")
        if mode != state:  # both say it serves, in different roles (a transition between them)
            known = mode in logic.ZK_ROLES
            out = {**out, "serving": True if known else None, "state": mode if known else "unreadable",
                   "read_at": srvr_at if known else mntr_at, "read_mono": srvr_m if known else mntr_m,
                   "srvr_read_at": srvr_at, "srvr_read_mono": srvr_m,
                   "inconsistent": {"mntr": state, "mntr_read_at": mntr_at, "srvr": mode, "srvr_read_at": srvr_at}}
            if not known:
                return {**out, "error": f"srvr: unrecognized Mode {str(mode)[:40]!r} after mntr said {state}"}, {}
            state, m = mode, {**m, "server_state": mode}
        eph = logic.count_of(m.get("ephemerals_count"))  # a non-negative integer, or unknown
        return {**out, "role": state, **{k: st.get(k) for k in ("zxid", "epoch", "counter", "connections", "znodes")},
                "ephemerals": eph,
                "ephemerals_read_at": mntr_at if eph is not None else None,
                "ephemerals_read_mono": mntr_m if eph is not None else None,
                "read_at": srvr_at, "read_mono": srvr_m, "srvr_read_at": srvr_at, "srvr_read_mono": srvr_m,
                "stats_read_at": srvr_at, "stats_read_mono": srvr_m, "error": None}, m

    @staticmethod
    def port_open(bookie_id: str) -> dict:
        """Does a TCP connect to the bookie's data port succeed, get refused, or fail? Not its HTTP API, which hangs
        while ZooKeeper is away. -> logic.port_probe: {"open", "err", "read_at", "mono"} (contract
        C17): False only when the connection attempt was refused (the outcome only; whether anything
        listens there is not established); a timeout or a DNS failure is None with the error, never "closed"."""
        host, _, port = bookie_id.rpartition(":")
        try:
            addr = (host, int(port or 3181))
        except ValueError as e:
            return {"open": None, "err": f"bad bookie id {bookie_id[:80]!r}: {e}"[:200], "read_at": time.time(),
                    "mono": time.monotonic()}
        return logic.port_probe(lambda a: socket.create_connection(a, 0.5), addr)

    def read_bookie_ports(self, _prev) -> dict:
        """bookie id -> its data port's probe (port_open), for every bookie seen in the last 5 minutes."""
        now = time.monotonic()
        known = [b for b, seen in self.known_bookies.items() if 0 <= now - seen < 300]
        got = dict(zip(known, self.port_pool.map(self.port_open, known)))
        for b, pr in got.items():
            if pr["open"] is True:
                self.known_bookies[b] = now
        return got

    def read_bookie_registry(self, _prev) -> list[str]:
        """Writable bookies, from any bookie's REST API (admin's bookies/all also lists dead ones).
        Raises when no bookie answers: an unreadable registry is unknown, not empty."""
        err = None
        for host in dict.fromkeys([BOOKIE_HOST] + [b.split(":")[0] for b in self.known_bookies]):
            try:
                got = logic.bookie_list(http_json(f"http://{host}:8000/api/v1/bookie/list_bookies?type=rw", timeout=1.5))
                now = time.monotonic()
            except Exception as e:  # noqa: BLE001 - try another bookie
                err = err or e
                continue
            for b in got:
                self.known_bookies[b] = now
            return got
        raise err or RuntimeError("no bookie to ask")

    def bookie_view(self):
        """The bookies to draw, and the facts about each (bookie_facts_of), from the registry's and
        the port probes' current generations. Drawn: shown_bookies (one whose state is unknown,
        including after a failed read, stays)."""
        with self.lock:
            reg, ports = self.sources["bookie registry"].gen, self.sources["bookie ports"].gen
        facts = self.bookie_facts_of(reg, ports, time.time(), time.monotonic())
        shown = shown_bookies(facts)
        label = name_of.label_all(facts)
        return shown, {label[b]: {**f, "id": b} for b, f in facts.items()}

    def bookie_facts_of(self, reg: Generation, ports: Generation, now_wall: float, now_mono: float) -> dict:
        """bookie id -> its facts, each from the given generation of its own source (contract C18):
        registered (None unless the registry generation is current and its latest read succeeded:
        a failed read leaves membership unknown, never "not registered"), rw_read_at / rw_err /
        rw_age_s (that registry read's completion, its source's error, its monotonic age);
        reachable (logic.bookie_facts: the port probe, None when failed or older than the port
        source's stale_after), reachable_err (the probe's own outcome when it is not a current
        connect-or-refused answer: its error, its age, or "not probed yet"), port_read_at,
        port_age_s, and port_err: the port source's own read error only (None when its latest read
        succeeded), kept apart from reachable_err so neither hides the other. When the port source's
        latest read failed, the probes it retained are not current: reachable is None (the retained
        probe stays dated by port_read_at). Unknown is never filtered out (shown_bookies)."""
        reg_src, port_src = self.sources["bookie registry"], self.sources["bookie ports"]
        registered = None if reg.err or reg_src.view(now_wall, reg)["stale"] else reg.value
        probes = ports.value if isinstance(ports.value, dict) else {}
        known = sorted(set(probes) | set(registered or ()) | set(reg.value or ()))
        facts = bookie_facts(known, registered, probes, now_mono, port_src.stale_after)
        if ports.err:  # retained probes after a failed read: what the port says now is unknown
            for f in facts.values():
                if f["reachable"] is not None:
                    f["reachable"] = None
                    f["reachable_err"] = f"the latest port read failed ({ports.err}); this probe is the one kept"[:200]
        rw = {"rw_read_at": reg.read_at, "rw_err": reg.err or None,
              "rw_age_s": None if reg.ok_mono is None else now_mono - reg.ok_mono}
        return {b: {**f, **rw, "port_err": ports.err or None} for b, f in facts.items()}

    def owned_by_read(self, broker_id) -> dict:
        """{"owned": bundles or None, "error", "read_at" (wall), "mono"} for one broker's
        ownedNamespaces. A reply that is not an object, or an entry without is_active, is an error
        (logic.owned_namespaces), never "owns nothing"."""
        try:
            owned = logic.owned_namespaces(
                http_json(f"http://{broker_id}/admin/v2/brokers/{CLUSTER}/{broker_id}/ownedNamespaces", timeout=1.5), NS)
        except Exception as e:  # noqa: BLE001
            return {"owned": None, "error": f"{type(e).__name__}: {e}"[:200], "read_at": None, "mono": None}
        return {"owned": owned, "error": None, "read_at": time.time(), "mono": time.monotonic()}

    def refresh_bundles(self, count, ranges):
        """Partition -> bundle. /lookup/.../bundle only computes the hash range; it assigns nothing.
        A partition whose read fails, or answers a range that is not one of the namespace's
        bundles, keeps its last mapping with the time it was read, and the error says why.

        Each lookup is dated by its own completion, stamped inside the worker (wall in
        part_bundle_at, monotonic in part_bundle_mono): never by when its result is consumed, which
        waits for every earlier partition's lookup (audit 7 #2). The aggregate sub-reading
        "part_bundle" is dated separately, when the last lookup is in."""
        def one(n):
            try:
                b = self.get(f"lookup/v2/topic/persistent/{NS}/{TOPIC_NAME}-partition-{n}/bundle", text=True)
                return n, b, None, time.time(), time.monotonic()
            except Exception as e:  # noqa: BLE001
                return n, None, f"{type(e).__name__}: {e}"[:200], None, None
        errs = []
        for n, b, err, done_at, done_mono in self.pool.map(one, range(count)):
            if b and b in ranges:
                self.part_bundle[n], self.part_bundle_at[n], self.part_bundle_mono[n] = b, done_at, done_mono
                self.part_bundle_err[n] = None
            else:
                self.part_bundle_err[n] = err or f"answered {b[:40]!r}, not a bundle of {NS}"
                errs.append(f"partition {n}: {self.part_bundle_err[n]}")
        self.part_bundle = {n: b for n, b in self.part_bundle.items() if n < count and b in ranges}
        self.part_bundle_at = {n: t for n, t in self.part_bundle_at.items() if n in self.part_bundle}
        self.part_bundle_mono = {n: t for n, t in self.part_bundle_mono.items() if n in self.part_bundle}
        self.part_bundle_err = {n: e for n, e in self.part_bundle_err.items() if n < count}
        self.sub_reading("part_bundle", "; ".join(errs) or None)

    def bundle_of(self, n: int, ranges: set, ranges_read_at: float | None, ranges_err: str | None,
                  ranges_read_mono: float | None = None) -> dict:
        """Partition n's bundle with its provenance (contract C19): {"bundle", "bundle_lookup_at",
        "bundle_read_at", "bundle_err", "bundle_lookup_mono", "bundle_read_mono"} (the last two:
        the same instants on the lab's monotonic clock, for C51's ages; None when unknown). bundle_lookup_at: when its latest successful lookup
        completed. A partition's hash never changes, so a bundle range still listed by a bundle-
        ranges read of this pass still contains it: bundle_read_at is the later of the lookup and
        that ranges read. bundle_err is None only when the latest lookup of this partition succeeded
        and this pass's ranges read lists its bundle; otherwise the bundle is not current evidence
        (snapshot_cluster then gives the partition no owner)."""
        b, looked = self.part_bundle.get(n), self.part_bundle_at.get(n)
        err = self.part_bundle_err.get(n)
        if err:
            err = f"its latest bundle lookup failed: {err}"
        elif b is None:
            err = "its bundle was never looked up"
        elif ranges_err or ranges_read_at is None:
            err = f"the namespace's bundles were not read in this pass ({ranges_err or 'never read'})"
        elif b not in ranges:
            err = f"its bundle {b} is no longer one of {NS}'s bundles"
        at = max(looked, ranges_read_at) if err is None else looked
        looked_m = self.part_bundle_mono.get(n) if looked is not None else None
        at_m = ((max(looked_m, ranges_read_mono) if logic.finite(looked_m) and logic.finite(ranges_read_mono)
                 else None) if err is None else looked_m)
        return {"bundle": b, "bundle_lookup_at": looked, "bundle_read_at": at, "bundle_err": err,
                "bundle_lookup_mono": looked_m, "bundle_read_mono": at_m}

    def sub_reading(self, name: str, error: str | None):
        """Record one admin sub-reading: on success its read_at moves; on failure it keeps the last
        read_at and carries the error, so a value kept from an old read says how old it is."""
        last = self.readings.get(name) or {"read_at": None, "read_mono": None}
        self.readings[name] = ({"read_at": time.time(), "read_mono": time.monotonic(), "error": None} if error is None
                               else {"read_at": last["read_at"], "read_mono": last.get("read_mono"), "error": error})

    @staticmethod
    def broker_get(broker_id: str, path: str, text: bool = False, timeout: float = 2.0):
        """A GET on one broker that never follows a redirect: a redirect is an error here."""
        with open_no_redirect(f"http://{broker_id}/{path}", timeout) as r:
            body = r.read()
        return body.decode() if text else logic.loads_strict(body)

    def broker_metrics(self, broker_id: str) -> dict:
        """Topic-level readings of our partitions this broker has loaded, from its /metrics
        (see logic.topic_metrics: generated from loaded topics only, no lookup)."""
        try:
            text = self.broker_get(broker_id, "metrics/", text=True, timeout=2.0)
            got = topic_metrics(text, TOPIC_PREFIX, SUB)
            return {"parts": got, "read_at": time.time(), "mono": time.monotonic(), "error": None,
                    "process_start": process_start(text)}
        except Exception as e:  # noqa: BLE001 - reported per partition
            return {"parts": None, "read_at": None, "mono": None, "error": f"/metrics: {type(e).__name__}: {e}"[:200],
                    "process_start": None}

    def read_precise(self, broker_id: str) -> tuple[bool | None, str | None]:
        """Whether this broker reports its subscription backlog exactly: its own
        exposePreciseBacklogInPrometheus (backlog_precision says why it decides). (True | False,
        None) or (None, why it is unknown)."""
        r = self.read_runtime(broker_id)
        return r["precise"], r["error"]

    def read_runtime(self, broker_id: str) -> dict:
        """One read of this broker's runtime configuration (GET admin/v2/brokers/configuration/
        runtime: broker-local, read-only), and the two settings the lab takes from it: {"precise"
        (exposePreciseBacklogInPrometheus: True | False | None), "error" (why precise is None),
        "session" (logic.session_timeout_conf: its configured ZooKeeper session timeout, C24),
        "read_at" (wall completion; None when the read failed)}."""
        try:
            conf = self.broker_get(broker_id, "admin/v2/brokers/configuration/runtime", timeout=3.0)
        except Exception as e:  # noqa: BLE001 - nothing read
            why = f"{type(e).__name__}: {e}"
            return {"precise": None, "error": f"its backlog setting could not be read ({why})"[:200],
                    "session": {"seconds": None, "key": None, "err": f"its runtime configuration could not be read ({why})"[:200]},
                    "read_at": None}
        read_at = time.time()
        v = conf.get("exposePreciseBacklogInPrometheus") if isinstance(conf, dict) else None
        precise, err = (v == "true", None) if v in ("true", "false") else (
            None, f"its backlog setting could not be read (ValueError: exposePreciseBacklogInPrometheus is {str(v)[:40]!r})")
        return {"precise": precise, "error": err, "session": logic.session_timeout_conf(conf), "read_at": read_at}

    def precision_view(self, metrics: dict, id_of: dict) -> dict:
        """Contract C21, per broker label whose /metrics was read this pass: {"precise", "error",
        "read_at", "process_start"}. The setting is not dynamic, so a reading holds for the process
        that gave it: it is kept while the broker's process_start_time_seconds (from the /metrics
        just read) stays the same, re-read after PRECISE_TTL_S, and retried after a failure. A
        broker whose process start is not in its /metrics cannot be bound to the running process:
        unknown."""
        mono = time.monotonic()
        need = []
        for name, m in metrics.items():
            bid, start = id_of[name], m.get("process_start")
            e = self.precise_seen.get(bid)
            if start is None or m.get("parts") is None:
                continue
            if (e is None or e["start"] != start or mono - e["mono"] > PRECISE_TTL_S
                    or (e["precise"] is None and mono - e["mono"] > PRECISE_RETRY_S)):
                need.append((bid, start))
        for (bid, start), r in zip(need, self.pool.map(lambda x: self.read_runtime(x[0]), need)):
            self.precise_seen[bid] = {"start": start, "precise": r["precise"], "error": r["error"],
                                      "read_at": time.time(), "mono": time.monotonic(),
                                      "session": r["session"], "conf_read_at": r["read_at"]}
        live = {id_of[n] for n in metrics}
        self.precise_seen = {b: e for b, e in self.precise_seen.items() if b in live}
        out = {}
        for name, m in metrics.items():
            e, start = self.precise_seen.get(id_of[name]), m.get("process_start")
            if m.get("parts") is None:
                out[name] = {"precise": None, "error": m.get("error"), "read_at": None, "process_start": None}
            elif start is None or e is None or e["start"] != start:
                out[name] = {"precise": None, "error": "its /metrics has no process_start_time_seconds, so its "
                             "backlog setting cannot be bound to the running process", "read_at": None,
                             "process_start": start}
            else:
                out[name] = {"precise": e["precise"], "error": e["error"], "read_at": e["read_at"], "process_start": start}
        return out

    def session_view(self, metrics: dict, id_of: dict) -> dict:
        """Contract C24, from the runtime-configuration reads precision_view keeps (one per broker
        process, so each value holds for the process that gave it): logic.session_timeout_view over
        the brokers whose runtime configuration was read this pass, falling back to SESSION_TIMEOUT (assumed)."""
        reads = {}
        for name, m in metrics.items():
            e, start = self.precise_seen.get(id_of[name]), m.get("process_start")
            if m.get("parts") is None or start is None or e is None or e["start"] != start:
                reads[name] = {"session": None, "read_at": None,
                               "error": m.get("error") or "its runtime configuration is not bound to the running process"}
            else:
                reads[name] = {"session": e.get("session"), "read_at": e.get("conf_read_at"), "error": None}
        return logic.session_timeout_view(reads, SESSION_TIMEOUT)

    def broker_snapshot(self, broker_id: str) -> dict:
        """Consumers of our partitions from this broker's broker-stats snapshot (no lookup; see
        logic.broker_stats_consumers). The snapshot carries no timestamp, so its age is bounded
        from what was observed: when its content last changed between two reads, it was rebuilt
        after the earlier one (generated_after); before a change is seen, generated_after is None."""
        try:
            body = self.broker_get(broker_id, "admin/v2/broker-stats/topics", text=True, timeout=2.0)
            consumers = broker_stats_consumers(logic.loads_strict(body), NS, TOPIC_PREFIX, SUB)
        except Exception as e:  # noqa: BLE001
            return {"consumers": None, "read_at": None, "mono": None, "generated_after": None,
                    "generated_after_mono": None, "error": f"broker-stats/topics: {type(e).__name__}: {e}"[:200]}
        now, mono = time.time(), time.monotonic()
        snap = self.snaps[broker_id] = snapshot_seen(self.snaps.get(broker_id),
                                                     hashlib.sha256(body.encode()).hexdigest(), now, mono)
        return {"consumers": consumers, "read_at": now, "mono": mono,
                "generated_after": snap["generated_after"], "generated_after_mono": snap["generated_after_mono"],
                "error": None}

    def snapshot_cluster(self, tick: int, prev: dict) -> dict:
        # A null or malformed broker list raises: an error frame, every ownership unknown.
        broker_ids = logic.broker_list(self.adm(f"brokers/{CLUSTER}"))
        bookie_ids, facts = self.bookie_view()  # read by their own sources, never waited on here
        name_of.refresh(broker_ids + bookie_ids)
        label = name_of.label_all(broker_ids)
        id_of = {label[b]: b for b in broker_ids}
        registered = sorted(id_of)
        answers = dict(zip(registered, self.pool.map(self.owned_by_read, [id_of[n] for n in registered])))
        owned = {n: a["owned"] for n, a in answers.items()}
        claims = {n: {"at": a["read_at"], "mono": a["mono"]} for n, a in answers.items() if a["owned"] is not None}
        owned_at, owned_mono = time.time(), time.monotonic()  # every broker's answer (or failure) is in
        down = self.track_brokers(id_of, owned, prev)
        down_mono = self.down_mono_view(id_of)

        ranges_at, ranges_mono, ranges_err = None, None, None  # this pass's bundle-ranges read: completion, or its error
        try:
            ranges = logic.bundle_ranges(self.adm(f"namespaces/{NS}/bundles"))
            ranges_at, ranges_mono = time.time(), time.monotonic()
            self.sub_reading("bundle_ranges", None)
        except Exception as e:  # noqa: BLE001 - keep the last ranges, marked with their read time
            ranges = None if prev.get("bundles") is None else [b["range"] for b in prev["bundles"]]
            ranges_err = f"{type(e).__name__}: {e}"[:200]
            self.sub_reading("bundle_ranges", ranges_err)
        unread_ranges = ranges is None  # never read: bundles stay null (unread), never "no bundles"
        ranges = ranges or []
        states = bundle_states(ranges, registered, owned, prev.get("bundle_states"))
        reg = (self.zk or {}).get("registry") or {}
        locks, lock_read = logic.last_dump(reg)
        states = logic.lock_check(states, locks, lock_read, claims, id_of, time.monotonic(), LOCK_MAX_AGE,
                                  reg.get("error") or None)
        self.emit_events(self.lock_events, states, prev.get("bundle_states") or {})
        self.track_orphans(states, set(ranges), id_of)

        try:  # partitioned metadata: read from the metadata store, no ownership involved
            count = logic.partition_count(self.adm(f"persistent/{NS}/{TOPIC_NAME}/partitions"))
            self.sub_reading("partition_count", None)
            inventory = inventory_view(self.readings["partition_count"], count)
        except Exception as e:  # noqa: BLE001
            # The last pass's partitions stay drawn, but they are not the inventory: totals over
            # them and any "none" drawn from them are unknown (inventory.partitions_known false).
            count = len(prev.get("partitions") or [])
            self.sub_reading("partition_count", f"{type(e).__name__}: {e}"[:200])
            inventory = inventory_view(self.readings["partition_count"], None)
        if (tick % BUNDLE_REFRESH == 1 or ranges != [b["range"] for b in prev.get("bundles") or []]
                or any(n not in self.part_bundle or self.part_bundle_err.get(n) for n in range(count))):
            self.refresh_bundles(count, set(ranges))

        # Stats are read only from brokers' own reports of the topics they have loaded (/metrics
        # and the broker-stats snapshot): never a topic's stats endpoint, whose ownership check
        # can make the asked broker take an unowned bundle.
        answering = [n for n in registered if owned[n] is not None]
        metrics = dict(zip(answering, self.pool.map(lambda n: self.broker_metrics(id_of[n]), answering)))
        snaps = dict(zip(answering, self.pool.map(lambda n: self.broker_snapshot(id_of[n]), answering)))
        led_gen = self.sources["ledger metadata"].gen  # one generation: its value with its error
        ledgers = (led_gen.value or {}).get("summary", {})
        old = {p["n"]: p for p in prev.get("partitions", [])}
        parts = []
        for n in range(count):
            o = old.get(n, {})
            bundle = self.bundle_of(n, set(ranges), ranges_at, ranges_err, ranges_mono)
            # a mapping that is not current evidence (C19) gives no owner; the last one stays for display
            p = {"n": n, **bundle,
                 "ownership_read_at": owned_at, "ownership_read_mono": owned_mono,
                 "claim_read_at": None, "claim_read_mono": None, "lock_known": None, "lock_owner": None,
                 "lock_read_at": None, "lock_read_mono": None, "lock_err": "no bundle state for this partition",
                 "lock_last": None,
                 **partition_state(None if bundle["bundle_err"] else bundle["bundle"], states,
                                   o.get("owner") or o.get("last_owner") if bundle["bundle_err"] else o.get("last_owner")),
                 # not read this tick: unknown (null), not zero; backlog keeps the last reading with its read time
                 "rate_in": None, "rate_out": None, "publishers": None, "consumers": None, "unacked": None,
                 # each kept reading keeps its lab-monotonic twin too, so its age (C51) stays its own
                 "blocked": None, "backlog": o.get("backlog"), "stats_read_at": o.get("stats_read_at"),
                 "stats_read_mono": o.get("stats_read_mono"),
                 "stats_from": None, "stats_error": None, "fresh": False,
                 "subs": o.get("subs"), "subs_read_at": o.get("subs_read_at"), "subs_read_mono": o.get("subs_read_mono"),
                 "subs_generated_after": o.get("subs_generated_after"),
                 "subs_generated_after_mono": o.get("subs_generated_after_mono"), "subs_error": None,
                 "active": None,  # Failover's active consumer is only in the topic stats endpoint: not read
                 **{k: o.get(k) for k in ("ledger", "ledger_state", "ensemble", "ensemble_changes",
                                          "ledger_read_at", "ledger_read_mono", "ledger_read_started")},
                 "ledger_error": "no ledger metadata read yet" if n not in ledgers else None}
            p.update(ledgers.get(n, {}))
            # the catalog listing behind those fields (audit round 17, finding 4): its wall and monotonic
            # times, its failure (a failed listing keeps the earlier one), and how many listed ledgers
            # could not be placed; a guided run takes a ledger as newest only over a current, complete one
            lcov = (led_gen.value or {}).get("coverage") if isinstance(led_gen.value, dict) else None
            lcov = lcov if isinstance(lcov, dict) else {}
            p.update(ledger_listed_at=lcov.get("listed_at"), ledger_listed_mono=lcov.get("listed_mono"),
                     ledger_listing_error=lcov.get("listing_error") or led_gen.err or None,
                     ledger_unresolved=lcov.get("unresolved"))
            if led_gen.err and n in ledgers:  # a reading kept after a failed read is not current (as #6)
                p["ledger_error"] = (f"the latest ledger metadata read failed ({led_gen.err}); this is the reading "
                                     f"kept" + (f"; {p['ledger_error']}" if p.get("ledger_error") else ""))[:300]
            partition_stats(p, metrics, snaps)
            p["claim_err"] = claim_error(p, answers)
            parts.append(p)
        precision = self.precision_view(metrics, id_of)
        session = self.session_view(metrics, id_of)
        precise = {n: v["precise"] for n, v in precision.items()}
        for p in parts:  # C21, per partition: the precision of the broker that gave this pass's backlog
            p["backlog_precise"] = precise.get(p["stats_from"]) if p["stats_from"] and p["backlog"] is not None else None

        bookie_label = name_of.label_all(bookie_ids)
        return {"brokers": registered, "bookies": [bookie_label[b] for b in bookie_ids], "bookie_facts": facts,
                "broker_ids": broker_ids, "bookie_ids": bookie_ids, "broker_names": id_of,
                "bookie_names": {label: f["id"] for label, f in facts.items()}, "down": down, "down_mono": down_mono,
                "backlog_precise": logic.backlog_precise(parts, precise), "backlog_precision": precision,
                "session_conf": session,
                "broker_errors": {n: a["error"] for n, a in answers.items() if a["error"]},
                "orphans": self.orphan_view(),
                "bundle_states": states, "bundles": None if unread_ranges else [{"range": r, **states[r]} for r in ranges],
                "partitions": parts, "inventory": inventory,
                "readings": {k: dict(v) for k, v in self.readings.items()}, "error": ""}

    def read_ledgers(self, _prev) -> dict:
        """Per partition: the ledgers and cursor ledgers whose metadata names its managed ledger,
        read from a bookie's HTTP API (logic: ledger_tags, ledger_kind, ledger_view,
        partition_ledgers). No broker is asked, so no read here can move ownership.

        An incremental catalog: every pass lists the ledger ids (one call), forgets deleted ones,
        and reads metadata from three queues that share LEDGER_READS_PER_PASS reads in turn, so
        none can starve another: discovery (ledgers never read, newest first), refresh (this
        topic's ledgers not yet CLOSED, least recently read first: a closed ledger's metadata no
        longer changes) and retry (reads that failed, and metadata that does not say what it
        belongs to, again after a backoff that doubles from LEDGER_RETRY_S to LEDGER_RETRY_MAX_S).
        Only the newest LEDGER_CATALOG_MAX ledgers are kept; every ledger left unplaced by either
        limit, by a failed read or by unplaceable metadata is counted as unresolved, which makes
        each partition's membership incomplete (see coverage, whose queues say how long the oldest
        waits). Each reading keeps when its read started and completed (read_started, read_at); a
        failed re-read keeps the older reading with reread_error, and it is never current.

        -> {"detail": [per partition], "summary": {n: the ledger fields the map draws}, "coverage"}"""
        c = self.cluster  # one generation
        count = len(c.get("partitions") or [])
        hosts = list(dict.fromkeys([BOOKIE_HOST] + [b.split(":")[0] for b in c.get("bookie_ids") or []]))
        ids, err, listed_at, listed_mono = None, None, None, None
        for host in hosts:
            try:
                ids = logic.ledger_ids(http_json(f"http://{host}:8000/api/v1/ledger/list/", timeout=3))
                listed_at, listed_mono = time.time(), time.monotonic()  # the listing's completion (C54)
                break
            except Exception as e:  # noqa: BLE001 - try another bookie
                err = f"{host}: {type(e).__name__}: {e}"[:200]
        if ids is None:
            msg = f"no bookie listed the ledgers: {err}"
            if isinstance(_prev, dict):  # the kept catalog, marked with the failed listing (audit 16 #5)
                raise FailedRead(listing_failed(_prev, msg, time.time(), time.monotonic()), msg)
            raise RuntimeError(msg)
        now_m, cat = time.monotonic(), self.catalog
        kept = set(ids[-LEDGER_CATALOG_MAX:])  # ids only grow: the newest are kept
        for lid in [lid for lid in cat if lid not in kept]:
            del cat[lid]  # deleted from BookKeeper, or beyond retention
        self.first_listed = {lid: self.first_listed.get(lid, now_m) for lid in kept}
        queues = {
            "discovery": [lid for lid in reversed(ids) if lid in kept and lid not in cat],
            "refresh": sorted((lid for lid, e in cat.items() if e["kind"] in ("data", "cursor") and not e["closed"]),
                              key=lambda lid: (cat[lid].get("read_mono") or 0.0, -lid)),
            "retry": sorted((lid for lid, e in cat.items() if e.get("retry_mono") is not None
                             and not (e["kind"] in ("data", "cursor") and not e["closed"])
                             and e["retry_mono"] <= now_m), key=lambda lid: cat[lid]["retry_mono"])}
        todo, heads = [], {k: 0 for k in queues}
        while len(todo) < LEDGER_READS_PER_PASS and any(heads[k] < len(q) for k, q in queues.items()):
            for k, q in queues.items():  # one from each queue in turn
                if heads[k] < len(q) and len(todo) < LEDGER_READS_PER_PASS:
                    todo.append(q[heads[k]])
                    heads[k] += 1

        def one(lid):
            # both completion clocks are taken here, in the worker, when the server read returns
            # (audit 15 #4): the ordered map below may collect a fast read behind a slow one
            started, started_m = time.time(), time.monotonic()
            md, why = self.ledger_metadata(lid)
            return lid, started, started_m, time.time(), time.monotonic(), md, why
        for lid, started, started_m, done, done_m, md, why in self.ledger_pool.map(one, todo):
            was = cat.get(lid)
            if md is None:
                if was is not None and was["kind"] != "unread":
                    # keeps the last reading, dated; reread_error says it is not current
                    was.update(error=f"metadata not re-read: {why}", reread_error=why)
                    if was.get("retry_mono") is not None:
                        self._backoff(was, now_m)
                else:
                    cat[lid] = self._backoff({"kind": "unread", "error": why, "tries": (was or {}).get("tries", 0)},
                                             now_m)
                continue
            e = cat[lid] = self.catalog_entry(lid, md, done, started, started_m, done_m)
            if e["kind"] == "unclassified" or (e["kind"] == "data" and e["view"] is None):
                e["tries"] = (was or {}).get("tries", 0)
                self._backoff(e, now_m)  # what it is may become readable: asked again later

        names = {managed_ledger_name(NS, f"{TOPIC_NAME}-partition-{n}"): n for n in range(count)}
        data: dict = {n: [] for n in range(count)}
        curs: dict = {n: [] for n in range(count)}
        unresolved, tally = [], {"unread": 0, "unclassified": 0, "pending": 0}
        for lid in ids:
            e = cat.get(lid)
            if e is None or e["kind"] in ("unread", "unclassified"):
                unresolved.append(lid)
                key = "pending" if e is None and lid in kept else None if e is None else e["kind"]
                if key:
                    tally[key] += 1
                continue
            n = names.get(e.get("ml"))
            if n is None:
                continue  # another component's, another topic's, or a partition past the count
            stamp = {"read_at": e["read_at"], "read_started": e["read_started"], "read_mono": e.get("read_mono"),
                     "error": e["error"], "reread_error": e.get("reread_error")}
            if e["kind"] == "cursor":
                curs[n].append({"name": e["cursor"], "ledger": lid, "state": e["state"], **stamp})
            else:
                data[n].append({**(e["view"] or {"id": lid, "state": None, "open": None, "entries": None, "size": None,
                                                  "E": None, "Qw": None, "Qa": None, "segments": None}), **stamp})
        taken = {k: set(q[:heads[k]]) for k, q in queues.items()}

        def waiting(k, since):
            left = [lid for lid in queues[k] if lid not in taken[k]]
            ages = [now_m - since(lid) for lid in left]
            return {"queued": len(queues[k]), "read_this_pass": heads[k], "waiting": len(left),
                    "oldest_wait_s": max(ages) if ages else None}
        backing_off = sum(1 for e in cat.values() if e.get("retry_mono") is not None and e["retry_mono"] > now_m)
        unplaced_ages = [now_m - self.first_listed[lid] for lid in unresolved if lid in self.first_listed]
        coverage = {"listed": len(ids), "listed_at": listed_at, "listed_mono": listed_mono,
                    "listing_error": None, "listing_failed_at": None, "listing_failed_mono": None,
                    "unresolved": len(unresolved), **tally,
                    "beyond_retention": len(ids) - len(kept), "read_this_pass": len(todo),
                    "reads_per_pass": LEDGER_READS_PER_PASS, "retention": LEDGER_CATALOG_MAX,
                    # how long each queue's oldest waiting ledger has waited: since it was first listed
                    # (discovery, retry) or since its last successful read (refresh)
                    "queues": {"discovery": waiting("discovery", lambda lid: self.first_listed[lid]),
                               "refresh": waiting("refresh", lambda lid: cat[lid].get("read_mono") or now_m),
                               "retry": {**waiting("retry", lambda lid: self.first_listed[lid]),
                                         "backing_off": backing_off}},
                    "oldest_unresolved_s": max(unplaced_ages) if unplaced_ages else None}
        membership = None if not unresolved else (
            f"{len(unresolved)} of {len(ids)} listed ledgers could not be placed ({tally['unread']} unreadable, "
            f"{tally['unclassified']} with metadata that names no owner, {tally['pending']} not read yet, "
            f"{coverage['beyond_retention']} beyond the catalog's {LEDGER_CATALOG_MAX}): ledger counts are incomplete")
        detail, summary = [], {}
        for n in range(count):
            d = {"n": n, **partition_ledgers(data[n], curs[n], LEDGERS_KEPT, unresolved), "read_at": listed_at,
                 "read_mono": listed_mono, "error": membership, "listing_error": None}
            detail.append(d)
            newest = d["ledgers"][-1] if d["ledgers"] else None
            drawn = ledger_summary(d) or {"ledger": newest and newest["id"], "ledger_state": newest and newest["state"],
                                          "ensemble": None, "ensemble_changes": None}
            # The drawn newest ledger is in doubt when a newer one could not be placed.
            doubt = d["current_ledger_why"] if not d["newest_known"] else None
            summary[n] = {**drawn, "ledger_read_at": newest and newest["read_at"],
                          "ledger_read_mono": newest.get("read_mono") if newest else None,
                          "ledger_read_started": newest and newest["read_started"],
                          "ledger_error": (newest and newest["error"]) or doubt,
                          "current_ledger": d["current_ledger"], "current_ledger_why": d["current_ledger_why"],
                          # this partition's newest ledger's E/Qw/Qa, from that ledger's own metadata read
                          "quorum": None if not newest or newest.get("E") is None else {
                              "ledger": newest["id"], "E": newest.get("E"), "Qw": newest.get("Qw"),
                              "Qa": newest.get("Qa"), "read_at": newest.get("read_at"),
                              "read_mono": newest.get("read_mono"),
                              "error": (newest.get("error") or doubt)}}
        return {"detail": detail, "summary": summary, "coverage": coverage}

    @staticmethod
    def _backoff(e: dict, now_m: float) -> dict:
        """Schedule an entry's next read: LEDGER_RETRY_S after its first failure, doubling."""
        e["tries"] = e.get("tries", 0) + 1
        doublings = min(e["tries"] - 1, LEDGER_RETRY_DOUBLINGS)  # capped before 2 ** n: never overflows
        e["retry_mono"] = now_m + min(LEDGER_RETRY_MAX_S, LEDGER_RETRY_S * 2 ** doublings)
        return e

    def catalog_entry(self, lid, md, t_read, started=None, started_mono=None, read_mono=None) -> dict:
        """What one ledger's metadata says it is. Only this topic's ledgers keep their view (and
        are re-read until CLOSED); another component's or topic's keep their kind alone. t_read:
        wall time the read completed (read_at); read_mono: the same completion on the lab's
        monotonic clock, taken with t_read where the read ran (now when not given); started: when
        it began (read_started)."""
        read_mono = time.monotonic() if read_mono is None else read_mono
        tags = ledger_tags(md)
        kind = logic.ledger_kind(tags)
        if kind in ("data", "cursor") and not (tags["managed_ledger"] or "").startswith(ML_PREFIX):
            kind = "foreign"
        e = {"kind": kind, "ml": tags["managed_ledger"] if kind in ("data", "cursor") else None,
             "cursor": tags["cursor"], "state": md.get("state"), "closed": md.get("state") == "CLOSED",
             "read_at": t_read, "read_started": started, "read_mono": read_mono, "error": tags["error"],
             "reread_error": None, "view": None, "tries": 0, "retry_mono": None}
        if kind == "data":
            try:
                e["view"] = ledger_view(md, name_of, ledger_id=lid)
                self.remember_md(lid, md, t_read, read_mono if started_mono is None else started_mono)
            except ValueError as ex:
                e["error"] = str(ex)
        return e

    def read_bookie_nodes(self, prev) -> list:
        """Per bookie seen in the last 5 minutes, three separate readings, each with its own
        read_at and error: mode (HTTP state), entries added and their rate (/metrics), and disk."""
        now = time.monotonic()
        was = {b["id"]: b for b in prev or []}
        known = sorted(b for b, seen in self.known_bookies.items() if 0 <= now - seen < 300)
        return list(self.node_pool.map(lambda b: self.bookie_node(b, was.get(b, {})), known))

    def bookie_node(self, bid, was) -> dict:
        base = f"http://{bid.rpartition(':')[0]}:8000"

        def read(key, blank, fn):
            try:
                return {**fn(), "read_at": time.time(), "read_mono": time.monotonic(), "error": None}
            except Exception as e:  # noqa: BLE001 - keep the last good reading, say why it is old
                return {**(was.get(key) or {**blank, "read_at": None, "read_mono": None}),
                        "error": f"{type(e).__name__}: {e}"[:200]}

        def adds():
            text = http_text(f"{base}/metrics", timeout=2)
            total, why = logic.bookie_adds_checked(text)  # duplicate series checked, not summed (audit 9 #9)
            if total is None:
                raise ValueError(why)
            # The rate needs both readings from one process (process_start_time_seconds) and a
            # monotonic interval: a restart can pass the old total before the next read.
            last = was.get("adds") or {}
            prev = {"total": last.get("total"), "start": last.get("process_start"), "mono": self.adds_mono.get(bid)}
            cur = {"total": total, "start": process_start(text), "mono": time.monotonic()}
            self.adds_mono[bid] = cur["mono"]
            rate = counter_rate(prev, cur)
            return {"total": total, "per_s": rate, "process_start": cur["start"],
                    "window_s": round(cur["mono"] - prev["mono"], 1) if rate is not None else None}

        def disk():
            return logic.bookie_disk(http_json(f"{base}/api/v1/bookie/info", timeout=1.5))

        return {"id": bid, "name": name_of(bid),
                "state": read("state", {"mode": None, "running": None, "shutting_down": None},
                              lambda: bookie_mode(http_json(f"{base}/api/v1/bookie/state", timeout=1.5))),
                "adds": read("adds", {"total": None, "per_s": None, "window_s": None, "process_start": None}, adds),
                "disk": read("disk", {"free_bytes": None, "total_bytes": None}, disk)}

    def internals_view(self, gens: dict | None = None, now_mono: float | None = None, zv: dict | None = None) -> dict:
        """Lower-level readings, each item with its own read_at and error, from the given captured
        generations (contract C11: a frame's own; the current ones when gens is None)."""
        if gens is None:
            with self.lock:
                gens = {name: s.gen for name, s in self.sources.items()}
        lg = gens["ledger metadata"]
        led = lg.value or {}
        zk = gens["zookeeper"].value or {}
        now = time.monotonic() if now_mono is None else now_mono
        zv = self.zk_view(zk, now) if zv is None else zv  # frame_view passes the frame's own
        nodes = gens["bookie nodes"].value
        # each bookie node reading (state, adds, disk) with read_age_s: lab-monotonic age at now
        nodes = [{**b, **{k: aged(b.get(k), now, (("read_mono", "read_age_s"),)) for k in ("state", "adds", "disk")
                          if isinstance(b.get(k), dict)}} if isinstance(b, dict) else b
                 for b in nodes] if isinstance(nodes, list) else nodes
        # audit 16 #5: the source's error (a failed listing among them) reaches every partition's
        # detail and the coverage, so a kept catalog is never shown as a current one
        src_err = lg.err or None
        detail = ledger_detail_view(led.get("detail"), now)
        if isinstance(detail, list):
            detail = [{**d, "source_error": src_err} if isinstance(d, dict) else d for d in detail]
        cov = aged(led.get("coverage"), now, (("listed_mono", "listed_age_s"),
                                              ("listing_failed_mono", "listing_failed_age_s")))
        return {"ledgers": detail,
                "ledger_coverage": None if cov is None else {**cov, "source_error": src_err},
                "zk_registry": zv.get("registry"), "zk_members": zv.get("members"),
                "bookies": nodes, "disk_scope": DISK_SCOPE}

    def track_brokers(self, id_of: dict, owned: dict, prev: dict) -> dict:
        """Silent brokers (registered, HTTP not answering) and brokers that left brokers/<cluster>,
        tracked by broker id. id_of: label -> id of the registered brokers; owned: label -> what it
        reported owning (None: no answer). -> {label: when it stopped answering} of silent ones."""
        now, mono = time.time(), time.monotonic()  # wall times are shown; durations use mono
        for name, bid in id_of.items():
            if owned[name] is None:
                if bid not in self.down_since:
                    self.down_since[bid], self.down_mono[bid] = now, mono
                    self.orphans[bid] = {"name": name, "since": now, "mono": mono, "why": "silent", "left_at": None,
                                         "left_mono": None, "done_at": None,
                                         "bundles": set(self.last_owned.get(bid, ()))}
                elif bid in self.orphans:
                    self.orphans[bid]["name"] = name
            else:
                self.down_since.pop(bid, None)
                self.down_mono.pop(bid, None)
                self.last_owned[bid] = owned[name]
                self.orphans.pop(bid, None)  # it answers (again): nothing orphaned
        was = {i: n for n, i in (prev.get("broker_names") or {}).items()}
        for bid in sorted(set(prev.get("broker_ids") or []) - set(id_of.values())):
            o = self.orphans.get(bid)
            name = (o or {}).get("name") or was.get(bid) or bid
            if o and o["left_at"] is None:
                o["left_at"], o["left_mono"] = now, mono
                self.event("cluster", f"{name} left brokers/{CLUSTER} {round(mono - o['mono'])}s after the lab's reads of "
                                      f"it started failing: its registration is gone, so its ZooKeeper session ended or "
                                      f"it unregistered ({len(id_of)} brokers)")
            elif not o:
                self.orphans[bid] = {"name": name, "since": now, "mono": mono, "why": "left", "left_at": now,
                                     "left_mono": mono, "done_at": None, "bundles": set(self.last_owned.get(bid, ()))}
                self.event("cluster", f"{name} left brokers/{CLUSTER} ({len(id_of)} brokers)")
        label = {i: n for n, i in id_of.items()}
        self.down_since = {b: t for b, t in self.down_since.items() if b in label}
        self.down_mono = {b: m for b, m in self.down_mono.items() if b in label}
        return {label[b]: t for b, t in self.down_since.items()}

    def down_mono_view(self, id_of: dict) -> dict:
        """label -> lab-monotonic time its HTTP stopped answering, for the labels track_brokers
        returned (C57: aged as down_age_s at a frame's capture); null when not known."""
        return {label: self.down_mono.get(bid) for label, bid in id_of.items() if bid in self.down_since}

    def lock_events(self, states, prev):
        """Two dated observations and whether they disagree: a broker's claim and ZooKeeper's lock.
        Agreement is reported only when both were read fresh and match; anything else after a
        disagreement says what is known now, never that it was resolved."""
        for r, st in states.items():
            was = (prev.get(r) or {}).get("state")
            if st["state"] == logic.UNLOCKED and was != logic.UNLOCKED:
                lock = (f"held by the session of {st['lock_owner']}'s registration" if st.get("lock_owner") else
                        "held by a session with no broker registration listed" if st.get("lock_listed") else
                        "not listed at all")
                gap = st.get("claim_lock_gap_s")
                self.event("cluster", f"bundle {r}: {st['claimed_by']} reported owning it (reply read "
                                      f"{_clock(st.get('claim_read_at'))}), but in ZooKeeper's dump (read "
                                      f"{_clock(st.get('lock_read_at'))}) its ownership lock was {lock}"
                                      + ("" if gap is None else f"; the two reads were {abs(gap):.1f}s apart")
                                      + ". Whether either broker is serving it is not measured")
            elif was == logic.UNLOCKED and st["state"] != logic.UNLOCKED:
                if st["state"] == OWNED and st.get("lock_known"):
                    self.event("cluster", f"bundle {r}: {st['owner']}'s claim (read {_clock(st.get('claim_read_at'))}) "
                                          f"and ZooKeeper's lock (dump read {_clock(st.get('lock_read_at'))}) agree again")
                elif not st.get("lock_known"):
                    self.event("cluster", f"bundle {r}: claim and lock can no longer be compared "
                                          f"({st.get('lock_err') or 'the lock is not known'}); now {st['state']}")
                else:
                    self.event("cluster", f"bundle {r}: no longer a single claim to compare with the lock: now "
                                          f"{st['state']} (lock {'of ' + st['lock_owner'] if st.get('lock_owner') else 'not held by a registered broker'}, "
                                          f"dump read {_clock(st.get('lock_read_at'))})")

    def track_orphans(self, states, ranges, id_of: dict | None = None):
        """When were a gone broker's bundles observed owned by another broker? id_of: label -> id of
        this pass's brokers: an owner is another broker by id, not by label."""
        now, mono = time.time(), time.monotonic()
        id_of = id_of or {}
        for bid, o in list(self.orphans.items()):
            name = o.get("name") or bid
            mine = o["bundles"] & ranges
            elsewhere = sum(1 for r in mine if states[r]["state"] == OWNED and id_of.get(states[r]["owner"]) != bid)
            o["total"], o["elsewhere"] = len(mine), elsewhere
            if o["done_at"] is None and mine and elsewhere == len(mine):
                o["done_at"], o["done_mono"] = now, mono
                self.event("cluster", f"all {len(mine)} bundles {name} held are reported owned by other brokers, "
                                      f"{round(mono - o['mono'])}s after it "
                                      f"{'stopped answering' if o['why'] == 'silent' else 'left'}")
            if (o["done_at"] and mono - o["done_mono"] > 180) or mono - o["mono"] > 900:
                del self.orphans[bid]

    def orphan_view(self):
        """Each orphan by label. since / left_at / done_at are wall times, for display and
        correlation; since_mono / left_mono / done_mono the same instants on the lab's monotonic
        clock (C57), aged at a frame's capture by admin_view (since_age_s, left_age_s, done_age_s):
        an elapsed silence or wait is measured from those, never from wall differences."""
        return {o.get("name") or b: {**{k: o.get(k) for k in ("since", "why", "left_at", "done_at", "total",
                                                                "elsewhere", "left_mono", "done_mono")},
                                     "since_mono": o.get("mono")}
                for b, o in self.orphans.items()}

    def diff(self, prev, cur):
        if not prev:
            return
        if prev.get("error") and not cur.get("error"):
            self.event("cluster", "admin API reachable again")
        for x in sorted(set(cur.get("down", {})) - set(prev.get("down", {}))):
            why = (cur.get("broker_errors") or {}).get(x) or "no answer"
            self.event("cluster", f"{x}: the lab's ownership read failed ({why}), but it is still registered in "
                                  f"brokers/{CLUSTER}. Whether it still holds or serves its bundles is not readable from "
                                  f"here. If its ZooKeeper session has lost contact, ZooKeeper may expire that session (when is "
                                  f"ZooKeeper's decision, not observed here) and then deletes its registration and "
                                  f"ownership locks; if only the lab cannot reach it, nothing expires")
        # joins and departures by node id: a label can change (a name becoming last known) while the node stays
        for kind in ("brokers", "bookies"):
            ids = {"brokers": "broker_ids", "bookies": "bookie_ids"}[kind]
            a, b = set(prev.get(ids) or []), set(cur.get(ids) or [])
            label = dict(zip(cur.get(ids) or [], cur.get(kind) or [])) if kind == "bookies" else {
                i: n for n, i in (cur.get("broker_names") or {}).items()}
            for x in sorted(b - a):
                self.event("cluster", f"{label.get(x, x)} joined ({len(b)} {kind})")
            if kind == "bookies":  # broker departures: track_brokers
                old = dict(zip(prev.get(ids) or [], prev.get(kind) or []))
                for x in sorted(a - b):
                    self.event("cluster", f"{old.get(x, x)} left ({len(b)} {kind})")
        for msg in owner_events(prev.get("partitions") or [], cur.get("partitions") or []):
            self.event("cluster", msg)
        old = {p.get("n"): p for p in prev.get("partitions") or []}
        for p in cur.get("partitions") or []:
            o = old.get(p.get("n"))
            if o is None:
                self.event("cluster", f"partition {p.get('n')} is in the partition list now ({p.get('state')}"
                                      f"{' by ' + p['owner'] if p.get('owner') else ''})")
                continue
            for msg in logic.ledger_events(p.get("n"), o, p):
                self.event("cluster", msg)

    # ---- per-second series -------------------------------------------------
    def tick(self):
        """One series point and one frame a second (tick_once). Rates are deltas of the lab-lifetime
        counters, which a new epoch does not reset; should one ever go backwards, that second has no
        rates (null) and says why, and the baseline restarts from there."""
        st = {"last": dict(self.life), "last_parts": {}, "last_mono": time.monotonic(), "last_wall": time.time(),
              "last_epoch": None}
        while True:
            time.sleep(1)
            self.tick_once(st)

    def tick_once(self, st: dict):
        """One measurement, then its publication. Under one acquisition of the lock: the counters,
        both clocks (monotonic for dt, wall for t), the generations the frame shows (C11), the
        backlog with its provenance (C28) and everything else the point and frame state. Only then
        the bookie labels (DNS, which can take seconds) are worked out, outside the lock, and the
        point and frame are published: slow work after the measurement can delay publication but
        never moves a count into another interval (audit 7 #1). Each point states its interval
        explicitly: t_from (wall, the previous measurement) to t (= t_to, wall, this measurement),
        dt the same interval on the monotonic clock, published_at when it was appended.

        clock_step_s (contract C33): (t_to - t_from) - dt, the wall clock's elapsed time over the
        interval minus the monotonic clock's: about 0 normally; a wall-clock step inside the
        interval shows here, at this point, so consumers never attribute its counts by wall time
        (|clock_step_s| > 0.5: no window). dt stays the duration rates are computed over.

        The frame's measurement is kept on the monotonic clock (frame_meas, by seq) so every
        message that carries it can state that frame's own age at send (age_s, contract C32).

        Delivery cursors (contract C35): the point and the frame both carry inc (this process's
        incarnation) and seq (one counter, strictly increasing within inc, given at publication),
        so consumers follow the stream by (inc, seq) and never by wall t, which a clock step can
        move backwards."""
        with self.lock:
            apps, left = list(self.apps), list(self.left)
        for a in apps:
            a.check_connection()
        self.retry_closes(apps + left)
        with self.lock:
            self.left = [a for a in self.left if a.is_alive() or a.unclosed]
            now, wall = time.monotonic(), time.time()
            dt, t_from = now - st["last_mono"], st["last_wall"]
            st["last_mono"], st["last_wall"] = now, wall
            gens = {name: s.gen for name, s in self.sources.items()}
            rates, st["last"] = self.rates(st["last"], dt)
            if self.ledger.epoch != st["last_epoch"]:  # per-client counters restarted with the epoch
                st["last_parts"], st["last_epoch"] = {}, self.ledger.epoch
            parts = {name: dict(c["by_part"]) for name, c in self.c.items()}
            lp = st["last_parts"]
            self.flow = {name: {p: logic.rate_of(v - lp.get(name, {}).get(p, 0), dt) for p, v in ps.items()
                                if p is not None and v > lp.get(name, {}).get(p, 0)}
                         for name, ps in parts.items()}
            st["last_parts"] = parts
            inflight = sum(a.inflight for a in self.apps if isinstance(a, ProducerApp))
            # dt: exact seconds on the monotonic clock; rates are display values, counts exact
            point = {"t": wall, "t_from": t_from, "t_to": wall, "dt": dt, "clock_step_s": (wall - t_from) - dt, **rates,
                     **self.backlog_point(gens["admin"], wall, now),
                     "pub_p50": pct(self.pub_lat, .5), "pub_p99": pct(self.pub_lat, .99),
                     "e2e_p99": pct(self.e2e_lat, .99), "inflight": inflight,
                     "unconsumed": self.ledger.unreceived()}
            self.pub_lat, self.e2e_lat = [], []
            frame = self.frame_view(gens, None, wall, now)
        bookies = self.frame_bookies(gens, wall, now)  # DNS: outside the lock and after the measurement
        with self.lock:
            point["published_at"] = time.time()
            frame["cluster"].update(bookies)
            # C35: one seq for the point and the frame of this tick, given in publication order
            self.seq += 1
            point["inc"] = frame["inc"] = self.inc
            point["seq"] = frame["seq"] = self.seq
            self.series.append(retainable(point))
            self.frames.append(retainable(frame))
            self.frame_meas.append((self.seq, now))
            self.frame_mono = now  # the newest frame's measurement, lab monotonic (C32)
            self.ticked.notify_all()

    def backlog_point(self, gen: Generation, now_wall: float, now_mono: float) -> dict:
        """A series point's backlog from one admin generation (contract C28): backlog (None unless
        that generation is not stale and every partition's backlog in it is current: total_backlog),
        backlog_precise (C21/C27), and its observation provenance: backlog_from / backlog_to, the
        oldest and newest stats_read_at (wall) of the contributing partitions, and backlog_gen, the
        admin generation number the total came from. All four are None when backlog is None. A
        later point that repeats the same generation repeats the same reading: same backlog_gen."""
        none = {"backlog": None, "backlog_precise": None, "backlog_from": None, "backlog_to": None,
                "backlog_gen": None}
        c = gen.value or {}
        if self.sources["admin"].view(now_wall, gen)["stale"]:
            return none
        parts = c.get("partitions") or []
        backlog = total_backlog(parts, c.get("inventory"), now_mono)
        times = [p.get("stats_read_at") for p in parts]
        if backlog is None or not times or not all(logic.finite(x) for x in times):
            return none
        return {"backlog": backlog, "backlog_precise": c.get("backlog_precise"), "backlog_from": min(times),
                "backlog_to": max(times), "backlog_gen": gen.n}

    def frame_bookies(self, gens: dict, now_wall: float | None = None, now_mono: float | None = None) -> dict:
        """The bookie part of a frame's cluster (contract C18), built from the registry and port
        generations the frame captured (gens), never the copy an earlier admin pass made: bookies
        (drawn labels), bookie_ids, bookie_facts (label -> facts with rw_read_at, rw_err,
        port_read_at, port_err, their ages at now_wall/now_mono (the frame's measurement; now by
        default), and id) and bookie_names (label -> id). Labelling may ask DNS: call it outside
        the lock."""
        facts = self.bookie_facts_of(gens["bookie registry"], gens["bookie ports"],
                                     time.time() if now_wall is None else now_wall,
                                     time.monotonic() if now_mono is None else now_mono)
        label = name_of.label_all(facts)
        shown = shown_bookies(facts)
        return {"bookies": [label[b] for b in shown], "bookie_ids": shown,
                "bookie_facts": {label[b]: {**f, "id": b} for b, f in facts.items()},
                "bookie_names": {label[b]: b for b in facts}}

    def frame_view(self, gens: dict, bookies: dict | None, now_wall: float | None = None,
                   now_mono: float | None = None) -> dict:
        """One frame from one capture of the generations (contract C11): its generation numbers,
        its sources view, the cluster reading (admin), the ZooKeeper reading, the internals
        (internals_view), the clients' assignment (clients_view) and the faults list are all those
        generations', and its bookie facts (frame_bookies) are built from the same registry and port
        generations (bookies; None: the caller adds them to frame["cluster"] after labelling).
        Call with the lock held. now_wall/now_mono: the frame's measurement (now by default)."""
        now = time.time() if now_wall is None else now_wall
        mono = time.monotonic() if now_mono is None else now_mono
        fv = gens["faults"].value if "faults" in gens else None
        # faults_age_s (round 13): lab-monotonic seconds from when the lab received the faults
        # reply to this frame's capture. The helper's own ages in it (left, check.age_s,
        # effective.age_s) are as of its reply: the page ages them by this plus the frame's age.
        zv = self.zk_view(gens["zookeeper"].value or {}, mono)
        return {"t": now, "generation": {name: g.n for name, g in gens.items()},
                "mode": self.workload["mode"], "sub_type": self.workload["sub_type"],
                "cluster": {**admin_view(gens["admin"].value, mono), **(bookies or {}),
                            "zk": zv,
                            "internals": self.internals_view(gens, mono, zv),
                            "sources": {name: self.sources[name].view(now, g, mono) for name, g in gens.items()},
                            "faults": (fv or {}).get("faults") if "faults" in gens else None,
                            "faults_age_s": mono_age((fv or {}).get("mono"), mono) if "faults" in gens else None},
                "clients": self.clients_view(gens, mono), "keys": dict(self.keys),
                "trace": dict(self.trace) if self.trace else None,
                "samples": self.sampler.take(), "quorum": aged(self.quorum, mono, (("read_mono", "read_age_s"),)),
                "run": self.runs.live(at_mono=mono)}

    @staticmethod
    def retry_closes(apps: list):
        """Retry failed client closes every CLOSE_RETRY_S, for running apps too (one whose creation
        keeps failing leaves a handle each time), each on its own thread so a hanging close never
        stalls the tick."""
        for a in apps:
            if a.unclosed and time.monotonic() - a.close_mono >= CLOSE_RETRY_S:
                a.close_mono = time.monotonic()
                threading.Thread(target=a.retry_close, daemon=True, name=f"close-{a.name}").start()

    def rates(self, last: dict, dt: float) -> tuple[dict, dict]:
        """Per-second rates since the baseline `last`, with counts: the exact integer delta of each
        counter over the same interval (contract C13: totals add counts, never rates times dt), and
        the new baseline. A counter that went backwards gives no rates and no counts at all (null,
        with `gap` saying why), never zeros.

        Classification coverage (contract C31): counts.unclassified is the deliveries of the
        interval the anomaly classifier did not check (COUNT_ONLY_KEYS: a count, no rate), and
        anomalies_lower_bound is true when it is above 0: the interval's anomaly counts and rates
        (ANOMALY_KEYS) are then lower bounds. Both null when the coverage is not known (a counter
        went backwards: there are no counts at all)."""
        tot = dict(self.life)
        d = {k: tot[k] - last.get(k, 0) for k in tot}
        if any(v < 0 for v in d.values()):
            return {**dict.fromkeys(SERIES_KEYS), "counts": dict.fromkeys(tot), "anomalies_lower_bound": None,
                    "gap": "a counter went backwards: no rates this second; the baseline restarts"}, tot
        return {**per_second({k: d[k] for k in SERIES_KEYS}, dt), "counts": d,
                "anomalies_lower_bound": d["unclassified"] > 0}, tot

    def clients_view(self, gens: dict | None = None, now_mono: float | None = None) -> list:
        # A consumer is assigned a partition when the owner's broker-stats snapshot lists it (by
        # consumer name, which is the app name) among that partition's subscription consumers. Only
        # when every partition's consumer list was read this tick; the snapshot itself is as old as
        # subs_generated_after says. For Failover only the active consumer is assigned, and that is
        # not readable without the topic stats endpoint: unknown.
        # The partition list must be the whole inventory too: a consumer listed on none of a partial
        # list may be on a partition the list does not have.
        # Every listed consumer must be identified too: one whose name is missing or unreadable may
        # be any client, so no client's assignment is known (assigned_error says why).
        # one admin generation: the frame's captured one (C11), the current one when gens is None
        c = (gens["admin"] if gens is not None else self.sources["admin"].gen).value or {}
        now = time.monotonic() if now_mono is None else now_mono
        parts = c.get("partitions") or []
        why = logic.assignment_unknown(parts, c.get("inventory"), self.workload["sub_type"], now, ADMIN_STALE)
        readable = not why
        assigned: dict[str, set] = {}
        for p in parts if readable else []:
            for s in p["subs"]:
                assigned.setdefault(s["name"], set()).add(p["n"])
        gens = [p.get("subs_generated_after") for p in parts]
        as_of = None if not readable or None in gens else min(gens)
        # the same bound's lab-monotonic age (the oldest partition's), None unless every one has it
        gm = [p.get("subs_generated_after_mono") for p in parts]
        as_of_age = (None if as_of is None or not all(logic.finite(x) for x in gm)
                     else mono_age(min(gm), now))
        out = []
        for a in self.apps:
            c = self.counters(a.name)
            out.append({"name": a.name, "role": a.role, "connected": a.connected, "status": a.status,
                        "conn_read_at": a.conn_at, "conn_read_age_s": mono_age(getattr(a, "conn_mono", None), now),
                        "conn_err": a.conn_err or None, **a.lifecycle_view(),
                        "reconnects": a.reconnects, "down_secs": a.down_secs(), "inflight": getattr(a, "inflight", 0),
                        **{k: v for k, v in c.items() if k != "by_part"},
                        "parts_seen": sorted(p for p in c["by_part"] if p is not None),
                        "assigned": sorted(assigned.get(a.name, ())) if a.role == "consumer" and readable else None,
                        "assigned_error": why if a.role == "consumer" else None,
                        "assigned_generated_after": as_of if a.role == "consumer" else None,
                        "assigned_generated_after_age_s": as_of_age if a.role == "consumer" else None,
                        "flow": self.flow.get(a.name, {})})
        return out

    def recon_view(self, ref_mono: float | None) -> dict:
        """The reconciliation state for a message whose age (age_s) is measured from ref_mono (C57):
        since_age_s, lab-monotonic seconds from the drain's start (since_mono) to ref_mono, so the
        page's "draining for" is since_age_s plus the message's age. Null when either time is
        unknown, or when the drain began after ref_mono (no age as of then; the page shows since,
        the wall start, and says the elapsed time is not known)."""
        r = dict(self.recon)
        m = r.get("since_mono")
        r["since_age_s"] = (round(ref_mono - m, 3) if logic.finite(m) and logic.finite(ref_mono)
                            and ref_mono >= m else None)
        return r

    def meta(self, ref_mono=NOW) -> dict:
        """ref_mono: the lab-monotonic time the message's age_s is measured from (state_msg: its
        capture; stream_msg: its last frame's measurement, None when it carries no frame); now when
        not given."""
        ref_mono = time.monotonic() if ref_mono is NOW else ref_mono
        return {"workload": self.workload, "limits": LIMITS, "sub_types": SUB_TYPES, "url": URLS[self.workload["mode"]],
                "cluster_name": CLUSTER, "receiver_queue": RECEIVER_QUEUE,
                "max_pending": MAX_PENDING, **self.session_meta(), "ops": bool(OPS_URL),
                "samples_per_sec": SAMPLES_PER_SEC, "samples_mismatched": self.sampler.mismatched,
                "samples_unsent": self.sampler.unsent,
                "samples_mismatched_fields": dict(self.sampler.mismatched_fields),
                "versions": {k: v for k, v in (self.versions or {}).items() if k != "docker"} if self.versions else None,
                "producer_config": PRODUCER_CONFIG,
                "delivery": {"epoch": self.ledger.epoch, "draining": self.draining, **self.ledger.totals(),
                             "producers_paused": sorted(self.holds), "fenced": self.fenced,
                             "fenced_deliveries": self.fenced_deliveries, "caveats_dropped": self.ledger.caveats_dropped,
                             "e2e_unmeasured": dict(self.e2e_unmeasured),
                             "left_behind": [{"name": a.name, "role": a.role, "epoch": a.epoch, **a.lifecycle_view()}
                                             for a in self.left]},
                "recon": self.recon_view(ref_mono), "experiments": self.runs.catalog(),
                "runs_store": {"dir": DATA_DIR, "error": self.runs.store.error},
                "fault_options": self.fault_options, "client_log": self.client_log_view()}

    def client_log_view(self) -> dict:
        """Contract C48: the client library log reader's health (ClientLogReader.view), or why none
        runs (client_log_unread)."""
        cl, at = getattr(self, "client_log", None), time.monotonic()
        # C54: age_s, this health view's lab-monotonic age when the reply holding it is serialized
        # (SendAge: from this capture), so a delay before the page receives it is not hidden
        if cl is None:
            return {**client_log_unread("not started"), "age_s": SendAge(at)}
        return {**(cl.view() if isinstance(cl, ClientLogReader) else dict(cl)), "age_s": SendAge(at)}

    def session_meta(self) -> dict:
        """Contract C24: session_timeout (seconds, the ring scale) with session_timeout_source,
        session_timeout_key, session_timeout_read_at and session_timeout_err, from the latest
        cluster reading (session_view), or the lab's assumed SESSION_TIMEOUT before one."""
        c = self.cluster or {}
        got = c.get("session_conf")
        if isinstance(got, dict):
            return dict(got)
        return {**logic.session_timeout_view({}, SESSION_TIMEOUT),
                **({"session_timeout_err": f"the latest cluster reading has no broker configuration ({c['error']})"[:200]}
                   if c.get("error") else {})}

    def state(self, after: int) -> dict:
        """state_msg with age_s (contract C32) measured now."""
        msg, mono = self.state_msg(after)
        return {**resolve_send_ages(msg), "age_s": age_since(mono)}

    def state_msg(self, after: int) -> tuple[dict, float]:
        """The /api/state reply without its age, and the lab-monotonic time of its capture: the
        generations captured at t (wall) and built from them. The sender adds age_s (contract C32)
        from that capture once the reply is serialized, so it includes the DNS work of labelling
        the bookies and the serialization. The series points carry inc/seq (C35)."""
        with self.lock:
            gens = {name: s.gen for name, s in self.sources.items()}
            now_wall, now_mono = time.time(), time.monotonic()
        # C18: from the registry and port generations captured with admin's
        bookies = self.frame_bookies(gens, now_wall, now_mono)
        with self.lock:
            out = {**self.meta(now_mono), "t": now_wall, "cluster": {**admin_view(gens["admin"].value, now_mono), **bookies,
                                                              "internals": self.internals_view(gens, now_mono)},
                   "clients": self.clients_view(gens, now_mono), "series": list(self.series),
                   "events": [e for e in self.events if e["id"] > after], "fault_history": self.fault_history,
                   "inc": self.inc, "seq": self.seq}
            return out, now_mono

    def stream(self, full: bool, after: int, since_seq: int | None = None) -> dict:
        """stream_msg with age_s (contract C32) measured now, for callers that do not serialize."""
        msg, mono = self.stream_msg(full, after, since_seq)
        return {**resolve_send_ages(msg), "age_s": age_since(mono)}

    def stream_msg(self, full: bool, after: int, since_seq: int | None = None) -> tuple[dict, float | None]:
        """One SSE message without its age, and the lab-monotonic measurement of the frame it
        carries last (None when there is no frame yet), captured together under the lock: the
        sender adds age_s from that measurement once the message is serialized (age_since), so the
        age is the sent frame's own even when another tick publishes meanwhile (audit 9 #3).

        full: everything retained (on connect). Otherwise the frames and points with seq above
        since_seq (contract C35: the stream follows seq, never wall t), every earlier frame in
        them lite; when nothing is newer (a stalled tick), the newest frame and point again so
        the page still learns their growing age. Without since_seq: the newest second only.
        inc, seq: this incarnation and the seq of the frame carried last (the cursor to pass
        next); age_seq: the seq of the frame age_s is about (the same frame)."""
        with self.lock:
            frames, series = list(self.frames), list(self.series)
            if not full and since_seq is not None:
                fresh = [f for f in frames if isinstance(f.get("seq"), int) and f["seq"] > since_seq]
                frames = fresh or frames[-1:]
                series = [p for p in series if isinstance(p.get("seq"), int) and p["seq"] > since_seq] or series[-1:]
            elif not full:
                frames, series = frames[-1:], series[-1:]
            frames = [lite(f) for f in frames[:-1]] + frames[-1:]
            last = frames[-1].get("seq") if frames else None
            meas = dict(self.frame_meas)
            mono = (meas.get(last, self.frame_mono) if last is not None else self.frame_mono) if frames else None
            out = {"full": full, **self.meta(mono), "frames": frames, "series": series,
                   "events": [e for e in self.events if e["id"] > after],
                   "inc": self.inc, "seq": last, "age_seq": last}
            return out, mono

    def journal(self, q: dict) -> tuple[int, dict]:
        """The ops helper's numbered command journal, passed through; after/limit are integers."""
        if not OPS_URL:
            return 404, {"error": "no ops helper here", "entries": None}
        try:
            args = {k: int(q[k][0]) for k in ("after", "limit") if k in q}
        except ValueError:
            return 400, {"error": "after and limit must be integers"}
        try:
            got = http_json(f"{OPS_URL}/journal?{urlencode(args)}", timeout=5)
            if not isinstance(got, dict) or not isinstance(got.get("entries"), list):
                raise ValueError("journal reply has no entries list")
        except Exception as e:  # noqa: BLE001
            return 502, {"error": f"journal not read: {type(e).__name__}: {e}"[:200], "entries": None}
        return 200, got

    def fault_history_view(self) -> dict:
        """Ended faults as the ops helper keeps them, with when the list was last read: all from
        one generation of the faults source."""
        src = self.sources.get("faults")
        if src is None:
            return {"history": None, "read_at": None, "error": "no ops helper here", "age": None, "stale": None,
                    "history_dropped": None, "history_dropped_saturated": None, "journal_dropped": None,
                    "journal_dropped_saturated": None}
        with self.lock:
            g = src.gen
        v, val = src.view(time.time(), g), g.value or {}
        opt = val.get("options") or {}
        # every count with its saturation mark (true: at least that many; null: the helper gave none)
        return {"history": val.get("history"), "read_at": g.read_at, "error": g.err or None,
                "history_dropped": opt.get("history_dropped"),
                "history_dropped_saturated": opt.get("history_dropped_saturated"),
                "journal_dropped": opt.get("journal_dropped"),
                "journal_dropped_saturated": opt.get("journal_dropped_saturated"),
                "age": v["age"], "stale": v["stale"]}

    def faults(self) -> list | None:
        """Active faults as last read, or None where there is no ops helper (or no read yet)."""
        return self._faults_value().get("faults") if "faults" in self.sources else None

    def faults_current(self) -> dict | None:
        """The latest faults read ({"at", "mono", "faults"}) when it is not stale, from one generation."""
        src = self.sources.get("faults")
        if src is None:
            return None
        with self.lock:
            g = src.gen
        v = g.value or {}
        if src.view(time.time(), g)["stale"] or not v:
            return None
        return {"at": v.get("at"), "mono": v.get("mono"), "faults": v.get("faults")}

    def versions_snapshot(self) -> dict:
        """GET /api/versions: one versions generation together with its own provenance, both
        taken from the same generation under one acquisition of the lock, so the evidence is
        never dated by another generation's freshness. versions: the generation's value without
        the docker identities (null: never read); source: that generation's sources-view entry
        (read_at, age, stale, err, generation)."""
        src = self.sources["versions"]
        with self.lock:
            g, now = src.gen, time.time()
            v = g.value
            return {"versions": {k: x for k, x in v.items() if k != "docker"} if isinstance(v, dict) else None,
                    "source": src.view(now, g)}

    def sources_view(self) -> dict:
        """Every source's current generation, all taken under one acquisition of the lock."""
        with self.lock:
            now = time.time()
            return {name: s.view(now) for name, s in self.sources.items()}

    def health(self) -> dict:
        with self.lock:
            return {"ok": True, "observed_s_ago": round(time.monotonic() - self.observed_mono, 1)
                    if self.observed_mono is not None else None,
                    "cluster_error": self.cluster.get("error") or None, "apps": len(self.apps),
                    "sources": self.sources_view()}


class ClientLog(logging.Handler):
    """Routes interesting client-library log lines into the lab event log.

    The C++ client behind pulsar-client keeps one logger per process, so lines cannot be
    tied to a lab app. They still show which broker each partition (re)attached to.

    Counts (contract C48, published through ClientLogReader.view): filtered (lines with none of
    LOG_HINTS: not shown, by design), suppressed (lines whose shape was shown less than 10 s
    before: not shown), shown (lines that became events). A record marked partial (an over-long
    fragment, see ClientLogReader) is shown as such."""

    def __init__(self, lab):
        super().__init__(logging.INFO)
        self.lab, self.recent = lab, {}
        self.filtered = self.suppressed = self.shown = 0

    def emit(self, record):
        msg = record.getMessage()
        if not any(h in msg for h in LOG_HINTS):
            self.filtered += 1
            return
        msg = re.sub(r"(?:broker )?\[[\d.]+:\d+ -> ([\d.]+):\d+\]", lambda m: name_of(m.group(1)), msg)
        msg = re.sub(r"pulsar://([\w.-]+):\d+", lambda m: name_of(m.group(1)), msg)
        msg = msg.replace(f"{TOPIC}-", "").strip()
        # Retry loops repeat the same line with new numbers; show each shape once per 10 s.
        shape, now = re.sub(r"\d+(\.\d+)?", "#", msg), time.monotonic()
        if now - self.recent.get(shape, -1e9) < 10:
            self.suppressed += 1
            return
        if len(self.recent) > 1000:  # bounded: forget shapes not seen for 10 s
            self.recent = {k: t for k, t in self.recent.items() if now - t < 10}
        self.recent[shape] = now
        self.shown += 1
        part = getattr(record, "partial", None)
        head = f"client lib ({part}): " if part else "client lib: "
        self.lab.event("client", f"{head}{msg[:220]}")

    def counts(self) -> dict:
        return {"filtered": self.filtered, "suppressed": self.suppressed, "shown": self.shown}


# The C++ client behind pulsar-client keeps ONE logger factory per process, and every Client built
# with a `logger` replaces it. With a Python logger, the factory wraps a Python callback that the
# library's native threads call; replacing it while other clients were still logging crashed the lab
# process with SIGSEGV inside that callback (faulthandler stack: pulsar/__init__.py log, under
# Client.__init__, from ClientApp.connect during a workload change), and installing it only once did
# not stop the crashes (3 crashes in 8 runs of the order experiment). With the library's own native
# logger no Python code runs on its threads: 5 of 5 runs survived. So every client is built with a
# native logger: the FileLogger writes into a FIFO that a Python thread reads (ClientLogReader), so
# the interesting lines still reach the event log; without the FIFO, the ConsoleLogger writes to the
# container's log only.
CLIENT_LOG_FIFO = os.environ.get("LAB_CLIENT_LOG_FIFO", "/run/lab/pulsar-client.fifo")
_client_log_path: str | None = None  # the FIFO, once its reader runs


def native_logger():
    """A logger that is the library's own (no Python callback): into the FIFO when it is read."""
    if _client_log_path:
        return pulsar.FileLogger(pulsar.LoggerLevel.Info, _client_log_path)
    return pulsar.ConsoleLogger(pulsar.LoggerLevel.Info)


def new_client(url: str, **kw):
    """A pulsar.Client for `url`, built with a native logger (see above)."""
    return pulsar.Client(url, logger=native_logger(), **kw)


def client_line(line: str) -> str:
    """The message of one native log line: '2026-01-01 00:00:00.000 INFO  [140] ClientConnection:388 |
    [a -> b] Connected' gives '[a -> b] Connected'; a line without the ' | ' separator is kept whole."""
    return line.split(" | ", 1)[1] if " | " in line else line


class ClientLogReader:
    """Reads the client library's native log lines from a FIFO into a handler (ClientLog).

    The FIFO is opened read-write (O_RDWR), so the library's open for writing never waits for a
    reader. One thread only reads and queues: a full queue drops lines (counted in `dropped`), so
    the lab's event log never slows the reading. A second thread hands queued lines on.

    What this does NOT guarantee: the library's write() into the FIFO is a blocking write into a
    64 KiB pipe buffer. While the reader thread is alive but slower than the library writes (for
    example while the lab process is starved of CPU), the buffer can fill and the library's
    logging thread waits until the reader drains it. Queue drops only bound the work after a line
    is read; they never make the write itself non-blocking.

    Supervised: if reading fails (an OSError, or an end of file that cannot happen while this
    process holds the FIFO open for writing too), the reader records the error, stops visibly
    (reader_alive false), stops offering the FIFO to clients made later (they get the library's
    ConsoleLogger: view's new_clients_log_to "container log") and closes its descriptor. With no reader left, the library's writes fail
    with EPIPE (Python ignores SIGPIPE) instead of blocking forever on a pipe nobody drains.

    A line longer than MAX_LINE bytes is handed on in MAX_LINE-byte pieces (the first marked
    "partial line, cut", the rest, its last shorter piece included, "partial line, continuation"),
    whether its newline arrived in the same read or later (_read_loop): none is ever shown as a
    whole line, and the pieces do not depend on how the reads split the bytes.

    Counts (contract C48, view()): lines (complete or partial lines taken off the FIFO), dropped
    (lines lost to the full queue), handler_errors (lines the handler raised on; last_handler_error
    says why), partial_lines; with the handler's own counts (ClientLog.counts) when it has them."""

    MAX_LINE = 65536

    def __init__(self, path: str, handler: logging.Handler, depth: int = 1000):
        self.path, self.handler = path, handler
        self.q: queue.Queue = queue.Queue(maxsize=depth)
        self.lines = self.dropped = self.handler_errors = self.partial_lines = self.blank = 0
        self.error: str | None = None
        self.last_handler_error: str | None = None
        self.reader_alive = self.hand_on_alive = False
        self.fd: int | None = None

    def start(self) -> str:
        """Create the FIFO (replacing a stale file at that path) and start reading. Returns the path;
        raises OSError when the FIFO cannot be made or opened."""
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass
        os.mkfifo(self.path, 0o600)
        self.fd = os.open(self.path, os.O_RDWR)
        self.reader_alive = self.hand_on_alive = True
        threading.Thread(target=self._read, args=(self.fd,), daemon=True, name="client-log-read").start()
        threading.Thread(target=self._hand_on, daemon=True, name="client-log").start()
        return self.path

    def _put(self, line: bytes, partial: str | None = None):
        self.lines += 1
        if partial:
            self.partial_lines += 1
        try:
            self.q.put_nowait((line.decode("utf-8", "replace"), partial))
        except queue.Full:
            self.dropped += 1

    def _read(self, fd: int):
        global _client_log_path
        try:
            self._read_loop(fd)
        except BaseException as e:  # noqa: BLE001 - supervised: any end of reading is recorded, never silent
            self.error = f"{type(e).__name__}: {e}"[:200]
        finally:
            self.reader_alive = False
            # Clients made from now on log to the container log (ConsoleLogger): a new FileLogger
            # would open a FIFO nobody reads, and whether that open or its writes then wait is the
            # native library's business. Cleared before the descriptor closes.
            if _client_log_path == self.path:
                _client_log_path = None
            try:
                os.close(fd)  # no reader left: the library's writes get EPIPE instead of blocking
            except OSError:
                pass

    def _spill(self, buf: bytes, cut: bool) -> tuple[bytes, bool]:
        """Hand on every whole MAX_LINE-byte piece of a line that is longer than MAX_LINE (its
        first piece marked cut, later ones continuation), leaving 1..MAX_LINE bytes. The pieces
        fall at fixed offsets of the line, so where read() splits the bytes never changes them."""
        while len(buf) > self.MAX_LINE:
            self._put(buf[:self.MAX_LINE], "partial line, continuation" if cut else "partial line, cut")
            buf, cut = buf[self.MAX_LINE:], True
        return buf, cut

    def _read_loop(self, fd: int):
        # One policy for every line, applied to the accumulated line whether its newline has come
        # or not (audit 14 #13): a line of at most MAX_LINE bytes is handed on whole; a longer one
        # as MAX_LINE-byte pieces, the first "partial line, cut", the rest (including its last,
        # shorter piece when its newline comes) "partial line, continuation". Identical bytes give
        # identical records however read() splits them.
        rest, cut = b"", False  # cut: the bytes in rest continue a line already handed on as partial
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:  # cannot happen while this process holds the write side open (O_RDWR)
                raise EOFError("the client log FIFO returned end of file")
            *lines, rest = (rest + chunk).split(b"\n")
            for ln in lines:
                ln, cut = self._spill(ln, cut)
                self._put(ln, "partial line, continuation" if cut else None)
                cut = False
            rest, cut = self._spill(rest, cut)  # a line with no end yet: whole pieces go on now, marked

    def _hand_on(self):
        try:
            while True:
                text, partial = self.q.get()
                line = client_line(text.strip())
                if not line:  # nothing to show (an empty line, or only a prefix): counted, so the totals add up
                    self.blank += 1
                else:
                    try:
                        self.handler.handle(logging.makeLogRecord({"msg": line, "levelno": logging.INFO,
                                                                   "partial": partial}))
                    except Exception as e:  # noqa: BLE001 - one bad line never stops the reader; counted
                        self.handler_errors += 1
                        self.last_handler_error = f"{type(e).__name__}: {e}"[:200]
        finally:
            self.hand_on_alive = False

    def view(self) -> dict:
        """Contract C48: this reader's health, for /api/state's client_log."""
        counts = self.handler.counts() if hasattr(self.handler, "counts") else {}
        return {"path": self.path, "reader_alive": self.reader_alive, "hand_on_alive": self.hand_on_alive,
                "lines": self.lines, "dropped": self.dropped, "queued": self.q.qsize(),
                "handler_errors": self.handler_errors, "last_handler_error": self.last_handler_error,
                "partial_lines": self.partial_lines, "blank": self.blank, "error": self.error,
                "filtered": counts.get("filtered"), "suppressed": counts.get("suppressed"),
                "shown": counts.get("shown"),
                # where clients made now send the library's log: this FIFO while its reader is
                # the selected one, else the container log (after a reader failure)
                "new_clients_log_to": "fifo" if _client_log_path == self.path and self.reader_alive
                else "container log"}


def client_log_unread(why: str) -> dict:
    """C48 when no reader runs: no FIFO path, nothing counted (null, not zero)."""
    return {"path": None, "reader_alive": False, "hand_on_alive": False, "lines": None, "dropped": None,
            "queued": None, "handler_errors": None, "last_handler_error": None, "partial_lines": None, "blank": None,
            "error": why, "filtered": None, "suppressed": None, "shown": None, "new_clients_log_to": "container log"}


def start_client_log(lab) -> str:
    """Route the client library's lines into the lab's event log through the FIFO, and keep the
    reader on the lab (lab.client_log, contract C48). Returns what happened, for the event log."""
    global _client_log_path
    try:
        reader = ClientLogReader(CLIENT_LOG_FIFO, ClientLog(lab))
        _client_log_path = reader.start()
        lab.client_log = reader
        return f"client library log read from {_client_log_path}"
    except OSError as e:
        _client_log_path = None
        lab.client_log = client_log_unread(f"its FIFO {CLIENT_LOG_FIFO} could not be made ({e}): the client "
                                           "library logs to the container log only")
        return f"client library log goes to the container log only: its FIFO {CLIENT_LOG_FIFO} could not be made ({e})"


def payload(raw: bytes) -> dict | None:
    """A lab message's fields, or None if it is not one (e.g. a manual pulsar-client produce), read
    strictly: NaN, Infinity and 1e999 are refused, the send time t must be a finite number (never
    a bool), the monotonic send time m too when present, and the trace and sample ids text. A
    payload that fails is not counted at all, so it never reaches the latency series."""
    try:
        d = logic.loads_strict(raw)
        ok = (isinstance(d, dict) and isinstance(d.get("e"), str) and isinstance(d.get("k"), str)
              and type(d.get("s")) is int and logic.finite(d.get("t"))
              and (d.get("m") is None or logic.finite(d["m"]))
              and all(d.get(k) is None or isinstance(d[k], str) for k in ("tr", "sm")))
    except (ValueError, TypeError, OverflowError, RecursionError):  # ValueError includes UnicodeDecodeError
        return None
    return d if ok else None


class App(threading.Thread):
    """One client app with its own pulsar.Client. It belongs to the epoch current when it was
    created: callbacks it makes after a newer epoch began are fenced, not counted."""
    role = ""

    def __init__(self, lab: Lab, idx: int):
        super().__init__(daemon=True)
        self.lab, self.idx, self.name = lab, idx, f"{self.role}-{idx}"
        self.epoch = lab.ledger.epoch
        self.stopped = threading.Event()
        self.client = None
        # reconnects counts outages seen by sampling is_connected() once a second: a reconnect
        # faster than that is missed here (the client library log lines in the event log show it).
        # connected: None until read, and whenever the read fails (conn_err says why); conn_at is
        # the last successful read.
        # connected, conn_at, conn_mono (conn_at on the lab's monotonic clock: conn_read_age_s) and
        # conn_err are one tuple, replaced whole by each check: a reader that needs them together
        # (the drain: conn_obs) takes it once and never mixes two observations (audit 15 #5)
        self._conn: tuple = (None, None, None, "not read yet")
        self.status, self.reconnects, self.down_since = "starting", 0, None
        self.crashed, self.ended = None, False
        self.known = None  # the last measured connection state, for counting outages
        # The last client close: None until one was tried; {"ok", "error", "at"} after. A client whose
        # close failed stays in `unclosed` (still a live handle) and is retried by retry_close().
        self.close: dict | None = None
        self.unclosed: list = []
        self.close_mono = 0.0  # monotonic time of the last close retry
        self.closing = threading.Lock()  # one close retry at a time (the app's thread or the lab's tick)
        self.handles = threading.Lock()  # guards self.unclosed and self.close
        self.fenced: bool | None = None  # once stopped: whether it can no longer count or acknowledge
        self.gate = threading.Lock()  # producer: held while sending; consumer: while counting and acknowledging

    def _set_conn(self, i: int, v):
        c = list(self._conn)
        c[i] = v
        self._conn = tuple(c)

    connected = property(lambda s: s._conn[0], lambda s, v: s._set_conn(0, v))
    conn_at = property(lambda s: s._conn[1], lambda s, v: s._set_conn(1, v))
    conn_mono = property(lambda s: s._conn[2], lambda s, v: s._set_conn(2, v))
    conn_err = property(lambda s: s._conn[3], lambda s, v: s._set_conn(3, v))
    # one observation: (connected, conn_at, conn_mono, conn_err)
    conn_obs = property(lambda s: s._conn)

    def stop(self):
        self.stopped.set()

    def run(self):
        try:
            self.work()
        except Exception as e:  # noqa: BLE001 - the app is dead: say so, never look connected
            self.crashed = f"{type(e).__name__}: {e}"[:200]
            self.status = f"crashed: {self.crashed}"
            self.lab.event("client", f"{self.name}: stopped by an error: {self.crashed}")
        finally:
            self.close_client()
            self.ended = True

    def work(self):
        raise NotImplementedError

    def down_secs(self):
        return round(time.monotonic() - self.down_since, 1) if self.down_since else 0

    def is_connected(self) -> bool | None:
        """None while there is no producer or consumer to ask."""
        raise NotImplementedError

    def check_connection(self):
        if self.ended and self.unclosed:  # the handle survives: whether it is connected is not known
            now, err = None, f"the app ended but closing its client failed ({self.close['error']})"
        elif self.ended:  # every client it created was closed (close() returned), or it never made one
            now, err = False, ""
        else:
            try:
                now = self.is_connected()
                err = "" if now is not None else f"no {self.role} yet ({self.status})"
            except Exception as e:  # noqa: BLE001 - a failed read is unknown, not a disconnection
                now, err = None, f"{type(e).__name__}: {e}"[:200]
        if now is None:
            c = self._conn
            self._conn = (None, c[1], c[2], err)
            return
        known, self.known = self.known, now
        self._conn = (now, time.time(), time.monotonic(), "")
        if now == known:
            return
        if now:
            if known is False and self.status == "running":
                self.reconnects += 1
                self.lab.event("client", f"{self.name}: reconnected after {self.down_secs()}s (1 s sampling)")
            if not self.crashed:
                self.status = "running"
            self.down_since = None
        else:
            self.down_since = time.monotonic()
            if known and not self.ended:
                self.lab.event("client", f"{self.name}: lost its connection, client is retrying")

    def connect(self, make):
        """Create client + producer/consumer, retrying until it works or the app stops. No new
        client is created while UNCLOSED_MAX earlier ones could not be closed: those are tried
        again first, so failed closes cannot pile up live handles while creation keeps failing."""
        while not self.stopped.is_set():
            if len(self.unclosed) >= UNCLOSED_MAX:
                self.retry_close()
                if len(self.unclosed) >= UNCLOSED_MAX:
                    self.status = (f"waiting: {len(self.unclosed)} earlier clients could not be closed "
                                   f"({(self.close or {}).get('error')}); no new client until they are")
                    self.stopped.wait(CLOSE_RETRY_S)
                    continue
            try:
                self.client = new_client(URLS[self.lab.workload["mode"]], operation_timeout_seconds=10,
                                         connection_timeout_ms=5000)
                return make(self.client)
            except Exception as e:  # noqa: BLE001
                self.status = f"create failed: {e}"
                self.lab.event("client", f"{self.name}: create failed ({e}), retrying in 2s")
                self.close_client()
                self.stopped.wait(2)
        return None

    def close_client(self):
        """Close the client, recording the outcome. A close that fails keeps the handle in
        `unclosed`, never claims it closed."""
        if self.client:
            client, self.client = self.client, None
            self._close(client)

    def _close(self, client):
        try:
            client.close()
        except Exception as e:  # noqa: BLE001 - recorded: the client may still be connected
            with self.handles:
                self.close = {"ok": False, "error": f"{type(e).__name__}: {e}"[:200], "at": time.time()}
                if client not in self.unclosed:
                    self.unclosed.append(client)
            return
        with self.handles:
            self.close = {"ok": True, "error": None, "at": time.time()}
            if client in self.unclosed:
                self.unclosed.remove(client)

    def retry_close(self):
        """Try again to close clients whose close failed; returns at once if a retry is running."""
        if not self.closing.acquire(blocking=False):
            return
        try:
            with self.handles:
                todo = list(self.unclosed)
            for client in todo:
                self._close(client)
        finally:
            self.closing.release()

    def lifecycle_view(self) -> dict:
        """Worker, close and fencing state, each on its own."""
        return {"alive": self.is_alive(), "ended": self.ended, "crashed": self.crashed, "stopping": self.stopped.is_set(),
                "close": self.close, "unclosed": len(self.unclosed), "fenced": self.fenced}


class ProducerApp(App):
    role = "producer"

    def __init__(self, lab, idx):
        super().__init__(lab, idx)
        # Producer number idx-1 of P writes the conversations c with c % P == idx-1: one writer each.
        self.picker = Picker(lab.workload["seed"], idx - 1)
        self.inflight, self.producer = 0, None  # self.gate: held while sending; hold_producers takes it

    def is_connected(self):
        return None if self.producer is None else bool(self.producer.is_connected())

    def work(self):
        self.producer = self.connect(lambda c: c.create_producer(TOPIC, **PRODUCER_CONFIG))
        budget, last = 0.0, time.monotonic()
        while self.producer and not self.stopped.is_set():
            now, rate = time.monotonic(), self.lab.workload["rate"]
            budget = 0.0 if self.lab.holds else min(budget + (now - last) * rate, rate)
            last = now
            while budget >= 1 and not self.stopped.is_set():
                with self.gate:
                    if self.lab.holds:  # paused: checked under the gate, so the pause is acknowledged
                        budget = 0.0
                        break
                    budget -= 1
                    self.send()
            self.stopped.wait(0.02)
        if self.producer:
            try:
                self.producer.flush()  # let pending sends finish so a restart does not fail them
            except Exception:  # noqa: BLE001
                pass

    def send(self):
        """One send. Its stamps (t wall, m monotonic: the payload's, the sample's and the trace's, and
        the start of its acknowledgement latency) are taken after the workload lock and every piece
        of the lab's bookkeeping, immediately before send_async (audit 16 #8): between them only the
        stamps are spliced into the already serialized payload. Waiting for the lab's lock is never
        part of a send's latency.

        The sample and the trace are recorded as sent only after the call was made (audit 17 #5).
        Under the lock the sample is only reserved (pending: in no view, never swept or finished)
        and the trace gets the message's identity, with no t_send (the page says it waits for the
        send). Once send_async has returned they are committed with the stamps taken before it;
        the producer's answer, or a delivery (its payload carries the same stamps), commits them
        first if it comes earlier. A refused send drops the sample (Sampler.unsent) and marks the
        trace failed ("rejected"), with t_send the refused call's stamp. A lock wait after the
        call delays only the commit, never a stamp."""
        w = self.lab.workload
        n = self.picker.pick(w["conversations"], w["producers"])
        if n is None:  # being removed: no slice of conversations
            return
        key, size = conv_id(n), self.picker.size()
        pick_mono = time.monotonic()  # the sampler's pacing only: never a stamp of this send
        with self.lab.lock:
            led = self.lab.ledger
            if led.epoch != self.epoch:  # left behind by a restart: never write into the new epoch
                return
            seq = led.attempt(key)
            self.lab.counters(self.name)["sent"] += 1
            self.inflight += 1
            tid, self.lab.trace_armed = self.lab.trace_armed, None
            sid = self.lab.sampler.reserve(led.epoch, key, seq, mono=pick_mono)
            wl = (self.lab.workload["mode"], self.lab.workload["sub_type"])  # what this send ran under
            if sid:
                self.lab.sampler.sent(sid, producer=self.name, key=key, mode=self.lab.workload["mode"])
            if tid:  # the identity before the send, so its first delivery is matched; no t_send yet
                self.lab.traced(tid, producer=self.name, epoch=led.epoch, key=key, seq=seq, mode=wl[0],
                                sub_type=wl[1])
        accepted = False
        try:
            accepted = self._send(led, key, seq, size, sid, tid)
        finally:
            if sid and not accepted:  # never sent (refused, or failed before the call): never finished
                with self.lab.lock:
                    self.lab.sampler.drop(sid)

    def _send(self, led, key, seq, size, sid, tid) -> bool:
        """Serialize, stamp, call send_async; True once the client accepted the call (then the
        sample and trace are committed), False when it raised."""
        # everything but the stamps, serialized first (padded to a chat-like size)
        rest = json.dumps({"e": led.epoch, "k": key, "s": seq, **({"tr": tid} if tid else {}),
                           **({"sm": sid} if sid else {}), "x": "x" * max(0, size - 80)})
        # t: wall send time (correlation); m: monotonic send time, for this process's own latency
        t0, t0_mono = time.time(), time.monotonic()
        data = ('{"t": %s, "m": %s, ' % (json.dumps(t0), json.dumps(t0_mono)) + rest[1:]).encode()

        def done(res, msg_id):
            # the answer's arrival, stamped first, before any lock: every recorder below gets these,
            # so waiting for the workload lock is never measured as acknowledgement latency
            at, at_mono = time.time(), time.monotonic()
            ok = res == pulsar.Result.Ok
            part = msg_id.partition() if ok else None
            # the route's ownership evidence, taken now and aged at the receipt (audit 15 #7), before
            # any lock or bookkeeping: one lookup serves the sample and the trace
            where = self.lab.where(part, at_mono) if ok and (sid or tid) else {}
            with self.lab.lock:
                self.inflight -= 1
            self.lab.on_ack(self.name, t0, res, led, key, seq, part, msg_id.ledger_id() if ok else None, t0_mono,
                            at=at, at_mono=at_mono)
            if sid:
                with self.lab.lock:
                    self.lab.sampler.commit(sid, t0, t0_mono)  # the answer proves the call was made
                    self.lab.sampler.acked(sid, at, ok, str(res).split(".")[-1], mono=at_mono, partition=part,
                                           ledger=msg_id.ledger_id() if ok else None,
                                           entry=msg_id.entry_id() if ok else None, **where)
            if tid:
                self.lab.traced(tid, t_send=t0, t_ack=at, ack_ms=(at_mono - t0_mono) * 1000, result=str(res),
                                partition=part,
                                **({} if ok else {"status": "failed"}),
                                ledger=msg_id.ledger_id() if ok else None, entry=msg_id.entry_id() if ok else None,
                                **where)
                if ok:  # not in the client library's callback thread: it does HTTP
                    threading.Thread(target=self.lab.trace_ensemble, args=(tid, msg_id.ledger_id(), msg_id.entry_id()),
                                     daemon=True).start()

        try:
            self.producer.send_async(data, done, partition_key=key)
        except Exception as e:  # noqa: BLE001 - e.g. producer closed underneath us
            at, at_mono = time.time(), time.monotonic()  # the refusal, before any lock
            with self.lab.lock:
                self.inflight -= 1
            self.lab.on_ack(self.name, t0, e, led, key, seq, at=at, at_mono=at_mono)  # never left the client: rejected
            if tid:  # the call was made and refused: t_send is that call's stamp, marked failed
                self.lab.traced(tid, t_send=t0, t_ack=at, result=f"rejected: {type(e).__name__}", status="failed")
            return False  # the sample is dropped by send(): it was never sent
        # the client accepted the call: now, and only now, the sample and trace are sent messages
        if sid:
            with self.lab.lock:
                self.lab.sampler.commit(sid, t0, t0_mono)  # a no-op if the answer or a delivery came first
        if tid:
            self.lab.traced(tid, t_send=t0)
        return True


class ConsumerApp(App):
    role = "consumer"

    def __init__(self, lab, idx):
        super().__init__(lab, idx)
        self.consumer = None

    def is_connected(self):
        return None if self.consumer is None else bool(self.consumer.is_connected())

    def work(self):
        sub_type = getattr(pulsar.ConsumerType, self.lab.workload["sub_type"].replace("_", ""))
        self.consumer = self.connect(lambda c: c.subscribe(
            TOPIC, SUB, consumer_type=sub_type, consumer_name=self.name, receiver_queue_size=RECEIVER_QUEUE,
            initial_position=pulsar.InitialPosition.Earliest))
        while self.consumer and not self.stopped.is_set():
            try:
                msg = self.consumer.receive(timeout_millis=200)
            except pulsar.Timeout:
                continue
            except Exception as e:  # noqa: BLE001
                self.lab.on_receive_error(self.name, self.epoch, e)
                self.stopped.wait(0.5)
                continue
            self.handle(msg)

    def handle(self, msg):
        """One delivery. Under the gate: refuse it if this app is stopped or of an earlier epoch
        (neither counted nor acknowledged; a negative acknowledgement hands it back for
        redelivery), else count, process and acknowledge it. Lab.fence relies on this order. The
        receipt is stamped (wall and monotonic) on entry, before the gate or any lock."""
        at, at_mono = time.time(), time.monotonic()
        with self.gate:
            if self.stopped.is_set() or self.epoch != self.lab.ledger.epoch:
                self.lab.on_fenced_delivery()
                try:
                    self.consumer.negative_acknowledge(msg)
                except Exception:  # noqa: BLE001 - unacknowledged either way: it is redelivered on close
                    pass
                return
            self._handle(msg, at, at_mono)

    def _handle(self, msg, at=None, at_mono=None):
        if at is None or at_mono is None:
            at, at_mono = time.time(), time.monotonic()
        data = payload(msg.data())
        if data:
            self.lab.on_message(self.name, self.epoch, data, msg.topic_name(), msg.redelivery_count(), at, at_mono)
        else:  # received, but never checked for anomalies (C31): counted as such
            self.lab.on_unreadable(self.name, self.epoch, msg.topic_name())
        tid, sid = (data.get("tr"), data.get("sm")) if data else (None, None)
        ident = (data["e"], data["k"], data["s"]) if data else None
        nth_s = nth_t = None
        if sid:
            with self.lab.lock:
                nth_s = self.lab.sampler.received(sid, at, self.name, *ident, mono=at_mono,
                                                  sent=(data.get("t"), data.get("m")))
        if tid:
            nth_t = self.lab.trace_received(tid, *ident, self.name, at, self.lab.e2e_ms(data, at_mono),
                                            sent_t=data.get("t"))
        if self.lab.workload["work_ms"]:
            time.sleep(self.lab.workload["work_ms"] / 1000)
        try:
            self.consumer.acknowledge(msg)
        except Exception as e:  # noqa: BLE001 - not acknowledged, so not processed: it comes back
            failed_at = time.time()
            self.lab.on_receive_error(self.name, self.epoch, f"acknowledge failed: {e}")
            if nth_t is not None:
                self.lab.trace_acked(tid, nth_t, failed_at, error=f"{type(e).__name__}: {e}"[:200])
            return
        acked_at, acked_mono = time.time(), time.monotonic()  # the acknowledgement, before any lock
        if data:
            self.lab.on_processed(self.epoch, data)  # processing done and acknowledged
        if nth_s is not None:
            with self.lab.lock:
                self.lab.sampler.consumer_acked(sid, nth_s, acked_at, mono=acked_mono)
        if nth_t is not None:
            self.lab.trace_acked(tid, nth_t, acked_at, cack_ms=self.lab.e2e_ms(data, acked_mono))


def ensure_topic(admin: Admin, partitions=4):
    while True:
        try:
            admin.call("PUT", "tenants/lab", {"allowedClusters": [CLUSTER]}, ok=(204, 409))
            admin.call("PUT", f"namespaces/{NS}", {"bundles": {"numBundles": 16}}, ok=(204, 409))
            admin.call("PUT", f"persistent/{NS}/{TOPIC_NAME}/partitions", partitions, ok=(204, 409))
            return
        except Exception as e:  # noqa: BLE001 - cluster still starting
            print(f"waiting for cluster: {e}", flush=True)
            time.sleep(2)


LAB: Lab | None = None


# POST paths that can change the cluster or the workload, and what each does. /api/ops returns the
# helper's whole reply (message, the commands it ran with their exit codes and output).
def shown_bookies(facts: dict) -> list:
    """Bookie ids to draw: all but those with two known negatives (registered False from a
    current, error-free registry read, and reachable False from a current probe: the connection
    attempt was refused). Anything unknown (a failed or stale read of either) stays drawn, as
    unknown: a failed read never makes a bookie gone."""
    return [b for b, f in facts.items() if not (f.get("registered") is False and f.get("reachable") is False)]


def claim_error(p: dict, answers: dict) -> str | None:
    """Contract C26: None when the latest claim read for this partition's claimant (its owner, or
    the claimant of an unlocked bundle) succeeded, else why there is no clean claim: that broker's
    ownership read failed, or there is no single claimant to read (the state says why)."""
    st = p.get("state")
    who = p.get("owner") if st in (OWNED, logic.SILENT) else p.get("claimed_by") if st == logic.UNLOCKED else None
    if who is None:
        return f"no single claimant to read (ownership {st or UNKNOWN})"
    a = answers.get(who)
    if a is None:
        return f"{who}'s ownership was not read in this pass"
    return a.get("error") or (f"{who} did not answer its ownership read" if a.get("owned") is None else None)


# What an ops helper error reply keeps when the lab passes it on: the commands it ran and their
# results, the fault instances (C15), mutated (C22: false only when the helper guarantees it
# changed nothing, true when it changed something and then failed, null when it cannot say), and
# for an instance-bound restore (C23) whether it restored and how the fault had ended.
OPS_ERROR_KEYS = ("commands", "results", "steps", "states", "instance", "instances", "mutated", "restored", "ended_how", "ended_at",
                  "active_instance")


def ops_error_reply(reply: dict) -> dict:
    """The parts of an ops helper error reply passed on (OPS_ERROR_KEYS), mutated always present:
    a reply without it (or with anything but true/false) passes on null: it may have mutated."""
    out = {k: reply[k] for k in OPS_ERROR_KEYS if k in reply}
    out["mutated"] = out.get("mutated") if out.get("mutated") in (True, False) else None
    return out


CHANGES = {"/api/workload": lambda body: LAB.apply(body),
           "/api/action": lambda body: {"message": LAB.action(body)},
           "/api/ops": lambda body: LAB.ops(body, full=True),
           "/api/fault": lambda body: LAB.ops(body, "/fault", full=True),
           "/api/restore": lambda body: LAB.ops(body, "/restore", full=True),
           # restore every fault, start or unpause the base containers, scale brokers back (ops POST /reset)
           "/api/reset": lambda body: LAB.ops(body, "/reset", full=True),
           # an unresolved cleanup obligation closed by acknowledgement (ops POST /unresolved/ack)
           "/api/unresolved/ack": lambda body: LAB.ops(body, "/unresolved/ack", full=True)}


def query_int(query: str, key: str, default: int, lo: int, hi: int) -> int:
    """An integer query parameter from lo to hi (default when absent). Raises ValueError."""
    got = parse_qs(query, max_num_fields=20).get(key)
    if not got:
        return default
    v = got[-1]
    if not re.fullmatch(r"-?[0-9]{1,19}", v) or not lo <= int(v) <= hi:
        raise ValueError(f"{key} is an integer from {lo} to {hi}, not {v[:24]!r}")
    return int(v)


class DeadlineReader(io.RawIOBase):
    """A socket's reads bounded by an absolute deadline (monotonic): each receive may wait only
    for the time left, and none starts once it has passed (TimeoutError), so a client that keeps
    sending a byte now and then cannot stretch a request past the deadline. deadline None: the
    socket's own timeout applies (the reply side, e.g. the event stream)."""

    def __init__(self, sock, timeout: float):
        super().__init__()
        self.sock, self.timeout, self.deadline = sock, timeout, None

    def readable(self):
        return True

    def arm(self, seconds: float):
        self.deadline = time.monotonic() + seconds

    def disarm(self):
        self.deadline = None
        self.sock.settimeout(self.timeout)

    def readinto(self, b) -> int:
        if self.deadline is not None:
            left = self.deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("the request did not arrive before its deadline")
            self.sock.settimeout(left)
        return self.sock.recv_into(b)


def accepts_gzip(header) -> bool:
    """Whether an Accept-Encoding header allows gzip: an explicit gzip entry decides, else "*" does
    (RFC 9110); a q of 0, or one that cannot be read, refuses it."""
    q = {}
    for part in str(header or "").split(","):
        name, _, params = part.strip().partition(";")
        params = params.strip()
        v = params.removeprefix("q=").strip() if params.startswith("q=") else "1"
        try:
            q.setdefault(name.strip().lower(), float(v))
        except ValueError:
            q.setdefault(name.strip().lower(), 0.0)
    w = q.get("gzip", q.get("*", 0.0))
    return w > 0


class StreamOut:
    """The event stream's writer: gzip (level 1: the first message, the whole retained history, is
    about 19 MB of largely repeated frames and shrinks about 7x in tens of milliseconds) or plain.
    Each message is sync-flushed, so the browser can decode it whole as soon as it arrives."""

    def __init__(self, raw, gzip: bool):
        self.raw = raw
        self.z = zlib.compressobj(1, zlib.DEFLATED, 31) if gzip else None

    def send(self, data: bytes):
        if self.z is not None:
            data = self.z.compress(data) + self.z.flush(zlib.Z_SYNC_FLUSH)
        self.raw.write(data)
        self.raw.flush()


class Handler(BaseHTTPRequestHandler):
    server_version = "pulsar-crashlab"
    # The socket's timeout (StreamRequestHandler applies it) bounds each read and write; reading a
    # request has an absolute deadline besides (DeadlineReader): its request line, headers and body
    # must all arrive within REQUEST_TIMEOUT_S of when the lab starts waiting for it.
    timeout = REQUEST_TIMEOUT_S

    def setup(self):
        super().setup()
        self.rfile.close()  # the plain reader setup made: reads go through the deadline instead
        self.reader = DeadlineReader(self.connection, self.timeout)
        self.rfile = io.BufferedReader(self.reader, 64 * 1024)

    def handle_one_request(self):
        self.reader.arm(self.timeout)  # REQUEST_TIMEOUT_S, from the wait for the request line
        try:
            super().handle_one_request()
        finally:
            self.reader.disarm()

    def parse_request(self) -> bool:
        ok = super().parse_request()
        if ok and self.command != "POST":  # the whole request has arrived; the reply is not bounded by it
            self.reader.disarm()
        return ok

    def log_message(self, fmt, *args):
        pass

    def _json(self, code, obj):
        try:
            body = fill_send_ages(to_json(obj), obj)  # every SendAge aged at the end of serialization
        except ValueError as e:  # a non-finite number: say where, never send invalid JSON
            code, body = 500, to_json({"error": f"reply not sent: {e}"})
        self._raw_json(code, body)

    def _raw_json(self, code, body: bytes):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path, _, query = self.path.partition("?")
        if path == "/healthz":  # the server is up (the cluster may not be: see cluster_error)
            return self._json(200, LAB.health())
        if path in ("/", "/lab.html"):
            body = (STATIC / "lab.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            return self.wfile.write(body)
        if path == "/api/versions":  # one versions generation with its own provenance (crashlab versions)
            return self._json(200, LAB.versions_snapshot())
        if path == "/api/fault_history":
            return self._json(200, LAB.fault_history_view())
        if path == "/api/journal":  # the ops helper's command journal, read through (GET only)
            return self._json(*LAB.journal(parse_qs(urlparse(self.path).query)))
        if path == "/api/state":
            try:
                after = query_int(query, "after", 0, 0, 2 ** 63 - 1)
            except ValueError as e:
                return self._json(400, {"error": str(e)})
            msg, mono = LAB.state_msg(after)
            try:  # aged after serializing (C32): the reply states its capture's age when written
                body = with_age(fill_send_ages(to_json(msg), msg), age_since(mono))
            except ValueError as e:  # a non-finite number: say where, never send invalid JSON
                return self._json(500, {"error": f"reply not sent: {e}"})
            return self._raw_json(200, body)
        if path == "/api/stream":
            return self.stream()
        if path == "/api/runs":
            return self._json(200, {"runs": LAB.runs.summaries(), "store": LAB.runs.store.status()})
        if path.startswith("/api/runs/"):
            rec = LAB.runs.get(path.removeprefix("/api/runs/"))
            return self._json(200, served_run(rec)) if rec else self._json(404, {"error": "no such run"})
        if path == "/api/records":
            try:
                q = {k: v[-1] for k, v in parse_qs(query, max_num_fields=20).items()}
                num = {k: float(q[k]) for k in ("since", "until") if q.get(k)}
                if not all(logic.finite(v) for v in num.values()):
                    raise ValueError("since and until must be finite numbers")
                limit = query_int(query, "limit", 100, 1, 1000)
                with LAB.lock:
                    got = LAB.records.query(flag=q.get("flag") or None, key=q.get("key") or None,
                                            limit=limit, **num)
            except ValueError as e:
                return self._json(400, {"error": str(e)[:300]})
            return self._json(200, got)
        self._json(404, {"error": "not found"})

    def stream(self):
        """Server-Sent Events: the full history once, then one message per observer second. A
        client that does not take a message within STREAM_SEND_S is dropped."""
        self.connection.settimeout(STREAM_SEND_S)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        gz = accepts_gzip(self.headers.get("Accept-Encoding"))
        if gz:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.end_headers()
        out = StreamOut(self.wfile, gz)
        after, full, failed, cursor = 0, True, None, None
        try:
            while True:
                if not full:
                    with LAB.ticked:
                        LAB.ticked.wait(5)
                # the message and its frame's measurement, captured together; the stream follows
                # seq (C35), so a frame published while the last one was written is sent next
                msg, mono = LAB.stream_msg(full, after, cursor)
                try:
                    # age_s measured after serializing (a full history takes a while), from the
                    # measurement of the frame this message carries, so the message states that
                    # frame's own age at the moment it is written (C32), never a newer frame's
                    body = with_age(fill_send_ages(to_json(msg), msg), age_since(mono))
                except ValueError as e:
                    # Never invalid JSON on the stream: a named event the page can show; the message
                    # is built again after the next tick (the event log says why once).
                    if str(e) != failed:
                        failed = str(e)
                        LAB.event("cluster", f"stream message not sent: {e}")
                    out.send(b"event: lab-error\ndata: " + to_json({"error": str(e), "age_s": age_since(mono),
                                                                     "age_seq": msg.get("seq")}) + b"\n\n")
                    with LAB.ticked:
                        LAB.ticked.wait(5)
                    continue
                failed = None
                full = False
                if msg["events"]:
                    after = msg["events"][-1]["id"]
                if msg.get("seq") is not None:
                    cursor = msg["seq"]
                out.send(b"data: " + body + b"\n\n")
        except OSError:  # browser tab closed
            return

    def change(self, body):
        """A request that can change the cluster or the workload: its reply. Its intent is
        kept in the active guided run before it is carried out (and in a run that starts while it
        is), then completed with its outcome, so the run can say it was not alone even if it ends
        meanwhile. Contract C29: every error reply carries `mutated` (Mutation.outcome: false only
        when it failed before its handler marked that something may change, or the ops helper said
        false; true when the lab knows it changed something; null otherwise), and the outcome is
        "refused" exactly when mutated is false. A failure is raised again with that reply as its
        `reply` (do_POST answers it): its status (change_status) says what kind of error it was,
        never whether anything changed."""
        x = LAB.runs.intervention_begin(self.path, body)
        with Mutation() as m:
            try:
                got = CHANGES[self.path](body)
            except BaseException as e:
                mutated = m.outcome()
                reply = {**(getattr(e, "reply", None) or {}), "mutated": mutated}
                LAB.runs.intervention_end(x, "refused" if mutated is False else "failed", reply, str(e))
                try:
                    e.reply = reply
                except AttributeError:  # an exception that takes no attributes: answered as unknown
                    pass
                raise
        LAB.runs.intervention_end(x, "ok", got)
        return got

    @staticmethod
    def change_status(e: BaseException) -> int:
        """The HTTP status of a failed change: the kind of error only (C29: `mutated` in the reply
        says whether anything changed)."""
        return (409 if isinstance(e, Busy) else 400 if isinstance(e, (ValueError, TypeError, AttributeError))
                else 502 if isinstance(e, RuntimeError) else 500)

    def body(self) -> dict:
        """The request body: at most MAX_BODY bytes, as its Content-Length says (digits only), read
        before the request's absolute deadline (DeadlineReader), decoded strictly as a JSON object nested at most MAX_DEPTH deep
        (logic.loads_object). Raises ValueError (TimeoutError when it does not arrive in time)."""
        why = self.framing_error()
        if why:
            raise ValueError(why)
        raw_len = self.headers.get("Content-Length") or "0"
        raw = self.rfile.read(int(raw_len))
        self.reader.disarm()  # the request is in (or ended early); the reply is not bounded by its deadline
        if len(raw) != int(raw_len):
            raise ValueError(f"the body ended after {len(raw)} of its {raw_len} bytes")
        return logic.loads_object(raw, MAX_DEPTH)

    def framing_error(self) -> str:
        """Why this request's body framing is not exactly one plain Content-Length (or none), or
        "" (the same rule as ops' Handler.framing_error). Refused before anything is dispatched:
        any Transfer-Encoding header, even an empty one; more than one Content-Length, even equal
        ones; a Content-Length that is not 0 to MAX_BODY in plain digits; and a header line the
        stdlib parser could not read (it then drops that line and every header after it, so a
        Content-Length or Transfer-Encoding there would be silently lost)."""
        h = self.headers
        if h.defects or h.get_payload():  # an unreadable header line, and every header after it
            return "a header line could not be parsed: the request's framing is ambiguous"
        if h.get_all("Transfer-Encoding") is not None:
            return "a Transfer-Encoding (chunked) body is not accepted: send Content-Length"
        lengths = h.get_all("Content-Length") or []
        if len(lengths) > 1:
            return f"Content-Length is given {len(lengths)} times: the request's framing is ambiguous"
        raw_len = lengths[0] if lengths else "0"
        if not (raw_len.isascii() and raw_len.isdigit()) or len(raw_len) > 12 or int(raw_len) > MAX_BODY:
            return f"Content-Length is 0 to {MAX_BODY} bytes, not {raw_len[:20]!r}"
        return ""

    def do_POST(self):
        why = self.framing_error()  # first: a dropped header could be Origin or Host too
        if why:
            self.close_connection = True  # its body is not read: it must not be taken as the next request
            return self._json(400, {"error": why})
        why = post_allowed(self.headers.get("Origin"), self.headers.get("Host"), ALLOWED_HOSTS)
        if why:
            self.close_connection = True  # its body is not read: it must not be taken as the next request
            return self._json(403, {"error": why})
        try:
            body = self.body()
        except TimeoutError:  # the body did not arrive in time: nothing was done
            self.close_connection = True
            return self._json(408, {"error": f"the request (line, headers and body) did not arrive within {self.timeout:g}s"})
        except ValueError as e:
            self.close_connection = True  # an unread or partly read body must not be taken as the next request
            return self._json(400, {"error": str(e)[:300]})
        try:
            if self.path in CHANGES:
                try:
                    return self._json(200, self.change(body))
                except Exception as e:  # noqa: BLE001 - every change failure carries mutated (C29)
                    reply = getattr(e, "reply", None)
                    reply = reply if isinstance(reply, dict) and "mutated" in reply else {"mutated": None}
                    return self._json(self.change_status(e), {**reply, "error": str(e)[:300]})
            if self.path == "/api/trace":
                return self._json(200, {"message": LAB.arm_trace()})
            if self.path == "/api/runs":
                return self._json(200, {"id": LAB.runs.start(body.get("experiment"), body.get("prediction") or "",
                                                             body.get("params"))})
            m = re.fullmatch(r"/api/runs/([\w-]+)/stop", self.path)
            if m:
                return self._json(200, {"message": LAB.runs.stop(m.group(1))})
            return self._json(404, {"error": "not found"})
        except Busy as e:  # the ops helper's 409 keeps its reply (mutated, C22) as the other errors do
            return self._json(409, {**getattr(e, "reply", {}), "error": str(e)})
        except (ValueError, TypeError, AttributeError) as e:
            return self._json(400, {**getattr(e, "reply", {}), "error": str(e)})
        except RuntimeError as e:  # admin call refused
            return self._json(502, {**getattr(e, "reply", {}), "error": str(e)})


def boot(lab: Lab):
    """Create the topic once the cluster answers, then start the client apps."""
    ensure_topic(lab.admin)
    lab.apply({}, origin="the lab starting its default workload")


def serve() -> int:
    global LAB
    LAB = Lab()
    LAB.event("lab", start_client_log(LAB))
    for src in LAB.sources.values():  # observing starts at once, before the topic exists
        src.start()
    threading.Thread(target=LAB.tick, daemon=True, name="tick").start()
    threading.Thread(target=LAB.resolve_samples, daemon=True, name="samples").start()
    threading.Thread(target=boot, args=(LAB,), daemon=True, name="boot").start()
    host, port = os.environ.get("WEB_HOST", "127.0.0.1"), int(os.environ.get("WEB_PORT", "8091"))
    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    print(f"pulsar lab UI on http://{host}:{port} (cluster {CLUSTER})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    LAB.stop_all()
    return 0
