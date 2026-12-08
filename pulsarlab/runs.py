"""Guided experiments, run by the lab itself: one run at a time, every step measured and kept.

A run goes through fixed phases:

  preconditions  fresh readings: sources not stale, the partition inventory read, every partition's
                 owner claim and lock read fresh, nodes up, traffic flowing, no active fault,
                 and the experiment's own checks (e.g. a broker owns partitions, named broker-N
                 and bound by the lab to that compose container; the per-partition ledgers or
                 backlogs it needs read fresh). ZooKeeper members and clients count by their own
                 read times, not their source's. Unmet: abort.
  baseline       a bounded window of measurements before anything is touched.
  inject         the fault (through the ops helper) or the workload change; the request and the
                 helper's full reply (with its `commands`, when it sends them) are kept.
  observe        bounded; ends early only on a measured condition.
  restore        reverts through the ops helper, bound to the fault instance the run injected (a
                 restore by label alone is never sent: without the instance, cleanup is left to
                 the helper's own watchdog timer and said so), then waits (bounded) for readings that show
                 recovery: the fault gone from the helper's list, the container running, and the
                 node back (registered, writable, quorum). Recovery not seen is reported as such.
  after          a short window of measurements once recovered.
  reconcile      drains and classifies every message of the run window (convo.Ledger).
  evaluate       a verdict stating only what was measured ("Measured: ...") or why it cannot
                 ("Inconclusive: ..."), with the measurements. Predictions are kept, never graded.

Reconciling holds the producers until every send is answered and the consumers catch up (at
most 120 s, usually a second or two). Loss can only be claimed after that drain, so a run does it
once, after recovery; a run stopped by request skips it and says loss was not assessed.

Every judge uses only evidence from its own window: what the fault did is read only inside the
fault's verified lifetime (below), never from the recovery, and an observation counts by when it was
completed (a source's exact read time, a probe's answer), not when the run sampled it. Evidence
made of several reads counts only where every one of them falls in the window: an owner by its
admin reading, its own ownership reply and the ZooKeeper dump showing its lock; ledger metadata
by the start and the completion of its read (a read spanning an edge is evidence for neither
side). Unread or stale readings decide nothing either way: ownership counts only with a fresh
ZooKeeper lock held by the owner, an ensemble only from a fresh, error-free read of an OPEN
ledger. Counters count the whole seconds inside a window, from their exact integer deltas; seconds
straddling an edge are reported apart, and a window with no whole second in it measures nothing
(its totals are null, not zero). Brokers and bookies are compared by name, never by a label that
may carry " (last known)"; a quorum only from each member's own evidence; a bookie fact only from
its own error-free read. A fault's effect is judged only between two read-backs of the ops helper that found every
fault of the run in place together ([verified_from, verified_to], fault_effect; closed at its start, since
the read-back completing there observed the fault): a single read-back
never shows exposure, the fault is assumed (and the verdict says so) to have stayed in place between
consecutive read-backs no more than 25 s apart, and nothing outside that interval counts toward it.
Each fault is one instance, known by the immutable id the ops helper gave it (a fault without one is
joined to nothing), judged on its whole check history and the gaps the helper reports; a read-back
counts only where it both started and completed inside the window; one that ends on the helper's
timer is taken as ended only from its history saying "expired". With no such coverage the verdict is inconclusive and lists only the
workload's own measurements over the requested window, labelled as such. Recovery counts only
readings taken after the restore, a ZooKeeper member or a client only by its own read after it. Deadlines and durations use the monotonic clock;
wall time places evidence and is shown. The wall clock is checked against the monotonic clock only
in two places: between the run's own marks (a step of more than CLOCK_STEP_S between two marks makes
the run inconclusive, clock_step) and over each counter interval (a series point whose wall length
differs from its monotonic dt by more than STEP_POINT_S is attributed to no window, C33). Other
wall-timed observations (readings, read-backs, backlog reads) carry no step check of their own, so
a step that occurs and reverses between two marks is detected only where it falls inside a counter
interval. Series points reach the run by the lab's delivery cursor (incarnation, seq; contract C35),
never by wall time, so a backward step does not hide the points that carry its evidence.
A request to the lab's API that changes the cluster or the workload while a run is active is
kept in the run before it is carried out (Runner.intervention_begin), and one that could have
changed what was measured, or one dropped and not known to be refused, makes the verdict
inconclusive. Refused means the lab said mutated false (contract C29), nothing else.

The lab is reached through a small interface (Lab.reading, series_after, series_since, events_since,
ops_call, apply, container_status, probe_broker, ledger_mark, reconcile, records_window,
fault_commands) and time through a Clock, so a whole run is testable without Docker or Pulsar.
"""

import json
import math
import os
import random
import re
import secrets
import threading
import time
from collections import Counter, OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from .logic import OWNED, base_name, pct, shown

PHASES = ("preconditions", "baseline", "inject", "observe", "restore", "after", "reconcile", "evaluate")
FLAGS = ("duplicate", "out_of_order", "redelivered", "send_error", "rejected_send", "ambiguous_send", "unresolved",
         "lost")
NEEDED = ("admin", "zookeeper", "bookie ports", "bookie registry", "ledger metadata")
WL_KEYS = ("mode", "sub_type", "producers", "consumers", "rate", "work_ms", "conversations", "seed")
PRECHECK_S = 10  # how long preconditions may take to hold on fresh readings
EXTEND_S = 90  # the most a baseline or after window is extended to collect min_acks
MAX_SAMPLES = 900  # readings and series points kept per run (one a second)
LAT_KEEP = 20000  # publish latencies kept per phase (a uniform sample beyond that)
RECORDS_PER_RUN = 500  # message records copied into a run's evidence
STALE_GRACE = 1.0  # an ack on an older ledger this soon after a newer one is callback timing
HISTORY_CAP = 200
RUN_ID = re.compile(r"^\d{8}-\d{6}-[0-9a-f]{4}$")


def fault_instance(f) -> str | None:
    """The immutable id the ops helper gave one injected fault (contract C15), or None: a fault
    without one is never joined to another observation."""
    x = f.get("instance") if isinstance(f, dict) else None
    return x if isinstance(x, str) and x else None


def injected_instances(reply) -> dict:
    """label -> {"since", "instance"} of the fault instances the ops helper's reply to an injection
    named (its "fault", or an outage's "faults"): the instances a run judges (contracts C10, C15)."""
    if not isinstance(reply, dict):
        return {}
    fs_ = [reply["fault"]] if isinstance(reply.get("fault"), dict) else reply.get("faults") or []
    return {f["label"]: {"since": num(f.get("since")), "instance": fault_instance(f)} for f in fs_
            if isinstance(f, dict) and isinstance(f.get("label"), str) and num(f.get("since")) is not None}


def mutated_of(e) -> bool | None:
    """Contract C22: whether a failed ops request changed anything, as the helper said in its error
    reply (`mutated`, forwarded by the lab in the error's reply, or on the error itself): False only
    where it guarantees it changed nothing; True; None when it did not say (assume it may have)."""
    reply = getattr(e, "reply", None)
    v = reply.get("mutated") if isinstance(reply, dict) and "mutated" in reply else getattr(e, "mutated", None)
    return v if v in (True, False) else None


MISSING = object()  # an argument not given (distinct from None: given, and unknown)


def known_refused(x: dict) -> bool:
    """An intervention known to have changed nothing (contract C29): outcome refused with mutated
    false. A record without mutated (from before C29) is not known to be a refusal."""
    return x.get("outcome") == "refused" and x.get("mutated") is False


class Busy(ValueError):
    """Another run is in progress."""


class Clock:
    """Wall time (time) is for records, display and correlation with other processes' timestamps;
    every duration, deadline and freshness inside a run uses the monotonic clock (mono)."""

    @staticmethod
    def time() -> float:
        return time.time()

    @staticmethod
    def mono() -> float:
        return time.monotonic()

    @staticmethod
    def sleep(s: float, stop: threading.Event | None = None):
        if stop is None:
            time.sleep(s)
        else:
            stop.wait(s)


# ---- message records --------------------------------------------------------------------

class Records:
    """Per-message records for messages that had any delivery finding, bounded.

    Each finding sets its own flag; nothing is overwritten (a message can be redelivered,
    duplicated and out of order at once). Every finding keeps its own time, so a query for a time
    window shows only the findings inside it. The oldest record goes when the store is full, and
    `dropped` counts them, so a query says what it cannot show."""

    def __init__(self, capacity: int = 20000, notes: int = 8, findings: int = 64):
        self.capacity, self.notes, self.findings = capacity, notes, findings
        self.items: OrderedDict[str, dict] = OrderedDict()
        self.dropped = 0

    def note(self, epoch: str, conv: str, seq: int, flag: str, t: float, **detail):
        if flag not in FLAGS:
            raise ValueError(f"flag is one of {FLAGS}")
        k = f"{epoch}/{conv}#{seq}"
        r = self.items.get(k)
        if r is None:
            if len(self.items) >= self.capacity:
                self.items.popitem(last=False)
                self.dropped += 1
            r = self.items[k] = {"key": f"{conv}#{seq}", "epoch": epoch, "conv": conv, "seq": seq,
                                 "flags": dict.fromkeys(FLAGS, False), "first": t, "last": t,
                                 "notes": [], "notes_dropped": 0, "findings": [], "findings_dropped": {}}
        r["flags"][flag] = True
        r["first"], r["last"] = min(r["first"], t), max(r["last"], t)
        if len(r["findings"]) < self.findings:
            r["findings"].append({"t": t, "flag": flag})
        else:  # beyond the limit only the span is kept: a window it overlaps cannot say yes or no
            span = r["findings_dropped"].setdefault(flag, {"from": t, "to": t, "n": 0})
            span.update({"from": min(span["from"], t), "to": max(span["to"], t), "n": span["n"] + 1})
        if len(r["notes"]) < self.notes:
            r["notes"].append({"t": t, "flag": flag, **detail})
        else:
            r["notes_dropped"] += 1

    @staticmethod
    def in_window(r: dict, since, until) -> tuple[dict, list]:
        """Flags of the findings timed inside [since, until]: True, False, or None where only
        findings beyond the per-record limit (kept as a span) could fall inside."""
        def inside(t):
            return (since is None or t >= since) and (until is None or t <= until)
        flags = dict.fromkeys(FLAGS, False)
        found = [f for f in r["findings"] if inside(f["t"])]
        for f in found:
            flags[f["flag"]] = True
        for flag, span in r["findings_dropped"].items():
            if not flags[flag] and (since is None or span["to"] >= since) and (until is None or span["from"] <= until):
                flags[flag] = None
        return flags, found

    def query(self, flag=None, key=None, since=None, until=None, limit=100) -> dict:
        """Newest first. key matches a message id (conv-000001#12) or a whole conversation. With
        since/until, a record matches by the time of each of its findings, not by its lifetime, and
        shows only the flags, findings and notes inside the window."""
        if flag and flag not in FLAGS:
            raise ValueError(f"flag is one of {FLAGS}")
        limit = max(1, min(int(limit), 1000))
        windowed = since is not None or until is not None
        out, matched, uncertain = [], 0, 0
        for r in reversed(self.items.values()):
            if key and key not in (r["key"], r["conv"]):
                continue
            if windowed:
                flags, found = self.in_window(r, since, until)
                notes = [n for n in r["notes"] if (since is None or n["t"] >= since)
                         and (until is None or n["t"] <= until)]
            else:
                flags, found, notes = dict(r["flags"]), list(r["findings"]), list(r["notes"])
            got = [flags[flag]] if flag else list(flags.values())
            if True in got:
                matched += 1
            elif None in got:
                uncertain += 1
            else:
                continue
            if len(out) < limit:
                out.append({**r, "flags": flags, "notes": notes, "findings": found,
                            "findings_dropped": {k: dict(v) for k, v in r["findings_dropped"].items()}})
        res = {"records": out, "matched": matched, "uncertain": uncertain, "returned": len(out),
               "dropped": self.dropped, "stored": len(self.items), "capacity": self.capacity}
        if windowed:
            res["window"] = {"since": since, "until": until,
                             "by": "the time of each finding; a flag is null where only findings past the "
                                   f"{self.findings} kept per message could fall in the window"}
        return res


# ---- small helpers ------------------------------------------------------------------------

def check(name: str, ok, observed, need: str = "") -> dict:
    """One precondition or recovery check. ok None means it could not be read: not met."""
    return {"name": name, "ok": ok, "observed": observed, "need": need}


def floor_t(v: float) -> float:
    """C52c: a lower bound rounded outward, down to a tenth (never nearest-rounded and then called a
    bound). A 1e-6 tenth tolerance keeps a float such as 2.3 * 10 = 22.999... at 23."""
    return math.floor(v * 10 + 1e-6) / 10


def ceil_t(v: float) -> float:
    """C52c: an upper bound rounded outward, up to a tenth."""
    return math.ceil(v * 10 - 1e-6) / 10


def fs(x) -> str:
    if x is not None and num(x) is None:  # total over any recorded value: a non-number is not a length
        return f"not a usable length ({json.dumps(x, default=str)})"
    return "unknown" if x is None else f"{x} s" if 0 < abs(x) < 0.05 else f"{x:.1f} s"


def stall_gaps(unknown_s, counter_unknown_s=None, unknown_len_n=0) -> str:
    """The evidence gaps behind a stall (stall_runs, C36), in words; '' when none. unknown_len_n:
    intervals whose counter was not counted and whose length was not measured either (their total,
    counter_unknown_s, is then None: not known)."""
    out = []
    if unknown_s:
        out.append(f"{fs(unknown_s)} counted nothing while whether work was pending is not known")
    what = "whose counter was not counted (a counter gap, a wall-clock step or time between counter intervals)"
    if isinstance(unknown_len_n, int) and unknown_len_n > 0:
        out.append(f"intervals {what}, of a total length not known: {unknown_len_n} of them have no measured length")
    elif counter_unknown_s:
        out.append(f"{fs(counter_unknown_s)} {what}")
    return "; ".join(out)


def stall_bound(s, lower, unknown_s, counter_unknown_s=None, unknown_len_n=0) -> str:
    """A stall's length in words (stall_runs): "at least N s" where evidence gaps (unknown work or
    an unknown counter) may hide a longer one; "not known" where none was established and some
    interval is such a gap."""
    g = stall_gaps(unknown_s, counter_unknown_s, unknown_len_n)
    if s is None:
        return f"not known ({g})" if g else "unknown"
    return f"at least {fs(s)} ({g})" if lower and g else f"at least {fs(s)}" if lower else fs(s)


def stall_note(lower, unknown_s, counter_unknown_s=None, unknown_len_n=0, s=0.0) -> str:
    """A stall measurement's note: why it is only a lower bound, or why it is not known."""
    g = stall_gaps(unknown_s, counter_unknown_s, unknown_len_n)
    if lower:
        return f"a lower bound: {g}" if g else "a lower bound"
    return f"not known: {g}" if s is None and g else ""


def stall_args(d: dict, path: str) -> tuple:
    """(s, lower_bound, unknown_s, counter_unknown_s, unknown_len_n) of a window summary's `path` stall."""
    return (d.get(f"{path}_stall_s"), d.get(f"{path}_stall_lower_bound"), d.get(f"{path}_stall_unknown_s"),
            d.get(f"{path}_stall_counter_unknown_s"), d.get(f"{path}_stall_unknown_len_n") or 0)


def stall_dict_args(st) -> tuple:
    """The same from a stall_runs result (None: nothing measured)."""
    st = st or {}
    return (st.get("s"), st.get("lower_bound"), st.get("unknown_s"), st.get("counter_unknown_s"),
            st.get("unknown_len_n") or 0)


# The only names a node number is taken from: anything else (a raw address, a name with other text
# around the number) names no compose container, so it is never turned into a fault target.
NODE_NAME = {"broker": re.compile(r"broker-([0-9]+)", re.ASCII), "bookie": re.compile(r"bookie-([0-9]+)", re.ASCII),
             "zookeeper": re.compile(r"zk([0-9]+)", re.ASCII)}


def node_number(what: str, name) -> int | None:
    """The compose number in a node name of exactly the form broker-N, bookie-N or zkN; else None."""
    m = NODE_NAME[what].fullmatch(name) if isinstance(name, str) else None
    return int(m.group(1)) if m else None


def fault_label(what: str, n: int) -> str:
    return f"zk{n}" if what == "zookeeper" else f"{what}-{n}"


class Reservoir:
    """A uniform sample of at most `keep` (time, value) pairs, how many were offered, and the
    largest of all."""

    def __init__(self, keep: int = LAT_KEEP, seed: int = 0):
        self.keep, self.n, self.items, self.rng = keep, 0, [], random.Random(seed)
        self.max = None

    def add(self, x: float, t: float | None = None):
        self.n += 1
        self.max = x if self.max is None else max(self.max, x)
        if len(self.items) < self.keep:
            self.items.append((t, x))
        else:
            j = self.rng.randrange(self.n)
            if j < self.keep:
                self.items[j] = (t, x)

    def view(self, t0=None, t1=None) -> dict:
        """All of it, or only the values timed in (t0, t1]. Once sampling has dropped values, how
        many fell in a sub-window and the largest of them are not known (null)."""
        if t0 is None and t1 is None:
            xs = [x for _, x in self.items]
            return {"n": self.n, "kept": len(xs), "p50": pct(xs, .5), "p99": pct(xs, .99),
                    "max": None if self.max is None else shown(self.max, 1)}
        xs = [x for t, x in self.items if within(t, t0, t1)]
        exact = self.n == len(self.items)
        return {"n": len(xs) if exact else None, "kept": len(xs), "p50": pct(xs, .5), "p99": pct(xs, .99),
                "max": shown(max(xs), 1) if exact and xs else None, "window": [t0, t1]}


# A compact partition is a list (one per partition per second, so a run's record stays small):
# New fields are only ever appended (col() reads an older, shorter record as None: unknown).
# ledger_read_at is when the ledger metadata read completed, ledger_read_started when it began;
# claim_read_at is when the owner's ownership reply completed.
# claim_err: the error of the claim's read where the reading gives one (null: none given; a claim not
# read has no claim_read_at); bundle_read_at / bundle_err: the partition-to-bundle mapping's provenance
# (C19); backlog_precise: whether the partition's backlog was exact (C21, C27); lock_err: why the
# lock is not current evidence, including the latest ZooKeeper dump's failure while an older dump
# is retained (C26): any lock_err and the lock shows nothing now.
# claim/lock/bundle/ledger ages (C51): each of those reads' age at the reading, in seconds: the lab's
# monotonic <stem>_age_s where the reading carries it, else the wall difference from the reading's t
# (null: not known). Freshness is judged on them; the wall times above only place a read in a window.
# A record from before them falls back to the wall difference (part_age).
P_N, P_STATE, P_OWNER, P_LEDGER, P_ENS, P_ENS_CH, P_BACKLOG, P_BUNDLE, P_LOCK_KNOWN, P_LSTATE, P_LREAD, P_LERR, \
    P_LOCK_OWNER, P_LOCK_AT, P_CLAIMED, P_CLAIM_AT, P_LSTART, P_CLAIM_ERR, P_BUNDLE_AT, P_BUNDLE_ERR, \
    P_BACKLOG_PRECISE, P_LOCK_ERR, P_CLAIM_AGE, P_LOCK_AGE, P_BUNDLE_AGE, P_LREAD_AGE, \
    P_LIST_AT, P_LIST_ERR, P_LIST_UNRES, P_LIST_AGE = range(30)
PART_FIELDS = ("n", "state", "owner", "ledger", "ensemble", "ensemble_changes", "backlog", "bundle", "lock_known",
               "ledger_state", "ledger_read_at", "ledger_error", "lock_owner", "lock_read_at", "claimed_by",
               "claim_read_at", "ledger_read_started", "claim_err", "bundle_read_at", "bundle_err", "backlog_precise",
               "lock_err", "claim_read_at:age", "lock_read_at:age", "bundle_read_at:age", "ledger_read_at:age",
               # the ledger catalog listing behind the ledger fields (audit round 17, finding 4): when it was
               # listed, its failure, how many listed ledgers it could not place, and its age at the reading
               "ledger_listed_at", "ledger_listing_error", "ledger_unresolved", "ledger_listed_at:age")
TIMED = ("admin", "zookeeper", "ledger metadata", "faults", "bookie registry", "bookie ports")
LOCK_FRESH_S = 6.0  # a ZooKeeper dump older than this, at the reading, does not show who holds a lock
CLAIM_FRESH_S = 6.0  # an owner's ownership reply older than this, at the reading, does not show what it claims
LEDGER_FRESH_S = 10.0  # ledger metadata older than this, at the reading, does not show an open ensemble
STATS_FRESH_S = 6.0  # a partition's backlog read longer ago than this is not its backlog now
REGS_FRESH_S = 3.0
# A fault read-back (the ops helper's check) older than this when listed no longer shows the fault in place
# (the helper reads back every 10 s and itself calls a check older than 2 x 10 + 5 s not known now); two
# successive read-backs of one fault further apart than this leave the time between them unverified.
FAULT_CHECK_FRESH_S = 25.0
CLOCK_STEP_S = 1.0  # wall and monotonic durations of a run differing by more than this: the wall clock stepped
CONTAINER_FRESH_S = 6.0  # a container status read longer ago than this, at recovery's admission, confirms nothing
CONN_FRESH_S = 6.0  # a client's connection observed longer ago than this, at the reading, does not show it connected


def num(x):
    """A finite number, else None (unknown)."""
    return x if isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) else None


def col(p, i):
    """Field i of a compact partition; None where an older, shorter record has no such field."""
    return p[i] if len(p) > i else None


def reading_age(at, now, age=MISSING):
    """How old an observation was at the reading (contract C51), in seconds: its supplied age (the
    lab's monotonic seconds from the observation to the reading's capture) whenever the reading
    carries that field: a number is the age, anything else (null, a string) an age not known (None),
    never rebuilt from the wall stamps. Only where the field is absent (MISSING: an older lab or
    record) the wall difference now - at, both the lab's wall stamps (a wall-clock step between them
    makes it wrong: a negative one is never fresh, age_ok). None: not known."""
    if age is not MISSING:
        return num(age)
    return None if at is None or now is None else now - at


def age_ok(at, now, max_age, age=MISSING) -> bool:
    """An observation no older than max_age at `now` (reading_age: its monotonic age when supplied,
    else the wall difference). A negative age (a wall stamp in the future, or a negative supplied
    age) is not fresh; an unknown one is not fresh."""
    a = reading_age(at, now, age)
    return a is not None and max_age is not None and 0 <= a <= max_age


# C51: the field holding an observation's monotonic age at the reading, beside its wall stamp; the
# rule is "<stem>_at" -> "<stem>_age_s", except these, named by the lab before the rule
# C54: registration and connection-span ages the lab publishes; kept in compact records as given
REG_AGE_KEYS = ("connected_age_s", "conns_from_age_s", "conns_to_age_s")
SPAN_AGE_KEYS = ("conns_started_age_s", "conns_from_age_s", "conns_to_age_s")
AGE_FIELD = {"rw_read_at": "rw_age_s", "port_read_at": "port_age_s"}


def age_field(at_key: str) -> str:
    return AGE_FIELD.get(at_key) or (at_key[:-3] if at_key.endswith("_at") else at_key) + "_age_s"


def field_age(d: dict, at_key: str, now):
    """reading_age of d[at_key], with d's own age field (age_field) when d carries one."""
    k = age_field(at_key)
    return reading_age(num(d.get(at_key)), now, d[k] if k in d else MISSING)


def field_fresh(d: dict, at_key: str, now, max_age) -> bool:
    """age_ok of d[at_key] by its age field when d carries one (C51), else its wall stamp."""
    a = field_age(d, at_key, now)
    return a is not None and max_age is not None and 0 <= a <= max_age


def ago(a) -> str:
    """An age at the reading in words; a negative one is not current (the clocks disagree)."""
    return ("at a time not known" if a is None else
            f"dated {-a:.1f} s after the reading (the clocks disagree)" if a < 0 else f"{a:.1f} s before the reading")


def effective(f: dict) -> dict:
    """A fault's latest effective-state read-back from the ops helper: {ok, at, detail, age_s}. ok
    True: read back in place at `at`; False: read back no longer in place; None with an `at`: the
    read-back failed. at None: no read-back is known (neither in place nor not). age_s: how old the
    helper said it was when it listed it (its own monotonic clock), None if not said."""
    c = f.get("check")
    if isinstance(c, dict) and c.get("at") is not None:
        ok = c.get("ok") if c.get("ok") in (True, False) else None
        age = c.get("age_s") if isinstance(c.get("age_s"), (int, float)) and not isinstance(c.get("age_s"), bool) \
            else None
        return {"ok": ok, "at": c["at"], "detail": (c.get("detail") if ok is not None else c.get("error")) or None,
                "age_s": age}
    if f.get("verified") and f.get("verified_at") is not None:
        return {"ok": True, "at": f["verified_at"], "detail": f["verified"], "age_s": None}
    return {"ok": None, "at": None, "detail": None, "age_s": None}


def check_span(c: dict) -> tuple:
    """(start, done) of one ops read-back, its wall times: `at` is when it was taken; where the
    helper also gives `started_at` or `done_at`, the read spans them. (None, None) if not timed."""
    at = num(c.get("at"))
    start = num(c.get("started_at"))
    done = num(c.get("done_at"))
    start = at if start is None else start
    done = at if done is None else done
    if start is None or done is None or done < start:
        return None, None
    return start, done


def gap_dropped(g: dict) -> bool:
    """An ops check gap that says older read-backs were dropped (not kept): nothing before its end
    can be shown either way."""
    why = str(g.get("why") or "").lower()
    return g.get("kind") == "dropped" or "dropped" in why or "not kept" in why


def fault_obs(f: dict, inc) -> dict:
    """What a run keeps of one listed fault: its instance (the helper's immutable id, C15; since and
    the helper's incarnation, kept for display), its phase, every read-back the helper listed for it ({start, done, ok, detail}) and the gaps the
    helper reported in them ({from, to, why, dropped}). Unknown stays None."""
    raw = f.get("checks") if isinstance(f.get("checks"), list) else [f["check"]] if isinstance(f.get("check"), dict) \
        else []
    checks = []
    for c in raw:
        if not isinstance(c, dict):
            continue
        start, done = check_span(c)
        if start is None:
            continue
        ok = c.get("ok") if c.get("ok") in (True, False) else None
        checks.append({"start": start, "done": done, "ok": ok,
                       "detail": str((c.get("detail") if ok is not None else c.get("error")) or "")[:200] or None})
    gaps = [{"from": num(g.get("from")), "to": num(g.get("to")), "why": str(g.get("why") or "")[:200],
             "dropped": gap_dropped(g)} for g in f.get("check_gaps") or [] if isinstance(g, dict)]
    inc = f.get("incarnation", inc)
    return {"since": num(f.get("since")), "inc": inc if isinstance(inc, str) and inc else None,
            "instance": fault_instance(f),
            "phase": f.get("phase") if isinstance(f.get("phase"), str) else None, "checks": checks, "gaps": gaps}


def process_down_current(m: dict):
    """A member's process-down evidence (contract C6) as (True, its read-back's wall time) only while
    current: the lab's own monotonic age of the docker read-back within its max_age_s. Stale or
    undated evidence, or evidence without that age, says nothing: (None, None). The read-back's
    wall time is the ops helper's clock (another process): it places the evidence in a window, it
    never decides its freshness."""
    pd = m.get("process_down")
    if not isinstance(pd, dict):
        return None, None
    age, lim, at = num(pd.get("read_back_mono_age_s")), num(pd.get("max_age_s")), num(pd.get("read_back_at"))
    if pd.get("current") is not True or age is None or lim is None or not 0 <= age <= lim or at is None:
        return None, None
    return True, at


def member_evidence(m: dict, now, max_age) -> tuple:
    """(serving, when it was observed) of one ZooKeeper member at a reading (contract C12): False
    from current process-down evidence, dated by its docker read-back (read_back_at), never by the
    reading: accepting a read-back as current for its max age is a freshness policy, not another
    observation. The read-back that opens a fault's verified window is itself an in-place
    observation of the fault, so that window is closed at its start (Closed, Measure.win) and this
    evidence counts in it at its own time. Else True or False only from the member's own error-free
    read, no older than the zookeeper source's max age at the reading, at that read; else (None,
    None): unknown. `now` and read_at are both the lab's wall stamps."""
    down, at = process_down_current(m)
    if down:
        return False, at
    if m.get("error") or m.get("serving") not in (True, False) or max_age is None \
            or not field_fresh(m, "read_at", now, max_age):  # its read_age_s when the lab gives it (C51)
        return None, None
    return m["serving"], num(m["read_at"])


def member_serving(m: dict, now, max_age):
    """A ZooKeeper member's serving as reading-time evidence: True, False or None (member_evidence)."""
    return member_evidence(m, now, max_age)[0]


def quorum_seen(mem, t0=None, t1=None) -> tuple:
    """(quorum, at) from the members' own qualified evidence (compact `mem`: [name, serving, at,
    state]) observed in (t0, t1] (any time when t0 is None). True: a member read in the window
    answered serving as leader or standalone (a leader leads only with a quorum), or a majority
    answered serving; at: the read that completes that evidence. False: so many members were
    observed not serving in the window that the rest cannot form a majority; at likewise. None
    otherwise, with at None: an unread, stale or out-of-window member may be serving or not."""
    if not mem:
        return None, None
    n = len(mem)
    need = n // 2 + 1
    def inside(at):
        return at is not None and (t0 is None or within(at, t0, t1))
    ups = sorted(x[2] for x in mem if x[1] is True and inside(x[2]))
    downs = sorted(x[2] for x in mem if x[1] is False and inside(x[2]))
    if len(downs) > n - need:
        return False, downs[n - need]
    lead = [x[2] for x in mem if x[1] is True and inside(x[2]) and len(x) > 3 and x[3] in ("leader", "standalone")]
    if lead:
        return True, min(lead)
    if len(ups) >= need:
        return True, ups[need - 1]
    return None, None


def client_connected(c: dict, now):
    """A client's connection as reading-time evidence (C12): True or False only from an error-free
    observation no older than CONN_FRESH_S at the reading, aged by its conn_read_age_s (the lab's
    monotonic age at the reading's capture, C51) when the reading carries it, by the wall stamps
    only where it does not; else None (unknown)."""
    if c.get("conn_err") or c.get("connected") not in (True, False) \
            or not field_fresh(c, "conn_read_at", now, CONN_FRESH_S):
        return None
    return c["connected"]


def bookie_fact(f: dict, now=None) -> list:
    """What a run keeps of one bookie's facts (contract C18): [registered, rw_read_at, rw_err,
    reachable, port_read_at, port_err, rw_age, port_age], each fact with the time and error of its
    own generation. A fact read with an error, or without its time, is kept as unknown (None).
    rw_age / port_age (C51): each fact's age at the reading (`now`, the reading's t): its monotonic
    rw_age_s / port_age_s when the reading carries it, else the wall difference; None when not
    known. The wall times stay for placing the facts (after a restore), never for their freshness."""
    rw_at, rw_err = num(f.get("rw_read_at")), f.get("rw_err") or None
    port_at, port_err = num(f.get("port_read_at")), f.get("port_err") or f.get("reachable_err") or None
    reg = f.get("registered") if f.get("registered") in (True, False) and not rw_err and rw_at is not None else None
    reach = f.get("reachable") if f.get("reachable") in (True, False) and not port_err and port_at is not None \
        else None
    return [reg, rw_at, None if rw_err is None else str(rw_err)[:200], reach, port_at,
            None if port_err is None else str(port_err)[:200], field_age(f, "rw_read_at", now),
            field_age(f, "port_read_at", now)]


def fact_said(v, at, err, since, now, max_age, age=MISSING) -> tuple:
    """(True/False/None, words) of one bookie fact kept by bookie_fact: a value only from an
    error-free read completed after `since` (its wall time: placement) and no older than max_age
    at the reading (its kept age, C51; the wall difference only for an older record without one)."""
    if err:
        return None, f"its latest read failed: {err}"
    if v is None or at is None:
        return None, "not read"
    if not within(at, since):
        return None, f"read {at - since:+.1f} s from the restore, not after it"
    a = reading_age(at, now, age)
    if max_age is None or not age_ok(at, now, max_age, age):
        return None, ("its age at the reading is not known" if a is None else
                      f"dated {-a:.1f} s after the reading (the clocks disagree): not current" if a < 0 else
                      f"read {a:.1f} s before the reading, older than its source's limit")
    return v, "yes" if v else "no"


def compact_part(p: dict, now) -> list:
    """A full reading's partition as a compact one (PART_FIELDS), node names as identities (C14);
    "<field>:age" columns hold that read's age at the reading `now` (field_age, C51)."""
    out = []
    for k in PART_FIELDS:
        if k.endswith(":age"):
            out.append(field_age(p, k[:-4], now))
            continue
        v = p.get(k)
        if k == "ensemble":
            v = None if v is None else [base_name(x) for x in v]
        elif k in ("owner", "lock_owner", "claimed_by"):
            v = base_name(v)
        out.append(v)
    return out


def compact(r: dict, phase: str) -> dict:
    """The parts of a lab reading a run keeps, one per second. Unread stays None (an unknown
    ensemble is None, never an empty one). `at` is when each source's latest successful read
    completed, exactly as the lab recorded it (its `read_at`; None if it has none), so a judge can
    place an observation inside or outside a window. It is never rebuilt from the display age.

    Broker and bookie names are kept as identities (contract C14): a label's " (last known)"
    suffix is dropped (logic.base_name) and `last_known` lists the names that carried it, so a
    relabel never reads as another node."""
    bookies = {base_name(k): v for k, v in (r.get("bookies") or {}).items()}
    bk = {b: bookie_fact(f, r["t"]) for b, f in bookies.items()}
    zk = r.get("zk") or {}
    members = zk.get("members") or []
    srcs = r.get("sources") or {}
    faults = r.get("faults")
    max_age = num((srcs.get("zookeeper") or {}).get("stale_after"))
    mem = [[m.get("name"), *member_evidence(m, r["t"], max_age), m.get("state"), field_age(m, "read_at", r["t"])]
           for m in members]
    clients = r.get("clients") or []
    conn = [[c.get("name"), client_connected(c, r["t"]), num(c.get("conn_read_at")),
             field_age(c, "conn_read_at", r["t"])] for c in clients]
    labels = [x for x in (r.get("brokers") or []) + [p.get(k) for p in r.get("partitions") or []
                                                      for k in ("owner", "lock_owner", "claimed_by")]
              + list(r.get("bookies") or {}) if isinstance(x, str)]

    return {"t": r["t"], "phase": phase,
            "stale": sorted(n for n, v in srcs.items() if v.get("stale")),
            # a source whose latest read failed: its value is an older read's, not current evidence
            "failing": sorted(n for n, v in srcs.items() if (v or {}).get("err")),
            "at": {n: num((srcs[n] or {}).get("read_at")) for n in TIMED if n in srcs},
            "max_age": {n: num((srcs[n] or {}).get("stale_after")) for n in TIMED if n in srcs},
            "admin_errors": sorted(k for k, v in (r.get("readings") or {}).items() if (v or {}).get("error")),
            "brokers": [base_name(b) for b in r.get("brokers") or []],
            "down": sorted(base_name(b) for b in r.get("down") or []),
            "last_known": sorted({base_name(x) for x in labels if x != base_name(x)}),
            "parts": [compact_part(p, r["t"]) for p in r.get("partitions") or []],
            # registered (writable) bookies only where every bookie's registry fact was read without error
            "rw": sorted(b for b, f in bk.items() if f[0]) if bk and all(f[0] is not None for f in bk.values())
            else None if bk else [],
            "reach": sorted(b for b, f in bk.items() if f[3]),
            "reach_unknown": sorted(b for b, f in bk.items() if f[3] is None),
            "bk": bk,
            # serving counts a member only on its own fresh, error-free read or current process-down
            # evidence (C12); mem: [name, serving (True/False/None unknown), when observed, state,
            # its read's age at the reading (C51: read_age_s, else the wall difference)]
            "zk": {"up": zk.get("up"), "serving": sum(1 for x in mem if x[1] is True),
                   "serving_unknown": sum(1 for x in mem if x[1] is None), "members": len(members), "mem": mem,
                   # connected (C25, C34): True names a member that listed the session; False only
                   # that no member's connection list, read one after another over [conns_from,
                   # conns_to], listed it: not that it was disconnected at any instant. Nothing in
                   # runs takes False as disconnection; it is kept for the record with its span.
                   "regs": {base_name(k): {"connected": v.get("connected"), "bundles": v.get("bundles"),
                                           "sid": v.get("sid"), "conns_from": v.get("conns_from"),
                                           "conns_to": v.get("conns_to"),
                                           # C54: lab-monotonic ages at the reading (null: unknown)
                                           **{a: v.get(a) for a in REG_AGE_KEYS if a in v}}
                            for k, v in (zk.get("regs") or {}).items()},
                   "regs_at": zk.get("regs_at"), "regs_age_s": field_age(zk, "regs_at", r["t"]),
                   "conns_from": zk.get("conns_from"), "conns_to": zk.get("conns_to"),
                   **{a: zk.get(a) for a in SPAN_AGE_KEYS if a in zk}},
            "faults": None if faults is None else [f["label"] for f in faults],
            "fault_checks": None if faults is None else {f["label"]: effective(f) for f in faults},
            "fault_obs": None if faults is None else {f["label"]: fault_obs(f, r.get("faults_incarnation"))
                                                      for f in faults},
            "clients": len(clients),
            # a client counts as connected only on a fresh, error-free observation (C12); conn:
            # [name, connected (True/False/None unknown), its conn_read_at, its age at the reading
            # (C51: conn_read_age_s, else the wall difference; null: not known)]
            "clients_down": [x[0] for x in conn if x[1] is not True], "conn": conn,
            "workload": {k: (r.get("workload") or {}).get(k) for k in WL_KEYS}}


def aged_reading(r: dict, extra: float) -> dict:
    """A full lab reading as it stands `extra` seconds after its capture (audit round 16, finding
    4): every C51 age (a "<stem>_age_s" field: an observation's lab-monotonic age at the reading's
    capture; never a limit such as max_age_s) grows by extra; each source's age grows by it and the source is stale once that passes
    its stale_after; the reading's own wall time t moves by it, so an age rebuilt from wall stamps
    (an older lab without the age fields) grows the same. compact() of the result judges the same
    evidence at that later moment: nothing read before it is taken as younger than it is then."""
    def walk(x):
        if isinstance(x, dict):
            return {k: (v + extra if isinstance(k, str) and k.endswith("_age_s") and not k.endswith("max_age_s")
                        and num(v) is not None else walk(v)) for k, v in x.items()}
        if isinstance(x, list):
            return [walk(v) for v in x]
        return x
    out = walk(r)
    if num(out.get("t")) is not None:
        out["t"] = out["t"] + extra
    for v in (out.get("sources") or {}).values():
        if isinstance(v, dict):
            if num(v.get("age")) is not None:
                v["age"] = v["age"] + extra
                lim = num(v.get("stale_after"))
                v["stale"] = bool(v.get("stale")) or lim is None or v["age"] > lim
            else:
                v["stale"] = True
    return out


def evidence_ref(run) -> tuple:
    """(reference, upper_bound) for aging a run's latest reading (C59): its capture's monotonic time
    when the lab gave one (exact), else the time it was requested (the capture is no earlier, so an
    age from it is an upper bound)."""
    if run.capture_mono is not None:
        return run.capture_mono, False
    return run.read_mono, True


def admin_limit(s: dict):
    """The admin source's max age at reading s (compact: max_age; full reading: its sources)."""
    lim = (s.get("max_age") or {}).get("admin")
    if lim is None:
        lim = ((s.get("sources") or {}).get("admin") or {}).get("stale_after")
    return num(lim)


def part_age(p, i_age, i_at, t):
    """A compact partition's read age at its reading (C51): the kept age column, or, in a record
    from before it, the wall difference t - its wall time (None when either is unknown)."""
    if len(p) > i_age:
        return num(p[i_age])
    at = col(p, i_at)
    return None if at is None or t is None else t - at


def part_fresh(p, i_age, i_at, t, max_age) -> bool:
    a = part_age(p, i_age, i_at, t)
    return a is not None and max_age is not None and 0 <= a <= max_age


def owner_evidence(p, s) -> str:
    """The one ownership-evidence policy (contract C26), for compact partition p at reading s: ''
    when every constituent of what it shows about its owner is current at s["t"], else why not:
    the owner's claim read without error and no older than CLAIM_FRESH_S; the ZooKeeper dump that
    showed the bundle's lock read (lock_known) and no older than LOCK_FRESH_S; the partition's
    bundle mapping (C19) without error and read no longer ago than the admin source's max age.
    Each age is measured at the reading; a time in the future is not fresh. An older, shorter
    record without these fields shows none of it."""
    t = s.get("t")
    if col(p, P_CLAIM_ERR):
        return f"the owner's claim read failed ({col(p, P_CLAIM_ERR)})"
    if col(p, P_CLAIM_AT) is None:
        return "the owner's claim not read"
    if not part_fresh(p, P_CLAIM_AGE, P_CLAIM_AT, t, CLAIM_FRESH_S):
        return f"the owner's claim read {ago(part_age(p, P_CLAIM_AGE, P_CLAIM_AT, t))} (limit {CLAIM_FRESH_S:.0f} s)"
    if col(p, P_LOCK_ERR):
        return f"the lock's latest read failed or is not current ({col(p, P_LOCK_ERR)})"
    if col(p, P_LOCK_KNOWN) is not True or col(p, P_LOCK_AT) is None:
        return "lock not read"
    if not part_fresh(p, P_LOCK_AGE, P_LOCK_AT, t, LOCK_FRESH_S):
        return f"lock read {ago(part_age(p, P_LOCK_AGE, P_LOCK_AT, t))} (limit {LOCK_FRESH_S:.0f} s)"
    if col(p, P_BUNDLE_ERR):
        return f"its bundle mapping's latest read failed ({col(p, P_BUNDLE_ERR)})"
    lim, at = admin_limit(s), col(p, P_BUNDLE_AT)
    if at is None:
        return "its bundle mapping's read time not known"
    if lim is None or not part_fresh(p, P_BUNDLE_AGE, P_BUNDLE_AT, t, lim):
        return (f"its bundle mapping read {ago(part_age(p, P_BUNDLE_AGE, P_BUNDLE_AT, t))}"
                + (f" (limit {lim:g} s)" if lim is not None else " (the admin source's limit not known)"))
    return ""


def locked(p, s, since=None) -> bool:
    """A compact partition owned by a broker that a ZooKeeper dump, fresh at reading s, showed
    holding the bundle's lock: affirmative evidence, not just the absence of a contradiction (a
    claim alone can come from a broker's stale cache), and only where the ownership-evidence policy
    (owner_evidence, C26) holds at s. With `since`, both the owner's claim and the lock were also
    read after it."""
    ok = (p[P_STATE] == OWNED and p[P_OWNER] is not None and col(p, P_LOCK_KNOWN) is True
          and col(p, P_LOCK_OWNER) == p[P_OWNER] and not owner_evidence(p, s))
    return ok and (since is None or (within(col(p, P_CLAIM_AT), since) and within(col(p, P_LOCK_AT), since)))


def lock_said(p, s) -> str:
    """What a reading showed of a partition's claim and lock, for a check's `observed`."""
    if locked(p, s):
        return f"owned by {p[P_OWNER]}, lock held"
    why = owner_evidence(p, s)
    lock = (why or f"lock held by {col(p, P_LOCK_OWNER) or 'no broker'}")
    if col(p, P_CLAIMED):
        return f"{p[P_STATE]}: claimed by {col(p, P_CLAIMED)}, {lock}"
    return f"{p[P_STATE]}" + (f" by {p[P_OWNER]}, {lock}" if p[P_STATE] == OWNED else "")


def fresh(s: dict, *sources) -> bool:
    """None of `sources` stale at reading s, nor failing (its latest read failed, so its value is
    an older read's); for admin, also no admin sub-reading (bundle ranges,
    partition count, partition bundles) whose latest read failed, since its value is then kept
    from an older read."""
    if any(n in s["stale"] or n in s.get("failing", ()) for n in sources):
        return False
    return not ("admin" in sources and s.get("admin_errors"))


def obs_at(s: dict, source: str):
    """When `source`'s reading in sample s completed; None where not known."""
    return (s.get("at") or {}).get(source)


def parts_of(s: dict) -> dict:
    return {p[0]: p for p in s["parts"]}


def regs_fresh(s: dict) -> bool:
    """A sample's ZooKeeper dump fresh at the reading: by its kept regs_age_s (C51) where the
    sample has one, else (an older record) the wall difference."""
    z = s["zk"]
    return age_ok(num(z.get("regs_at")), s["t"], REGS_FRESH_S, z["regs_age_s"] if "regs_age_s" in z else MISSING)


class Closed(float):
    """A window start that is itself an observation of what the window is about: a fault's verified
    window opens at the completion of the read-back that found it in place, and that read-back (or
    evidence dated at it) observed the fault, so the window is [t0, t1], not (t0, t1]. Arithmetic on
    it gives a plain float: a start moved by any amount is an ordinary (open) start again."""

    def __repr__(self):
        return f"Closed({float(self)!r})"


def after_start(t, t0) -> bool:
    """t not before the window's start: t > t0, or t >= t0 where t0 is Closed."""
    return t is not None and (t >= t0 if isinstance(t0, Closed) else t > t0)


def within(t, t0, t1=None) -> bool:
    """t in (t0, t1]: a reading taken at the injection's instant was taken before it; t in [t0, t1]
    where t0 is Closed (a fault's verified window, opened by an observation of the fault). t1 None
    while the window is still open (a run deciding whether to stop). An unknown time is in no
    window."""
    return after_start(t, t0) and (t1 is None or t <= t1)


def all_within(times, t0, t1=None) -> bool:
    """Every one of `times` (the constituent observations of one piece of evidence) in (t0, t1]. One
    unknown, or one outside, and the evidence says nothing about the window, for or against."""
    times = list(times)
    return bool(times) and all(within(x, t0, t1) for x in times)


def owner_times(p, s) -> list:
    """The constituent observation times of a partition's owner as reading s showed it: the admin
    reading, the owner's ownership reply, the ZooKeeper dump that showed its lock and the read of
    the partition's bundle mapping (C19, C26)."""
    return [obs_at(s, "admin"), col(p, P_CLAIM_AT), col(p, P_LOCK_AT), col(p, P_BUNDLE_AT)]


def handover(samples, broker, parts, t0, t1=None) -> dict:
    """at: when the first fresh admin reading showed every one of `parts` owned by another broker
    that a fresh ZooKeeper dump showed holding its lock, with the admin reading, every owner's claim
    and every lock read in (t0, t1]; the latest of those reads. unresolved: the first admin reading
    in the window that showed it with one of those reads unknown or outside the window (so the
    ownership may predate the injection, or postdate the window): not evidence of a handover in it."""
    out = {"at": None, "unresolved": None}
    for s in samples:
        if not parts or not within(obs_at(s, "admin"), t0, t1) or not fresh(s, "admin"):
            continue
        st = parts_of(s)
        if not all(n in st and locked(st[n], s) and st[n][P_OWNER] != broker for n in parts):
            continue
        times = [x for n in parts for x in owner_times(st[n], s)]
        if all_within(times, t0, t1):
            out["at"] = max(times)
            return out
        if out["unresolved"] is None:
            out["unresolved"] = obs_at(s, "admin")
    return out


def handover_at(samples, broker, parts, t0, t1=None):
    return handover(samples, broker, parts, t0, t1)["at"]


def claimed_unlocked(samples, broker, t0, t1=None) -> tuple[list, list]:
    """(partitions a fresh admin reading completed in (t0, t1] showed `broker` claiming while
    ZooKeeper's lock was not its session's, with the claim and the lock both read in (t0, t1];
    partitions shown so in such a reading with the claim or the lock read unknown or outside it,
    which says nothing either way about the window)."""
    out, unresolved = set(), set()
    for s in samples:
        if within(obs_at(s, "admin"), t0, t1) and fresh(s, "admin"):
            for p in s["parts"]:
                if col(p, P_CLAIMED) == broker:
                    ok = all_within(owner_times(p, s), t0, t1) and not owner_evidence(p, s)
                    (out if ok else unresolved).add(p[P_N])
    return sorted(out), sorted(unresolved - out)


def unlocked_holders(samples, broker, parts, t0, t1=None) -> list:
    """Who held ZooKeeper's lock for `parts` in the fresh admin readings (t0, t1] that showed
    `broker` claiming them without it: broker names, "no broker" for a lock nobody held, sorted."""
    held = set()
    for s in samples:
        if within(obs_at(s, "admin"), t0, t1) and fresh(s, "admin"):
            for p in s["parts"]:
                if p[P_N] in parts and col(p, P_CLAIMED) == broker and all_within(owner_times(p, s), t0, t1) \
                        and not owner_evidence(p, s):
                    held.add(col(p, P_LOCK_OWNER) or "no broker")
    return sorted(held)


def holders_phrase(holders) -> str:
    if not holders:
        return "while ZooKeeper's lock was not its session's"
    if holders == ["no broker"]:
        return "while no broker's session held ZooKeeper's lock"
    return f"while ZooKeeper's lock was held by {', '.join(holders)}"


def reg_gone(samples, name, t0, t1=None):
    """From fresh `dump` reads up to t1: (last time `name` was seen registered in ZooKeeper, first
    read in [t0, t1] it was not, the last fresh read up to t1). (last, None, last): still
    registered at that last read; (None, None, _): never seen registered."""
    seen = last_read = None
    for s in samples:
        if not regs_fresh(s):
            continue
        at = s["zk"]["regs_at"]
        if t1 is not None and at > t1:
            break
        last_read = at
        if name in s["zk"]["regs"]:
            seen = at
        elif seen is not None and after_start(at, t0):
            return seen, at, at
    return seen, None, last_read


def owner_move_counts(samples, t0, t1=None) -> dict:
    """Owner changes between consecutive fresh readings up to t1 (counted from t0), where both
    owners were seen holding the lock. The move happened after the latest read that showed the old
    owner and no later than the earliest read that showed the new one: it counts only where that
    interval is not empty and lies in (t0, t1], so a read earlier than t0 never dates a move inside
    the window, and reads whose times overlap date nothing."""
    last: dict = {}  # partition -> (owner, latest read that showed it, or None if one was unknown)
    moves = straddling = 0
    for s in samples:
        at = obs_at(s, "admin")
        if at is None or not fresh(s, "admin") or (t1 is not None and at > t1):
            continue
        for n, p in parts_of(s).items():
            if not locked(p, s):
                continue
            times = owner_times(p, s)
            known_t = None if any(x is None for x in times) else times
            if n in last and last[n][0] != p[P_OWNER] and last[n][1] is not None and known_t is not None \
                    and last[n][1] < min(known_t) and (t1 is None or max(known_t) <= t1):
                if t0 <= last[n][1]:
                    moves += 1
                elif t0 < min(known_t):
                    straddling += 1
            last[n] = (p[P_OWNER], None if known_t is None else max(known_t))
    return {"inside": moves, "straddling": straddling}


def owner_moves(samples, t0, t1=None) -> int:
    """Owner changes placed wholly inside (t0, t1] (owner_move_counts "inside")."""
    return owner_move_counts(samples, t0, t1)["inside"]


def moves_phrase(c: dict) -> str:
    """Owner changes for a verdict: those placed inside the window, and apart those between a read
    before t0 and one after it, which may have happened on either side of t0."""
    out = f"{c['inside']} owner changes placed inside the window"
    if c["straddling"]:
        out += (f" and {c['straddling']} between a reading before it and one after it (the change may predate "
                "the window by up to that gap, so it is not placed either side)")
    return out


# Series points count the interval [t_from, t_to] (wall; t = t_to is the lab's measurement, not its
# publication, published_at), dt long on the monotonic clock (contract C33). A window's totals and
# stalls use only the intervals wholly inside it; one straddling an edge is counted apart ("edge"),
# never attributed to either side. An interval during which the wall clock stepped (clock_step_s)
# is attributed to no window at all: its wall endpoints do not say where its counts belong.
WINDOW_SEMANTICS = ("whole seconds of the lab's counters inside the window; seconds straddling its start or end "
                    "are counted apart as unattributed; a second during which the wall clock stepped is attributed "
                    "to no window")
STEP_POINT_S = 0.5  # a counter interval whose wall and monotonic lengths differ by more than this: clock stepped


def dur(p):
    """A series point's measured length (its monotonic `dt`, seconds), or None where it carries no
    usable one. Never a nominal sampling interval: a length that was not measured is not known."""
    v = num(p.get("dt"))
    return v if v is not None and v >= 0 else None


def secs(points):
    """The summed measured length of `points` (seconds, logic.shown), or None when any of them has
    no measured length (dur None): a total with an unknown part is not known, never estimated."""
    ds = [dur(p) for p in points]
    return None if any(d is None for d in ds) else shown(sum(ds), 1)


def unmeasured(points) -> int:
    """How many of `points` have no measured length (dur None)."""
    return sum(dur(p) is None for p in points)


def span_of(p) -> tuple:
    """A series point's interval on the wall clock (C33): its own t_from / t_to where it carries
    them; only an older point without them falls back to t - dt (wall minus a monotonic length).
    Without endpoints or a measured dt its start is not known: (None, t). Such a point lies wholly
    inside no window and on no window's edge (placed()); it is counted apart (summary's
    `unplaced`), never given a nominal one-second interval."""
    lo, hi = num(p.get("t_from")), num(p.get("t_to"))
    if lo is not None and hi is not None:
        return lo, hi
    d, t = dur(p), num(p.get("t"))
    return (None if d is None or t is None else t - d), t


def placed(p) -> bool:
    """A series point whose interval is known on the wall clock (span_of)."""
    return span_of(p)[0] is not None and span_of(p)[1] is not None


def clock_step_of(p):
    """How far the wall clock moved against the monotonic clock over a point's interval (C33:
    (t_to - t_from) - dt), the worse of the point's own clock_step_s and that recomputed from its
    endpoints; None for an older point without endpoints, where it cannot be checked."""
    lo, hi, dt = num(p.get("t_from")), num(p.get("t_to")), num(p.get("dt"))
    got = [x for x in (num(p.get("clock_step_s")), None if None in (lo, hi, dt) else (hi - lo) - dt)
           if x is not None]
    return max(got, key=abs) if got else None


def stepped(p) -> bool:
    """A point not attributed to any window (C33): the wall clock stepped by more than STEP_POINT_S
    over its interval, or it carries endpoints but its step could not be worked out (a
    clock_step_s present but not a number, or an endpoint or dt unusable): unknown is not none."""
    st = clock_step_of(p)
    if st is not None:
        return abs(st) > STEP_POINT_S
    return "clock_step_s" in p or "t_from" in p or "t_to" in p


def series_window(series, t0, t1) -> list:
    """Series points whose whole interval lies inside [t0, t1]. A stepped point (C33) can be
    among them, but none of its counters is known (known()): it is an evidence gap there."""
    return [p for p in series if placed(p) and span_of(p)[0] >= t0 and span_of(p)[1] <= t1]


def series_edges(series, t0, t1) -> list:
    """Series points whose interval overlaps the window but is not wholly inside it."""
    return [p for p in series if placed(p) and span_of(p)[1] > t0 and span_of(p)[0] < t1
            and not (span_of(p)[0] >= t0 and span_of(p)[1] <= t1)]


def unplaced_in(series, t0, t1) -> int:
    """Series points measured (t) inside [t0, t1] whose interval is not known (no endpoints, no
    measured dt): their counts are attributed to no window, a gap in what it counted."""
    return sum(not placed(p) and num(p.get("t")) is not None and t0 <= p["t"] <= t1 for p in series)


def stepped_near(series, t0, t1) -> list:
    """Stepped points (C33) with either wall endpoint inside [t0, t1]: their counts belong to no
    window, so the window may be missing some; reported as a gap near it."""
    return [p for p in series if stepped(p) and any(x is not None and t0 <= x <= t1 for x in span_of(p))]


def instants(series, t0, t1) -> list:
    """Series points read at an instant inside (t0, t1] (pending sends): never a stepped one."""
    return [p for p in series if not stepped(p) and after_start(span_of(p)[1], t0) and span_of(p)[1] <= t1]


COUNTER_KEYS = ("acked", "errors", "recv", "recv_errors", "ooo", "reordered", "dup_reordered", "dups", "redelivered")


def known(p, k="acked") -> bool:
    """A series point whose counter `k` was measured (no counter gap) and can be placed (no clock
    step over its interval, C33): its exact integer delta (contract C13, `counts`), or, in a point
    from before counts were kept, its rate. Never one without a measured length (dur None): it
    cannot be placed in time, so for stalls and coverage it is a gap of unknown length."""
    if p.get("gap") or stepped(p) or dur(p) is None:
        return False
    cs = p.get("counts")
    if isinstance(cs, dict):
        v = cs.get(k)
        return isinstance(v, int) and not isinstance(v, bool)
    return num(p.get(k)) is not None


def count(p, k):
    """How many `k` a series point counted: its exact delta (C13), or rate x dt rebuilt from the
    rounded rate where the point has no counts (approximate, see approx()); None if unknown."""
    if not known(p, k):
        return None
    cs = p.get("counts")
    return cs[k] if isinstance(cs, dict) else p[k] * dur(p)


def approx(ser, keys=COUNTER_KEYS) -> bool:
    """Some measured point of `ser` has no exact counts: a total over it is rebuilt from rates."""
    return any(not isinstance(p.get("counts"), dict) and any(known(p, k) for k in keys) for p in ser)


def total(ser, k):
    """Sum over measured points only; None when no point of `ser` measured `k` (nothing selected is
    not zero). Exact from counts (C13); points without counts add rate x dt, rounded once."""
    got = [count(p, k) for p in ser if known(p, k)]
    if not got:
        return None
    exact = sum(x for x in got if isinstance(x, int))
    rebuilt = sum(x for x in got if not isinstance(x, int))
    return exact + round(rebuilt)


def qty(d: dict, k: str) -> str:
    """A summary's total for a verdict: "N", "about N" where rebuilt from rates, or "an unknown
    number of" where nothing measured it."""
    v = d.get(k)
    if v is None:
        return "an unknown number of"
    return f"about {v}" if d.get("approx") else f"{v}"


def covered(ser) -> float:
    """Seconds of the window whose client counters were actually measured: the length of the union
    of the measured (known()) points' wall intervals (span_of), each overlap counted once (finding
    6, round 15; finding 11, round 16). Wall lengths only: a point's monotonic dt is never mixed in
    (subtracting a wall overlap from a monotonic length is no union). known() points carry no wall
    step over their interval (C33), so the two agree there within STEP_POINT_S. The measured
    monotonic length of the same points, overlaps not merged, is counted_dt() and kept apart."""
    tot, hi = 0.0, None
    for lo, h in sorted(span_of(p) for p in ser if known(p) and placed(p)):
        if hi is None or lo >= hi:
            tot += h - lo
            hi = h
        elif h > hi:
            tot += h - hi
            hi = h
    return shown(tot, 1)


def counted_dt(ser):
    """The summed monotonic length (dt) of the measured (known()) points of `ser`, overlaps not
    merged: the counters' own measured time, a different quantity from covered()'s wall union."""
    return secs([p for p in ser if known(p)])


ANOMALY_KEYS = ("dups", "ooo", "reordered", "dup_reordered")  # the classifier's outputs (C31)


def coverage(ser) -> dict:
    """How many deliveries of `ser` the lab's anomaly classifier did not check (contract C31: each
    point's counts.unclassified, null where its coverage is unknown). unclassified: the sum over the
    points where it is known (None when none is); unclassified_unknown_s: seconds of the points whose
    classification coverage is not known: those whose receive count is itself unknown (a counter gap,
    a clock-stepped interval, C33: what they received was never counted, let alone classified),
    counted before anything is filtered, and those that received deliveries with no unclassified
    count, including older points from before C31, whose zeros were never checked against coverage;
    anomalies_lower_bound: the anomaly totals (ANOMALY_KEYS) are only lower bounds, so no window
    with it set can conclude "none" for ordering or duplicates."""
    unk = [p for p in ser if not known(p, "recv")
           or (not known(p, "unclassified") and count(p, "recv") != 0)]
    counted = [p for p in ser if known(p, "recv")]
    n = total(counted, "unclassified")
    # a point's own flag (C31: true when its unclassified > 0) is honoured too
    flagged = any(p.get("anomalies_lower_bound") is True for p in ser)
    # unclassified_unknown_s: None (not known, never 0) when one of those points has no measured length
    return {"unclassified": n, "unclassified_unknown_s": secs(unk),
            "anomalies_lower_bound": bool(unk) or (n or 0) > 0 or flagged,
            # the points' own flags alone (C31), apart from the window's holes (C42, C44)
            "anomalies_flagged": flagged}


def note_second(secs: dict, t: float, dropped: Counter, key: str):
    """Add one ack at t to its second's [first, last, longest gap between consecutive acks, gap
    exact]; at most 3600 seconds are kept, past that `dropped[key]` counts what was not."""
    fl = secs.get(int(t))
    if fl is not None:
        if t >= fl[1]:
            fl[2] = max(fl[2], t - fl[1])
        else:  # out of time order: it splits some gap, which one is not kept
            fl[3] = False
        fl[1] = max(fl[1], t)
        fl[0] = min(fl[0], t)
    elif len(secs) < 3600:
        secs[int(t)] = [t, t, 0.0, True]
    else:
        dropped[key] += 1


def partition_silence(ack_secs: dict, t0: float, t1: float, active_s: float = 5.0) -> dict | None:
    """The longest time one partition went without a publish acknowledgement inside [t0, t1].

    ack_secs: partition -> {ledger: {second: [first, last, gap, exact]}}: the first and last ack of
    each second and the longest time between two consecutive acks inside it. `exact` is False where
    an ack arrived out of time order (the kept gap is then only an upper bound) or the record has no
    gap (older records: [first, last], any gap up to last - first).

    Eligibility: a partition is judged only from its first ack in the window, or from t0 when it was
    acknowledged within active_s before t0; with no such recent ack the time before its first ack in
    the window is not judged (nothing shows anything was being sent to it). A gap is clipped to the
    window; one still open at t1 is "ongoing". Sends are not recorded per partition, so a gap says no
    ack arrived, not that a send waited. None when no partition qualifies.

    s: the longest gap established (a lower bound); s_max: the longest it can be (equal to s when
    every candidate is exact); exact: s == s_max. Gaps are compared unrounded; only the result is
    rounded.

    Silence is a partition's, across every ledger: per-ledger spans of one partition that overlap
    (an ack on one ledger inside another ledger's second) can never give an exact partition-wide
    gap, since the other ledger's acks may split it. A span's own gap is exact for the partition
    only where no other span of that partition overlaps it; otherwise it is only an upper bound.
    The run keeps a partition-wide record (Run.part_secs, one "ledger" holding every ack of the
    partition) so its seconds are exact; older records with only per-ledger seconds are judged
    with these bounds."""
    best, upper, leads = None, None, []
    for part, per in ack_secs.items():
        spans = sorted(fl for secs in per.values() for fl in secs.values() if fl[0] <= t1)

        def overlapped(fl, spans=spans):
            """Another span of this partition (another ledger's second) reaching inside this one."""
            return any(o is not fl and o[0] < fl[1] and o[1] > fl[0] for o in spans)
        inside = [fl for fl in spans if fl[1] >= t0]
        before = [fl for fl in spans if fl[1] < t0]
        recent = bool(before) and max(fl[1] for fl in before) >= t0 - active_s
        if not inside and not recent:
            continue
        if not recent and inside[0][0] > t0:
            leads.append(int(part))
        last = t0 if recent else None
        for fl in inside + [None]:
            if last is not None:
                end = t1 if fl is None else min(fl[0], t1)
                g = end - last
                if g > 0 and (best is None or g > best["raw"]):
                    best = {"raw": g, "partition": int(part), "from": last, "to": end, "ongoing": fl is None}
            if fl is None:
                break
            lo, hi = max(fl[0], t0), min(fl[1], t1)
            exact_in = len(fl) >= 4 and fl[3] is True
            g_hi = num(fl[2]) if len(fl) >= 3 and num(fl[2]) is not None else fl[1] - fl[0]
            g_hi = min(g_hi, max(0.0, hi - lo)) if hi > lo else 0.0
            if exact_in and lo == fl[0] and hi == fl[1] and not overlapped(fl):
                # a whole second inside the window, no other ledger's acks inside it: its gap is exact
                if g_hi > 0 and (best is None or g_hi > best["raw"]):
                    best = {"raw": g_hi, "partition": int(part), "from": None, "to": None, "ongoing": False}
            elif g_hi > 0:  # out of order, unknown or clipped by an edge: at most this long
                upper = g_hi if upper is None else max(upper, g_hi)
            last = hi if last is None else max(last, hi)
    if best is None and upper is None:
        return None
    s_low = best["raw"] if best else 0.0
    s_max = max(s_low, upper or 0.0)
    exact = s_max <= s_low
    # C52c: inexact, s is a lower bound (floored) and s_max an upper bound (ceiled): rounded outward,
    # never nearest (audit round 17, finding 7); an exact gap is a measurement, shown
    out = {"s": shown(s_low, 1) if exact else floor_t(s_low), "s_max": shown(s_max, 1) if exact else ceil_t(s_max),
           "exact": exact,
           "partition": best["partition"] if best else None, "from": best["from"] if best else None,
           "to": best["to"] if best else None, "ongoing": bool(best and best["ongoing"]),
           "lead_not_judged": sorted(leads),
           "rule": f"from each partition's ack times; judged from t0 only for a partition acknowledged within "
                   f"{active_s:.0f} s before the window, else from its first ack in it"}
    return out


# Consecutive counter intervals touch when the next starts no more than this after the previous
# ended (C33: the lab gives each point its t_from, the previous point's t_to, so they touch exactly;
# an older point's start is rebuilt as t - dt, which differs by the lab's scheduling jitter). This is
# adjacency only, for joining stall segments and drawing (round 15, finding 6): it is never evidence
# of coverage. counter_gaps counts every positive uncovered stretch, however short, as a hole.
TOUCH_S = 0.25


def touches(prev, p) -> bool:
    """Interval p starts where interval prev ended (within TOUCH_S): adjacent for stall joining and
    drawing. Not coverage: a stretch shorter than TOUCH_S between them is still a hole (counter_gaps)."""
    return (prev is not None and placed(p) and placed(prev)
            and abs(span_of(p)[0] - span_of(prev)[1]) <= TOUCH_S)


def counter_gaps(ser) -> list:
    """[from, to] of each stretch between the intervals of `ser` that no interval covers, from the
    union of their wall intervals (C44 extended, round 15): every positive uncovered stretch is one,
    however short (no touching tolerance), and an overlap covers only what it overlaps (it never
    cancels a hole elsewhere). Sorted by start. Next to a point of `ser` whose interval is not known
    (unplaced), the stretch between it and its neighbour in `ser` is added as before, with its
    unknown end None: a hole of a length not known (gap_seconds None)."""
    spans = sorted(span_of(p) for p in ser if placed(p))
    out, hi = [], None
    for lo, h in spans:
        if hi is not None and lo > hi:
            out.append([hi, lo])
        hi = h if hi is None else max(hi, h)
    return out + [[span_of(a)[1], span_of(b)[0]] for a, b in zip(ser, ser[1:]) if not (placed(a) and placed(b))]


def gap_seconds(gaps):
    """The summed wall length of counter_gaps(); None (not known, never estimated) when one of them
    has an end that is not known."""
    if any(a is None or b is None for a, b in gaps):
        return None
    return shown(sum(b - a for a, b in gaps), 1)


def edge_gaps(ser, t0, t1) -> list:
    """[from, to] of the stretches of the window [t0, t1] (C44) before its first and after its last
    counter interval wholly inside it (`ser`, series_window: placed points only), that no counted
    interval covers: the parts of intervals straddling an end (series_edges) are among them, since
    their counts are attributed to neither side. The whole window when `ser` is empty; nothing for
    an empty window (t1 <= t0). Exact, with no touching tolerance: the window's ends are the run's
    marks, not a neighbouring interval's."""
    if not t1 > t0:
        return []
    if not ser:
        return [[float(t0), t1]]
    lo, hi = min(span_of(p)[0] for p in ser), max(span_of(p)[1] for p in ser)
    return [g for g in ([float(t0), lo], [hi, t1]) if g[1] > g[0]]


def stall_runs(ser, k, busy) -> dict | None:
    """The stalls of counter `k` over `ser` (contracts C30, C36, C40): runs of consecutive, touching
    measured intervals where `k` counted nothing while there was work for it. None only for an empty
    `ser`: when every interval's counter is unknown, `s` is null and `counter_unknown_s` is their
    sum (C36b), never a zero stall.

    Two kinds of evidence gap end a counted run, and neither is ever "no stall" (unknown is not zero):
    - unknown work: `k` counted nothing and busy(p), tri-state (True work pending, False none, None
      not known), is None; its seconds are `unknown_s`;
    - unknown counter: an interval whose `k` is not known (a counter gap, a clock step, C33, a
      missing count, no measured length) or uncounted time between two intervals (counter_gaps: no
      point covers it); its seconds are `counter_unknown_s` (an interval's monotonic dt; a stretch
      no point covers has no monotonic length, so its wall length is used). An interval with no
      measured dt adds to `unknown_len_n` and makes `counter_unknown_s` None (not known): its
      length is never taken to be the nominal second.
    Either may hide a longer stall (the gap may join two stalls, or extend one), so with any of them
    and a stall established, `lower_bound` is True (the longest stall is at least `s`); with some and
    no stall established, `s` is None (not known), never 0.0.

    A counted run is a stall segment, not an established separate stall (C40): two segments with
    only evidence gaps between them may be one stall that went on through the gap. Only a settling
    interval (`k` counted something, or busy(p) is False: measured progress or measured absence of
    pending work) separates them, or establishes that a stall ended.

    s / from / to: the longest established segment (wall times of its first interval's start and its
    last interval's end; 0.0 and None when there was none, and no gap). ended (C40): True only when
    a settling interval follows it; None when only evidence gaps (and segments joined to it only by
    gaps) follow it; False when it reaches the last interval of `ser` (ongoing True). ongoing: that
    same segment reaches the last interval (True), it ended (False), or not known (None: only gaps,
    or gaps and other segments, follow it, so it may go on). tail_s / tail_from / tail_to: the
    segment still running at the last interval, 0.0 and None when none was; tail_s None when the last
    interval, or the stretch before it, is an evidence gap. tail_lower_bound (C36b): the tail is
    counted (tail_s > 0) and an evidence gap lies directly before it (nothing settled in between), so
    it may have begun earlier: tail_s is then only "at least", and no comparison of its length with
    the longest one's is supported. tail_separate (C40): True only when a settling interval lies
    between the longest segment and a distinct tail (they are two stalls); None when only evidence
    gaps separate them (whether it is one stall that continued is not known); False when there is no
    distinct tail. Of two segments equally long the later is the longest, so a tail as long as any
    other is reported as the ongoing longest one. Seconds are measured (logic.shown: a nonzero length
    never prints as 0).

    A `ser` where no interval counted `k` is all evidence gap: s None, counter_unknown_s their
    seconds (never 0). None only for an empty `ser` (nothing selected is not a zero stall)."""
    if not ser:
        return None
    stalls, cur, prev = [], None, None
    unknown_s = counter_unknown_s = 0.0
    unknown_len_n, gap_seen = 0, False
    chain = 0  # bumped by every settling interval: segments of one chain are joined only by gaps
    trail_gap = False  # everything since the last interval that settled the question is an evidence gap

    def gap():
        nonlocal cur, trail_gap, gap_seen
        cur, trail_gap, gap_seen = None, True, True
    for p in ser:
        dt = dur(p)
        if prev is not None and not touches(prev, p):  # time no interval counted
            lo, hi = span_of(p)[0], span_of(prev)[1]
            if lo is not None and hi is not None:
                counter_unknown_s += max(0.0, lo - hi)  # overlapping intervals leave no hole
            elif known(p, k):  # the stretch before it has no known length (an unplaced point
                unknown_len_n += 1  # itself adds to unknown_len_n below: it is never known())
            gap()
        prev = p
        if not known(p, k):  # known() needs a measured length: this one may have none
            if dt is None:
                unknown_len_n += 1
            else:
                counter_unknown_s += dt
            gap()
            continue
        work = None if count(p, k) > 0 else busy(p)
        if count(p, k) > 0 or work is False:  # measured progress, or measured absence of work
            cur, trail_gap = None, False
            chain += 1
        elif work is None:  # nothing counted, work unknown
            unknown_s += dt
            gap()
        else:  # nothing counted while work was pending: a stall segment
            if cur is not None:
                cur["to"], cur["s"] = span_of(p)[1], cur["s"] + dt
            else:  # it begins here; directly after an evidence gap it may have begun earlier
                cur = {"from": span_of(p)[0], "to": span_of(p)[1], "s": dt, "gap_before": trail_gap,
                       "chain": chain}
                stalls.append(cur)
            trail_gap = False
    tail = cur if cur is not None and not trail_gap else None
    best = None
    for x in stalls:
        if best is None or x["s"] >= best["s"]:
            best = x
    gaps = gap_seen and (unknown_s + counter_unknown_s > 0 or unknown_len_n > 0)
    if best is None and gaps:
        s_val, ongoing, ended = None, None, None
    else:
        # C52c: a stall with evidence gaps is a lower bound: floored, never nearest-rounded (audit
        # round 17, finding 7: a 4.36 s segment before unknown work is "at least 4.3", never 4.4)
        s_val = (floor_t(best["s"]) if gaps else shown(best["s"], 1)) if best else 0.0
        if best is None:
            ongoing, ended = False, None
        elif best is tail:
            ongoing, ended = True, False
        elif chain > best["chain"]:  # a settling interval came after it
            ongoing, ended = False, True
        else:  # only gaps, or gaps and segments joined to it by gaps, follow it
            ongoing, ended = None, None
    distinct = tail is not None and best is not None and tail is not best
    separate = (True if tail["chain"] > best["chain"] else None) if distinct else False
    return {"s": s_val, "from": best["from"] if best else None,
            "to": best["to"] if best else None, "ongoing": ongoing, "ended": ended,
            "tail_s": None if trail_gap else (floor_t(tail["s"]) if tail["gap_before"] else shown(tail["s"], 1))
            if tail else 0.0,
            "tail_from": tail["from"] if tail else None, "tail_to": tail["to"] if tail else None,
            "tail_lower_bound": bool(tail and tail["gap_before"] and not trail_gap),
            "tail_separate": separate,
            "lower_bound": best is not None and gaps, "unknown_s": shown(unknown_s, 1),
            "counter_unknown_s": None if unknown_len_n else shown(counter_unknown_s, 1),
            "unknown_len_n": unknown_len_n}


def longest_gap(ser, k, busy) -> tuple:
    """(longest stall of `k`, whether that same stall reaches the last counted interval): see
    stall_runs. (None, None) for an empty `ser`; (None, …) when no stall could be established."""
    st = stall_runs(ser, k, busy)
    return (None, None) if st is None else (st["s"], st["ongoing"])


def flowing(series, t_from, n=5) -> bool:
    """Acks counted in each of the last n intervals, all wholly after t_from and each touching the
    next (no uncounted time between them): n seconds of acks flowing, not n scattered seconds."""
    tail = [p for p in series if placed(p) and span_of(p)[0] >= t_from][-n:]
    return (len(tail) == n and all((count(p, "acked") or 0) > 0 for p in tail)
            and all(touches(a, b) for a, b in zip(tail, tail[1:])))


def backlog_readings(series, t0, t1) -> tuple[list, int]:
    """The distinct backlog observations of `series` inside the window (contract C28), oldest
    first, and how many points carried a backlog without its observation times. A series point
    repeats the latest admin generation's total every second; its own `t` is when the lab measured
    its counters (published_at, when it was published, can be later), and neither is when the
    partitions' stats were read. An observation counts only when both
    backlog_from and backlog_to (the oldest and newest stats_read_at of the partitions it sums) lie
    inside the window (closed at its start where the window is: within), and once per backlog_gen
    however often it was republished. A point with a backlog but no backlog_to or backlog_gen (an
    older record) has no known observation time: it is counted in `undated`, never placed."""
    seen, out, undated = set(), [], 0
    for p in series:
        if p.get("backlog") is None:
            continue
        lo, hi, gen = num(p.get("backlog_from")), num(p.get("backlog_to")), p.get("backlog_gen")
        if lo is None or hi is None or gen is None or isinstance(gen, bool) or lo > hi:
            if within(p.get("t"), t0, t1):
                undated += 1
            continue
        if gen in seen or not (within(lo, t0, t1) and within(hi, t0, t1)):
            continue
        seen.add(gen)
        out.append(p)
    out.sort(key=lambda p: (p["backlog_to"], p["backlog_from"]))
    return out, undated


def precision_of(points) -> bool | None:
    """Whether backlog values of series points are exact (contract C27, each point's own
    `backlog_precise`): True only when every point says True; False when any says False (an
    estimate by the broker); None when there are none or any one's precision is unknown."""
    flags = [p.get("backlog_precise") for p in points]
    if not flags:
        return None
    if any(f is False for f in flags):
        return False
    return True if all(f is True for f in flags) else None


def backlog_qty(v, precise) -> str:
    """A backlog figure for a verdict: exact only when its points were precise (C27)."""
    if v is None:
        return "not known"
    if precise is True:
        return f"{v}"
    if precise is False:
        return f"about {v}, estimated by the broker"
    return f"{v} (precision unknown)"


def pending(p) -> bool | None:
    """Work for the publish path at a series point: sends in flight, or an error counted. True when
    either shows it; False only when both were read and show none; None (not known) otherwise."""
    inflight, errors = num(p.get("inflight")), count(p, "errors")
    if (inflight or 0) > 0 or (errors or 0) > 0:
        return True
    return None if inflight is None or errors is None else False


def in_flight(p) -> bool | None:
    """Sends in flight at a series point: True / False where read, None where not known."""
    v = num(p.get("inflight"))
    return None if v is None else v > 0


def unconsumed(p) -> bool | None:
    """Work for the consume path at a series point: messages acknowledged and not yet received.
    None where not known (the lab's delivery ledger past its accounting limit publishes null)."""
    v = num(p.get("unconsumed"))
    return None if v is None else v > 0


# ---- experiments ----------------------------------------------------------------------------

@dataclass
class Spec:
    id: str
    title: str
    question: str
    target: str
    fault: str
    choose: Callable  # (reading, params) -> (target or None, [checks])
    inject: Callable  # (target, params) -> action
    restore: Callable  # (target) -> action
    recovered: Callable  # (sample, target) -> [checks]
    judge: Callable  # (Measure) -> (outcome, text, [measurements])
    observe_s: int
    done: Callable = lambda m: None  # (Measure) -> why observation can end now, or None
    baseline_s: int = 15
    after_s: int = 10
    recover_s: int = 120
    workload: bool = False  # a workload change rather than a fault
    reconcile_first: bool = False  # restoring restarts the workload epoch: reconcile before it
    probe: bool = False  # ask the target broker directly what it owns, during and after
    settle_s: float = 0  # workload changes: seconds after clients reconnect before "during"
    params: dict = field(default_factory=dict)  # name -> (low, high, default)
    min_acks: int = 0  # baseline and after windows run on (up to EXTEND_S more) until this many acks
    ends_itself: bool = False  # the ops helper ends the fault on its own timer, before the restore
    read_back: bool = True  # a fault the ops helper reads back: its effect is judged only where verified
    part_readings: tuple = ()  # per-partition readings the start needs beyond ownership ("backlog")

    def __post_init__(self):
        if self.workload:
            self.read_back = False

    def public(self) -> dict:
        return {"id": self.id, "title": self.title, "question": self.question, "target": self.target,
                "fault": self.fault, "baseline_s": self.baseline_s, "observe_s": self.observe_s,
                "kind": "workload" if self.workload else "fault",
                "params": {k: {"min": lo, "max": hi, "default": d} for k, (lo, hi, d) in self.params.items()}}


def by_base(d) -> dict:
    """A reading's map keyed by label, keyed by node name (contract C14); a name two labels share
    is ambiguous and left out."""
    if not isinstance(d, dict):
        return {}
    seen = Counter(base_name(k) for k in d)
    return {base_name(k): v for k, v in d.items() if seen[base_name(k)] == 1}


def busiest_broker(r):
    c = Counter(base_name(p["owner"]) for p in r.get("partitions") or [] if p.get("state") == OWNED and p.get("owner"))
    return min(c, key=lambda b: (-c[b], b)) if c else None


def catalog_ok(p: dict, now) -> bool:
    """The catalog validity gate (audit round 17, finding 4; the page's ledgerCover): a full
    reading's partition whose ledger fields were drawn from a membership listing that did not fail,
    placed every listed ledger (ledger_unresolved 0) and is no older than LEDGER_FRESH_S at `now`
    (its ledger_listed_age_s, C51). Only over such a listing is the newest ledger read the newest
    one: a failed or old listing may miss a ledger created since. A reading without these fields
    (an older lab) shows nothing current."""
    unres = p.get("ledger_unresolved")
    return (not p.get("ledger_listing_error") and isinstance(unres, int) and not isinstance(unres, bool)
            and unres == 0 and field_fresh(p, "ledger_listed_at", now, LEDGER_FRESH_S))


def part_catalog_ok(p, t) -> bool:
    """catalog_ok of a compact partition at its reading's time t (an older record without the
    columns: not established)."""
    unres = col(p, P_LIST_UNRES)
    return (not col(p, P_LIST_ERR) and isinstance(unres, int) and not isinstance(unres, bool) and unres == 0
            and len(p) > P_LIST_AGE and part_fresh(p, P_LIST_AGE, P_LIST_AT, t, LEDGER_FRESH_S))


def ledger_ok(p: dict, now) -> bool:
    """A full reading's partition whose newest ledger was read OPEN, with its ensemble, without
    error, by a read whose start and completion are both known and that completed no more than
    LEDGER_FRESH_S before `now`, over a catalog listing that is current and complete (catalog_ok):
    the only kind that shows an open ensemble."""
    start, done = num(p.get("ledger_read_started")), num(p.get("ledger_read_at"))
    return (p.get("ledger") is not None and p.get("ensemble") is not None and p.get("ledger_state") == "OPEN"
            and not p.get("ledger_error") and start is not None and done is not None and start <= done
            and field_fresh(p, "ledger_read_at", now, LEDGER_FRESH_S) and catalog_ok(p, now))


def lock_ok(p: dict, r: dict) -> bool:
    """A full reading's partition whose owner is known at the reading by the ownership-evidence
    policy (owner_evidence, C26): owned, the owner's claim, the ZooKeeper dump showing it holding
    the lock and the bundle mapping all read fresh and without error."""
    return locked(compact_part(p, r["t"]), r)


def backlog_ok(p: dict, now) -> bool:
    """A full reading's partition whose backlog was read, without error, fresh."""
    return (num(p.get("backlog")) is not None and not p.get("stats_error")
            and field_fresh(p, "stats_read_at", now, STATS_FRESH_S))


def inventory_ok(r) -> bool:
    """The reading's partition inventory (the lab's latest partition-count read) succeeded and the
    reading holds that many partitions: otherwise "every partition" ranges over an unknown set."""
    inv = r.get("inventory")
    return (isinstance(inv, dict) and inv.get("partitions_known") is True and isinstance(inv.get("count"), int)
            and not isinstance(inv.get("count"), bool) and inv["count"] == len(r.get("partitions") or [])
            and inv["count"] > 0)


def busiest_bookie(r):
    c = Counter(base_name(b) for p in r.get("partitions") or [] if p.get("state") == OWNED and ledger_ok(p, r["t"])
                for b in p["ensemble"])
    return min(c, key=lambda b: (-c[b], b)) if c else None


def node_identity(r, what: str, b) -> tuple[int | None, str]:
    """(the compose number of node `b`, '') when its name is exactly <what>-N and the lab bound its
    address to that compose container (contract C9: <what>_identity[b].resolved, from DNS and the
    container's inspected addresses, its container named for the same N); else (None, why not, in
    the lab's own words where it gave them). For brokers broker_resolved alone, a DNS-name mirror,
    is not enough: without broker_identity the binding is not known. Bookies are bound the same
    way, from the reading's bookie_identity: a bookie target without it is not bound to a
    container, so its fault could land on a replaced one (C16)."""
    n = node_number(what, b)
    if n is None:
        return None, f"{b!r} is not a compose {what} name ({what}-N): its address names no container"
    got = by_base(r.get(f"{what}_identity")).get(b)
    if not isinstance(got, dict):
        return None, (f"whether {b}'s address is its compose container is not known (the lab's reading has no "
                      "Docker identity for it)")
    why = str(got.get("why") or "").strip()
    if got.get("resolved") is not True:
        return None, (f"{b}'s address is not bound to its compose container: {why}" if why else
                      f"{b}'s address is not bound to its compose container (no reason given)")
    cont = got.get("container")
    if not isinstance(cont, str) or not re.search(rf"-{what}-{n}(-1)?$", cont, re.ASCII):
        return None, f"{b}'s address was bound to container {cont!r}, not a compose container for {what}-{n}"
    cid = got.get("container_id")
    if not isinstance(cid, str) or not cid:
        return None, f"{b}'s container {cont} was bound without a container id"
    return n, ""


def broker_identity(r, b) -> tuple[int | None, str]:
    return node_identity(r, "broker", b)


def choose_broker(r, params, need_bundles=False, need_ledgers=False):
    b = busiest_broker(r)
    if not b:
        return None, [check("a broker owns partitions", False, "no partition is owned by an answering broker")]
    parts = sorted(p["n"] for p in r["partitions"] if p.get("state") == OWNED and base_name(p.get("owner")) == b)
    n, why = broker_identity(r, b)
    down = {base_name(x) for x in r.get("down") or []}
    others = [base_name(x) for x in r.get("brokers") or [] if base_name(x) != b and base_name(x) not in down]
    reg = by_base((r.get("zk") or {}).get("regs")).get(b)
    checks = [check("target: the busiest broker owns partitions", n is not None,
                    f"{b} owns partitions {parts}" + (f"; not targeted: {why}" if why else ""),
                    "a broker named broker-N, its address resolved to that compose container, owning a partition"),
              check("another broker is registered and answering", bool(others), others or "none")]
    if need_bundles:
        dump = field_fresh(r.get("zk") or {}, "regs_at", r["t"], LOCK_FRESH_S)
        checks.append(check("its ownership znodes are readable in ZooKeeper", dump and bool(reg and reg.get("bundles")),
                            ((reg or {}).get("bundles") or "not read") if dump else "no fresh ZooKeeper dump",
                            "the broker's session holds bundle znodes in a fresh ZooKeeper dump"))
    by_n = {p["n"]: p for p in r["partitions"]}
    if need_ledgers:
        unread = [x for x in parts if not ledger_ok(by_n[x], r["t"])]
        checks.append(check("the open ledger of every partition it owns read", not unread,
                            f"not read OPEN, fresh and without error for partitions {unread}" if unread else "all read",
                            "otherwise a newer ledger after the fault cannot be told from the one before it"))
    ident = by_base(r.get("broker_identity")).get(b)
    ident = ident if isinstance(ident, dict) else {}
    label = next((x for x in r.get("brokers") or [] if base_name(x) == b), b)
    t = {"what": "broker", "n": n, "name": b, "label": label, "id": by_base(r.get("broker_ids")).get(b),
         "partitions": parts,
         "container": ident.get("container"), "container_id": ident.get("container_id"),
         "bundles": sorted((reg or {}).get("bundles") or []),
         "part_bundles": sorted({p.get("bundle") for p in r["partitions"] if p["n"] in parts and p.get("bundle")}),
         # the ledger each wrote before the fault: only from a fresh, error-free read of an OPEN ledger
         "ledgers": {x: by_n[x].get("ledger") if ledger_ok(by_n[x], r["t"]) else None for x in parts}}
    return (t if all(c["ok"] for c in checks) else None), checks


def bookie_now(f: dict, now, srcs: dict) -> tuple:
    """(registered, reachable) of one bookie's facts in a full reading (C18): each a value only from
    an error-free read of its own generation, no older than its source's limit at the reading;
    else None."""
    reg, rw_at, rw_err, reach, port_at, port_err, rw_age, port_age = bookie_fact(f, now)
    lim_r = num((srcs.get("bookie registry") or {}).get("stale_after"))
    lim_p = num((srcs.get("bookie ports") or {}).get("stale_after"))
    # each fact aged by its own monotonic age where the reading gives it (C51, bookie_fact)
    return (reg if age_ok(rw_at, now, lim_r, rw_age) else None,
            reach if age_ok(port_at, now, lim_p, port_age) else None)


def bound_quorum(r, parts) -> tuple:
    """(quorum, why not) of the target bookie's own write path: the reading's last ledger-metadata
    quorum (E, Qw, Qa) only where its ledger is the newest OPEN ledger, read fresh and without
    error, of one of `parts` (the target's partitions: an ensemble holding it), and its read is
    dated no later than the reading. E, Qw and Qa never change for a ledger, so that read binds them;
    a quorum of any other ledger says nothing of this bookie's write path. The result names the
    ledger and partitions it describes, and which of the target's partitions' quorums were not read."""
    by_n = {p["n"]: p for p in r.get("partitions") or []}
    # each partition's own newest-ledger quorum (the observer reads it per partition), where present:
    # every target partition whose own read binds it, and any disagreement between them, is said
    def good(q):
        return isinstance(q, dict) and all(isinstance(q.get(k), int) and not isinstance(q.get(k), bool)
                                           and q[k] > 0 for k in ("E", "Qw", "Qa"))
    own = {}
    for n in parts:
        p = by_n.get(n) or {}
        pq = p.get("quorum")
        at = num((pq or {}).get("read_at"))
        if (good(pq) and not pq.get("error") and pq.get("ledger") == p.get("ledger") and ledger_ok(p, r["t"])
                and at is not None and at <= r["t"]):
            own[n] = pq
    if own:
        kinds = {(q["E"], q["Qw"], q["Qa"]) for q in own.values()}
        if len(kinds) > 1:
            return None, ("the target's partitions' open ledgers have different quorums: " +
                          "; ".join(f"partition {n}: E={q['E']}, Qw={q['Qw']}, Qa={q['Qa']}" for n, q in sorted(own.items())))
        (E, Qw, Qa), first = kinds.pop(), own[min(own)]
        return ({"ledger": first.get("ledger"), "E": E, "Qw": Qw, "Qa": Qa,
                 "read_at": max(num(q["read_at"]) for q in own.values()), "partitions": sorted(own),
                 "ledgers": {n: q.get("ledger") for n, q in sorted(own.items())},
                 "not_read": sorted(set(parts) - set(own))}, "")
    q = r.get("quorum")
    if not good(q):
        return None, "no write and ack quorum read from ledger metadata"
    mine = sorted(n for n in parts if by_n.get(n, {}).get("ledger") == q.get("ledger") and ledger_ok(by_n[n], r["t"]))
    at = num(q.get("read_at"))
    if not mine:
        return None, (f"the quorum read is of ledger {q.get('ledger')}, not the open ledger of any partition whose "
                      f"ensemble holds the target ({parts})")
    if at is None or at > r["t"]:
        return None, f"the quorum read of ledger {q.get('ledger')} is not dated before the reading"
    return ({"ledger": q.get("ledger"), "E": q["E"], "Qw": q["Qw"], "Qa": q["Qa"], "read_at": at, "partitions": mine,
             "not_read": sorted(set(parts) - set(mine))}, "")


def choose_bookie(r, params, need_quorum=False):
    k = busiest_bookie(r)
    if not k:
        return None, [check("a bookie is in an open ledger's ensemble", False, "no ensemble read",
                            "ledger metadata for the owned partitions")]
    parts = sorted(p["n"] for p in r["partitions"] if ledger_ok(p, r["t"])
                   and k in [base_name(x) for x in p["ensemble"]])
    unread = sorted(p["n"] for p in r["partitions"] if p.get("state") == OWNED and not ledger_ok(p, r["t"]))
    srcs = r.get("sources") or {}
    facts = {b: bookie_now(f, r["t"], srcs) for b, f in by_base(r.get("bookies")).items()}
    rw = sorted(b for b, (reg, _) in facts.items() if reg)
    rw_unknown = sorted(b for b, (reg, _) in facts.items() if reg is None)
    n, why = node_identity(r, "bookie", k)
    checks = [check("target: the bookie in the most open ensembles", n is not None,
                    f"{k} is in the ensembles of partitions {parts}" + (f"; not targeted: {why}" if why else ""),
                    "a bookie named bookie-N, its address bound by the lab to that compose container"),
              check("open ledger and ensemble read for every owned partition", not unread,
                    f"not read OPEN, fresh and without error for partitions {unread}" if unread else "all read",
                    "otherwise a partition whose ensemble holds the bookie could be missed"),
              check("writable bookies registered", len(rw) > 0 and k in rw,
                    {"registered": rw, "not read fresh or failed": rw_unknown},
                    "the target among them, each fact read fresh and without error (its own registry read)")]
    q, why = bound_quorum(r, parts) if need_quorum else (None, "")
    if need_quorum:
        checks.append(check("write and ack quorum of the target's own open ledger read", q is not None,
                            q or why, "ledger metadata of an open ledger whose ensemble holds the target"))
    ident = by_base(r.get("bookie_identity")).get(k)
    ident = ident if isinstance(ident, dict) else {}
    t = {"what": "bookie", "n": n, "name": k, "partitions": parts, "quorum": q, "rw_before": rw,
         # the container it must still be when the fault is applied (C16: sent as expect_id)
         "container": ident.get("container"), "container_id": ident.get("container_id")}
    return (t if all(c["ok"] for c in checks) else None), checks


def fault(kind, seconds, **extra):
    """A fault request; for a target bound to a container, the container it must still be
    (contract C16: the helper refuses with 409 if the name now names another container)."""
    def body(t, params):
        out = {"what": t["what"], "n": t["n"], "kind": kind, "seconds": seconds, **extra,
               **{k: v for k, v in params.items() if v}}
        if t.get("what") in ("broker", "bookie") and isinstance(t.get("container_id"), str) and t["container_id"]:
            out["expect_id"] = t["container_id"]
        return {"kind": "ops", "path": "/fault", "body": out}
    return body


def undo_fault(t):
    return {"kind": "ops", "path": "/restore", "body": {"what": t["what"], "n": t["n"]}}


def _join(a: str, b: str) -> str:
    return f"{a}; {b}" if a and b else a or b


UNBOUND_CLEANUP = ("cleanup not bound to an instance: left to the ops helper's own timer (the fault's watchdog)")


def bind_restore(action: dict, run) -> tuple[dict | None, str]:
    """A restore of a fault this run injected, bound to that fault's instance (contract C23): the
    helper restores only if the active fault on the label is still exactly that instance. The id is
    the one the injection's reply named, or the one a failed injection's error named. Without one
    there is no restore: (None, why). A restore by label alone would revert whatever fault holds
    the label then, which may be another one placed after this run's injection ended; this run's
    fault, if it was placed, is reverted by the ops helper's own watchdog when its timer runs out."""
    if action.get("kind") != "ops" or action.get("path") != "/restore" or not isinstance(action.get("body"), dict):
        return action, ""
    body = action["body"]
    label = fault_label(body.get("what"), body.get("n"))
    inst = (run.instances.get(label) or {}).get("instance") or run.restore_ids.get(label)
    if not isinstance(inst, str) or not inst:
        return None, (f"no restore of {label} was sent: the ops helper named no instance of the fault this run "
                      f"injected; {UNBOUND_CLEANUP}")
    return {**action, "body": {**body, "instance": inst}}, ""


def label_fault_seen(s, label) -> str:
    """What reading s showed of an active fault on `label`, for a note: never acted on."""
    if s is None or s.get("faults") is None:
        return f"whether a fault on {label} is active is not known (the ops helper's fault list was not read)"
    if label not in s["faults"]:
        return f"the ops helper's fault list read last showed no active fault on {label}"
    ob = (s.get("fault_obs") or {}).get(label) or {}
    who = f"instance {ob['instance']}" if ob.get("instance") else "instance not named"
    stale = "" if fresh(s, "faults") else " (that list was not fresh)"
    return (f"the ops helper's fault list read last showed an active fault on {label} ({who}){stale}; whether it is "
            "the one this run injected is not known, and it was left alone")


def read_after(s, since, *sources) -> dict:
    """A check that each of `sources` was read in sample s after `since` (the restore's answer):
    recovery is shown only by readings taken after it, never by one already under way before."""
    when = {n: obs_at(s, n) for n in sources}
    ok = None if any(v is None for v in when.values()) else all(v > since for v in when.values())
    return check("readings taken after the restore", ok,
                 {n: "not known" if v is None else f"{v - since:+.1f} s" for n, v in when.items()},
                 "each source's read completed after the restore was answered")


def clients_back(s, since) -> dict:
    """Every client seen connected on a fresh, error-free observation made after the restore (C12):
    a connection observed before it, or not lately, says nothing of the recovery."""
    conn = s.get("conn")
    if conn is None:  # an older record: no per-client observation times
        return check("clients connected, observed after the restore", None, "connection times not recorded")
    said = {}
    for name, ok, at, *_ in conn:  # [name, connected, conn_read_at, its age (C51; not in older records)]
        said[name] = ("not observed fresh" if ok is None else "connected" if ok else "not connected") + (
            "" if at is None else f", observed {at - since:+.1f} s from the restore")
    if not conn:
        return check("clients connected, observed after the restore", False, "no clients")
    if any(x[1] is False for x in conn):
        ok = False
    elif all(x[1] is True and within(x[2], since) for x in conn):
        ok = True
    else:
        ok = None
    return check("clients connected, observed after the restore", ok, said,
                 f"each client's connection observed, without error, after the restore and in the last "
                 f"{CONN_FRESH_S:.0f} s")


def broker_back(s, t, since, zk_reg=False) -> list:
    st = parts_of(s)
    out = [read_after(s, since, "admin", *(("zookeeper",) if zk_reg else ())),
           check(f"{t['name']} registered", t["name"] in s["brokers"], s["brokers"]),
           check(f"{t['name']} answering", t["name"] not in s["down"], s["down"] or "none silent"),
           check("every partition owned, its lock held by the owner (fresh ZooKeeper dump), both read after the restore",
                 bool(st) and all(locked(p, s, since) for p in st.values()),
                 {str(n): lock_said(p, s) + ("" if locked(p, s, since) or not locked(p, s) else
                                             ", but the claim or the lock was read before the restore")
                  for n, p in st.items()}),
           check("admin readings fresh", fresh(s, "admin"), s["stale"] + s.get("failing", []) + s.get("admin_errors", [])
                 or "fresh"),
           clients_back(s, since)]
    if zk_reg:
        ok = regs_fresh(s) and within(s["zk"].get("regs_at"), since)
        out.append(check(f"{t['name']} registered in ZooKeeper again",
                         t["name"] in s["zk"]["regs"] if ok else None,
                         sorted(s["zk"]["regs"]) if ok else "no fresh ZooKeeper dump read after the restore"))
    return out


def bookie_back(s, t, since) -> list:
    """The target bookie back, from its own facts (contract C18): registered writable and its data
    port answering, each only from an error-free read of its own source's generation completed
    after the restore and fresh at the reading. A fact copied from an older read, or read with an
    error, shows nothing."""
    f = (s.get("bk") or {}).get(t["name"])
    if f is None:
        why = "no fact for it" if "bk" in s else "facts not recorded with their read times"
        reg = port = (None, why)
    else:
        lim = s.get("max_age") or {}
        # its kept ages (C51) where the record has them; an older record by the wall difference
        reg = fact_said(f[0], f[1], f[2], since, s["t"], lim.get("bookie registry"), f[6] if len(f) > 6 else MISSING)
        port = fact_said(f[3], f[4], f[5], since, s["t"], lim.get("bookie ports"), f[7] if len(f) > 7 else MISSING)
    if not fresh(s, "bookie registry"):
        reg = (None, "bookie registry source stale or failing")
    if not fresh(s, "bookie ports"):
        port = (None, "bookie ports source stale or failing")
    return [read_after(s, since, "bookie registry", "bookie ports"),
            check(f"{t['name']} registered writable", reg[0], reg[1],
                  "its own registry fact, read without error after the restore"),
            check(f"{t['name']} data port answering", port[0], port[1],
                  "its own port fact, read without error after the restore"),
            clients_back(s, since)]


def zk_back(s, t, since) -> list:
    """The quorum, and every member serving, by each member's own evidence (C12): fresh at the
    reading and observed after the restore."""
    z, ok = s["zk"], fresh(s, "zookeeper")
    mem = z.get("mem")
    if mem is None:  # an older record: no per-member read times
        serving, said, quorum = None, "member read times not recorded", None
    else:
        said = {str(x[0]): ("serving" if x[1] is True else "not serving" if x[1] is False else "not read fresh") +
                ("" if x[2] is None else f", observed {x[2] - since:+.1f} s from the restore") for x in mem}
        serving = (False if any(x[1] is False and within(x[2], since) for x in mem) else
                   True if mem and all(x[1] is True and within(x[2], since) for x in mem) else None)
        if not mem:
            serving = False
        quorum = quorum_seen(mem, since)[0]
    return [read_after(s, since, "zookeeper"),
            check("ZooKeeper has a quorum", quorum if ok else None, said if ok else "not read fresh",
                  "a member observed after the restore answering as leader, or a majority serving"),
            check("every ZooKeeper member serving, each read after the restore", serving if ok else None,
                  said if ok else "not read fresh",
                  "each member's own read fresh, without error, completed after the restore, saying it serves")]


def workload_back(s, t, since) -> list:
    want = t["workload_before"]
    return [check("workload restored", all(s["workload"].get(k) == v for k, v in want.items()),
                  {k: s["workload"].get(k) for k in want}, str(want)),
            clients_back(s, since)]


def scale_back(s, t, since) -> list:
    return [read_after(s, since, "admin"),
            check("admin readings fresh", fresh(s, "admin"), s["stale"] + s.get("failing", []) + s.get("admin_errors", [])
                 or "fresh"),
            check("broker count back", len(s["brokers"]) == t["count"], s["brokers"]),
            check("no silent broker", not s["down"], s["down"] or "none"),
            check("every partition owned, its lock held by the owner (fresh ZooKeeper dump), both read after the restore",
                  bool(s["parts"]) and all(locked(p, s, since) for p in s["parts"]),
                  {str(p[0]): lock_said(p, s) for p in s["parts"]})]


def same_instance(pin: dict, o) -> bool:
    """A listed fault is the run's instance of it (contract C15): both carry the ops helper's
    immutable instance id and it is the same. A missing id on either side joins nothing: two
    observations are never spliced on a label, a start time or an incarnation alone."""
    if not isinstance(o, dict) or not isinstance(pin, dict):
        return False
    return pin.get("instance") is not None and o.get("instance") == pin["instance"]


def ended_record(history, label, instance):
    """The ops helper's history entry of this instance (its label and instance id, C15), or None.
    Without an id no entry is taken as this instance's."""
    if not isinstance(history, dict) or not isinstance(history.get("ended"), list) or instance is None:
        return None
    return next((h for h in history["ended"] if isinstance(h, dict) and h.get("label") == label
                 and fault_instance(h) == instance), None)


def history_state(history) -> str | None:
    """Whether the ops helper's fault history was read for the run: "read", why not, or None when
    it was not asked for (a run still observing)."""
    if history is None:
        return None
    if not isinstance(history, dict) or not isinstance(history.get("ended"), list) or history.get("error"):
        err = history.get("error") if isinstance(history, dict) else None
        return f"not read: {err or 'no history list'}"
    return "read"


def label_cover(lb, samples, t0, t1, ready_at, ends_itself, history, pin) -> dict:
    """One fault's coverage by the ops helper's read-backs in (t0, t1] (t1 None: still open).

    The instance is the one the injection's reply named by its immutable id (C15), else the first
    listed with an id after the helper answered. An injection reply naming the fault without an id
    leaves it unidentified: nothing is joined to it. Its read-backs and gaps come from every list
    that showed that id and from the history entry with that id.

    A read-back counts only where it both started and completed inside (t0, t1] and completed no
    later than the list that showed it: one still under way at the restore, or dated after its
    list, brackets nothing.

    Coverage is a run of consecutive read-backs that found it in place, at least two (a single
    check shows it held at one instant, never over an interval), no two further apart than
    FAULT_CHECK_FRESH_S and with no gap the helper reported between them; it starts no earlier
    than any dropped history. It ends at the first read-back that said it no longer held (ok False)
    or failed (ok None), at such a gap, and where a fresh list read after the helper answered the
    injection no longer listed this instance or listed it not active. A fault the helper ends on
    its own timer (ends_itself) is accepted as ended, not cut, only where its history entry says
    it ended "expired"; its absence alone is not."""
    f = {"instance": {"id": None, "since": None, "incarnation": None}, "verified_from": None, "verified_to": None,
         "read_backs": 0, "points": [], "rejected_future": 0, "bad": None, "ended": None, "ended_how": None,
         "dropped_before": None, "gaps": [], "max_step_s": None, "unidentified": None}
    iid = (pin or {}).get("instance") if pin else None
    since = num((pin or {}).get("since"))
    if pin and iid is None:
        f["instance"]["since"] = since
        f["unidentified"] = "the ops helper's reply to the injection gave it no instance id"
        return f
    if iid is None:
        for s in samples:
            fat, o = obs_at(s, "faults"), (s.get("fault_obs") or {}).get(lb)
            if isinstance(o, dict) and fat is not None and fat > ready_at and lb in (s.get("faults") or []):
                if o.get("instance") is None:
                    f["unidentified"] = "the ops helper listed it without an instance id"
                    return f
                iid, since = o["instance"], o.get("since")
                break
    f["instance"].update(id=iid, since=since)
    if iid is None:
        return f
    inst = {"instance": iid}
    checks, gaps, breaks, rejected = {}, {}, [], set()

    def admit(c, listed_at):
        k = (c["start"], c["ok"])
        if listed_at is not None and (c["start"] > listed_at or c["done"] > listed_at):
            rejected.add(k)  # dated after the list that showed it: not a read-back
        elif k not in rejected:
            checks.setdefault(k, c)
    for s in samples:
        fat = obs_at(s, "faults")
        o = (s.get("fault_obs") or {}).get(lb) if lb in (s.get("faults") or []) else None
        same = same_instance(inst, o)
        if same:
            if f["instance"]["incarnation"] is None and o.get("inc"):
                f["instance"]["incarnation"] = o["inc"]
            for c in o.get("checks") or []:
                admit(c, fat)
            for g in o.get("gaps") or []:
                gaps.setdefault((g.get("from"), g.get("to"), g.get("why")), g)
        if fat is None or fat <= ready_at or not fresh(s, "faults") or s.get("faults") is None \
                or not within(fat, t0, t1):
            continue
        if not same:
            breaks.append((fat, "no longer listed by the ops helper" if o is None else
                           "listed by the ops helper as another instance (another instance id, or none)"))
        elif o.get("phase") not in (None, "active"):
            breaks.append((fat, f"listed by the ops helper as {o['phase']}, not active"))
    h = ended_record(history, lb, iid)
    how = h.get("ended") if h is not None and isinstance(h.get("ended"), str) else None
    if h is not None:
        ho = fault_obs(h, None)
        for c in ho["checks"]:
            admit(c, num(history.get("read_at")))
        for g in ho["gaps"]:
            gaps.setdefault((g.get("from"), g.get("to"), g.get("why")), g)
        f["ended_how"] = how
        ended_at = num(h.get("ended_at"))
        if ended_at is not None and ended_at > t0 and (t1 is None or ended_at < t1):  # at the restore: ours
            breaks.append((ended_at, f"ended ({how or 'how not recorded'}) by the ops helper's history"))
    f["rejected_future"] = len(rejected)
    f["gaps"] = list(gaps.values())
    brk = min(breaks, key=lambda x: x[0]) if breaks else None
    brk_bad = None
    if brk is not None:
        if ends_itself and how == "expired":
            f["ended"] = brk[0]
        elif ends_itself:
            hs = history_state(history)
            why = (f"its history says it ended {how}, not on its timer" if how else
                   "the ops helper's history has no ended record of it" if hs == "read" else
                   f"the ops helper's history was {hs}" if hs else "the ops helper's history was not read")
            brk_bad = {"label": lb, "at": brk[0], "ok": None,
                       "detail": f"{brk[1]}; that it ended on its own timer is not established: {why}"}
        else:
            brk_bad = {"label": lb, "at": brk[0], "ok": False,
                       "detail": brk[1] + (f" (its history says it ended {how})" if how else "")}
    drops = [g.get("to") for g in gaps.values() if g.get("dropped")]
    floor = None if not drops else max(math.inf if x is None else x for x in drops)
    f["dropped_before"] = floor
    others = [g for g in gaps.values() if not g.get("dropped")]
    # both ends of a read-back inside the window and before any break: one spanning the restore (or a
    # break) may have seen its result after it, so it brackets nothing
    pts = sorted((c for c in checks.values() if all_within((c["start"], c["done"]), t0, t1)
                  and (brk is None or c["done"] < brk[0]) and (floor is None or c["start"] >= floor)),
                 key=lambda c: c["start"])
    seg, bad = [], None
    for c in pts:
        if c["ok"] is not True:
            bad = {"label": lb, "at": c["start"], "ok": c["ok"], "detail": c["detail"]}
            break
        if seg:
            p = seg[-1]
            g = next((g for g in others if (g.get("from") is None or g["from"] < c["start"])
                      and (g.get("to") is None or g["to"] > p["done"])), None)
            step = c["start"] - p["done"]
            if g is not None or step > FAULT_CHECK_FRESH_S:
                bad = {"label": lb, "at": p["done"] if g is not None else p["done"] + FAULT_CHECK_FRESH_S, "ok": None,
                       "detail": f"the ops helper reported a gap in its read-backs: {g['why']}" if g is not None else
                       f"no read-back for {step:.1f} s, more than {FAULT_CHECK_FRESH_S:.0f} s"}
                break
        seg.append(c)
    bad = bad or brk_bad
    end = f["ended"] if f["ended"] is not None else t1
    if bad is None and seg and end is not None and end - seg[-1]["done"] > FAULT_CHECK_FRESH_S:
        bad = {"label": lb, "at": seg[-1]["done"] + FAULT_CHECK_FRESH_S, "ok": None,
               "detail": f"no read-back in place for the last {end - seg[-1]['done']:.0f} s "
                         f"{'before it ended' if f['ended'] is not None else 'of the window'}"}
    f["bad"], f["read_backs"], f["points"] = bad, len(seg), [c["start"] for c in seg]
    if len(seg) >= 2 and seg[0]["done"] < seg[-1]["start"]:
        f["verified_from"], f["verified_to"] = seg[0]["done"], seg[-1]["start"]
        # C52c: the largest spacing is stated as an upper bound ("at most"): ceiled to a tenth
        f["max_step_s"] = ceil_t(max(b["start"] - a["done"] for a, b in zip(seg, seg[1:])))
    return f


VERIFIED_WINDOW = ("the window is [verified_from, verified_to], closed at its start: the read-back completing at "
                   "verified_from itself observed the fault in place, so evidence dated at that instant counts")


def fault_effect(samples, labels, t0, t1, ready_at, ends_itself=False, history=None, instances=None) -> dict:
    """What the ops helper's read-backs said of the run's faults between the injection (t0) and the
    restore (t1; None while the run still observes). Each fault label is judged on its own
    (label_cover); the run's verified lifetime is where every one was verified together: the
    intersection [verified_from, verified_to], never the union (one fault's read-back says nothing
    of another's).

    That interval is bracketed by read-backs: a point check never establishes exposure, and between
    two consecutive read-backs that found a fault in place it is assumed, not measured, to have
    stayed in place (`assumption` says so, with the largest spacing). Every fault-dependent judge
    uses only [verified_from, verified_to]; nothing outside it counts toward what the fault did.

    covered: such an interval exists, starting no later than FAULT_CHECK_FRESH_S after the
    injection; why: why not. bad: the first read-back, gap or listing that ended a fault's coverage.
    cut: where the "during" window ends (verified_to; the injection where nothing was verified).
    history: whether the helper's history (its ended records, read when the run evaluates) was read.
    instances: label -> {since} as the injection's reply named it."""
    out = {"labels": list(labels), "requested": [t0, t1], "verified_from": None, "verified_to": None,
           "read_backs": 0, "rejected_future": 0, "bad": None, "cut": None, "covered": False, "why": None,
           "assumption": None, "max_step_s": None, "history": history_state(history), "per_label": {}}
    if not labels:
        out["why"] = "the ops helper named no fault of this run to read back"
        return out
    if ready_at is None:
        out["why"] = "the ops helper never answered the injection"
        return out
    per = {lb: label_cover(lb, samples, t0, t1, ready_at, ends_itself, history, (instances or {}).get(lb))
           for lb in labels}
    out["per_label"] = per
    out["read_backs"] = sum(f["read_backs"] for f in per.values())
    out["rejected_future"] = sum(f["rejected_future"] for f in per.values())
    bads = [f["bad"] for f in per.values() if f["bad"]]
    out["bad"] = min(bads, key=lambda x: x["at"]) if bads else None
    never = {lb: f for lb, f in per.items() if f["verified_from"] is None}
    if never:
        def said(f):
            if f["unidentified"]:
                return f"{f['unidentified']}, so no read-back can be joined to it"
            if f["instance"]["id"] is None:
                return "never listed by the ops helper after it answered the injection"
            if f["read_backs"] == 1:
                return "only one read-back found it in place: a single check does not show it held over any interval"
            return "no read-back found it in place"
        out["why"] = ("the ops helper's read-backs did not verify " +
                      "; ".join(f"{lb}: {said(f)}" for lb, f in never.items()) +
                      (f" ({out['rejected_future']} read-backs dated after the list that showed them were not counted)"
                       if out["rejected_future"] else ""))
        out["cut"] = t0
        return out
    vf = max(f["verified_from"] for f in per.values())
    vt = min(f["verified_to"] for f in per.values())
    if vf >= vt:
        out["why"] = ("the faults were never verified in place together: " +
                      "; ".join(f"{lb} from +{f['verified_from'] - t0:.1f} to +{f['verified_to'] - t0:.1f} s"
                                for lb, f in per.items()))
        out["cut"] = t0
        return out
    out["verified_from"], out["verified_to"], out["cut"] = vf, vt, vt
    out["max_step_s"] = max(f["max_step_s"] for f in per.values())
    out["assumption"] = (f"in place at read-backs at most {out['max_step_s']:.1f} s apart; continuity between them "
                         "assumed; " + VERIFIED_WINDOW)
    if vf - t0 > FAULT_CHECK_FRESH_S:
        out["why"] = f"the faults were first verified in place together only +{vf - t0:.1f} s after the injection"
        return out
    out["covered"] = True
    return out


def hole_fields(series, ser, t0, t1) -> dict:
    """The hole fields of a window summary (C42, C44, round 15's interval union), from the run's
    series and the window's counted intervals `ser` (series_window): counter_gaps (at most 20),
    counter_gaps_n, counter_gap_s, between_gap_s, edge_gaps, edge_gap_s; clock_step_intervals and
    clock_step_unattributed_s (C33: intervals with an endpoint in the window during which the wall
    clock stepped, attributed to no window); unplaced (points measured inside it whose interval is
    not known). Measure.summary and the reassessment of saved records (reassess_order) share it."""
    gaps_in = counter_gaps(ser)
    ends = edge_gaps(ser, t0, t1)  # C44: the window's uncounted ends
    gaps_all = sorted(gaps_in + ends, key=lambda g: (g[0] is None and g[1] is None,
                                                     g[0] if g[0] is not None else g[1] or 0))
    steps = stepped_near(series, t0, t1) if t1 > t0 else []
    return {"counter_gaps": gaps_all[:20], "counter_gaps_n": len(gaps_all), "counter_gap_s": gap_seconds(gaps_all),
            "between_gap_s": gap_seconds(gaps_in), "edge_gaps": ends, "edge_gap_s": gap_seconds(ends),
            "clock_step_intervals": len(steps), "clock_step_unattributed_s": secs(steps),
            "unplaced": unplaced_in(series, t0, t1)}


class Measure:
    """What a judge may look at: the run's readings, series, latencies and events, by window.

    A judge uses only evidence from inside its window. For a fault the ops helper reads back, the
    "during" window is the fault's verified lifetime [verified_from, verified_to] (fault_effect),
    never the requested one: nothing before the first read-back of the bracketing pair, after the
    last, or seen while recovering counts toward what the fault did. For a workload change it runs
    from when the clients ran with the new settings to the restore (or the reconciliation that
    precedes it)."""

    def __init__(self, run: "Run", labels=(), history=None):
        """Build with the runner's lock held: acks and latencies are written by client callbacks."""
        self.run, self.t, self.marks, self.mono = run, run.target or {}, dict(run.marks), dict(run.mono)
        self.samples, self.series, self.events = run.samples, run.series, run.events
        self.acks = {p: dict(v) for p, v in run.acks.items()}
        self.ack_secs = {p: {lid: dict(v) for lid, v in per.items()} for p, per in run.ack_secs.items()}
        self.part_secs = {p: {k: list(v) for k, v in secs.items()} for p, secs in run.part_secs.items()}
        self.stale = {str(p): n for p, n in run.stale_acks.items() if n}
        self.stale_times = {p: list(v) for p, v in run.stale_times.items()}
        self.grace_times = {p: list(v) for p, v in run.grace_times.items()}
        self.probes = list(run.probes)
        self.dropped = dict(run.dropped)
        m = self.marks
        t0 = m.get("effect", m.get("inject"))
        self.effect = fault_effect(self.samples, labels, t0, self._stop(), m.get("inject_done"),
                                   run.spec.ends_itself, history, dict(run.instances)) \
            if t0 is not None and run.spec.read_back else None
        self.lat = {k: v.view() for k, v in run.lat.items()}
        self.lat_requested = dict(self.lat)  # the whole "during" window, as requested
        if self.effect is not None:
            self.lat["during"] = run.lat["during"].view(*self.win("during"))

    def verified(self) -> bool:
        """A fault read back in place over an interval (or a run with no fault to read back)."""
        return self.effect is None or bool(self.effect.get("covered"))

    def _end_key(self):
        return "end" if "end" in self.marks else "after_end" if "after_end" in self.marks else None

    def _stop_key(self):
        m, end = self.marks, self._end_key()
        keys = [k for k in ("reconcile", "restore") if k in m] or ([end] if end else [])
        return min(keys, key=lambda k: m[k]) if keys else None

    def _stop(self):
        """When the requested "during" window ends; None while it is still open."""
        k = self._stop_key()
        return None if k is None else self.marks[k]

    def bounds(self, name) -> tuple:
        """(start mark, end mark) of a window as requested: the names of the run's marks that bound it."""
        m, end = self.marks, self._end_key()

        def first(*keys):
            return next((k for k in keys if k in m), None)
        if name == "baseline":
            return first("baseline"), first("inject", end)
        if name == "after":
            return first("recovered", "restore_done", end), first("after_end", end)
        return first("effect", "inject", end), self._stop_key()

    def win(self, name, cut=True):
        """A window's wall-time bounds: evidence carries wall timestamps, so it is placed by them.
        "during" for a fault read back: its verified lifetime, or an empty window at the injection
        where none was verified. cut=False: the "during" window as requested (injection to restore),
        reported only as the workload's own behaviour, never as the fault's effect."""
        if name == "during" and cut and self.effect is not None:
            if self.effect.get("verified_from") is not None and self.effect.get("covered"):
                # closed at its start (D1): the read-back completing at verified_from observed the fault
                return Closed(self.effect["verified_from"]), self.effect["verified_to"]
            t0 = self.marks.get("effect", self.marks.get("inject", 0))
            return t0, t0
        k0, k1 = self.bounds(name)
        return self.marks.get(k0, 0), self.marks.get(k1, 0) if k1 is not None else 0

    def span(self, name, cut=True) -> float:
        """A window's length: from the monotonic clock where both ends are the run's own marks, so a
        step of the wall clock cannot stretch or shrink it; from wall time where observations' times
        bound it (a fault's verified lifetime)."""
        if name == "during" and cut and self.effect is not None:
            t0, t1 = self.win(name)
            return t1 - t0
        k0, k1 = self.bounds(name)
        if k0 in self.mono and k1 in self.mono:
            return self.mono[k1] - self.mono[k0]
        t0, t1 = self.win(name, cut)
        return t1 - t0

    def ser(self, name):
        return series_window(self.series, *self.win(name))

    def summary(self, name, cut=True) -> dict:
        """A window's counters. Totals and stalls come only from counter intervals wholly inside it
        (seconds); with none they are None, never 0 (nothing selected is not nothing counted).
        counted_to: where the last counted interval ended, which can be before the window's end
        (`to`): a stall "ongoing" is ongoing there, not necessarily at the end. It is the publish
        counter's (acked); publish_counted_to / consume_counted_to (C43) are each path's own: the
        last interval whose acked / recv counter is known. approx: some total
        is rebuilt from rates (points without exact counts, C13)."""
        t0, t1 = self.win(name, cut)
        ser = series_window(self.series, t0, t1) if t1 > t0 else []
        edges = series_edges(self.series, t0, t1) if t1 > t0 else []
        inst = instants(self.series, t0, t1)
        stalls = {"publish": stall_runs(ser, "acked", pending),
                  "consume": stall_runs(ser, "recv", unconsumed)}
        known_b, undated_b = backlog_readings(self.series, t0, t1)
        overlap = sum(min(t1, span_of(p)[1]) - max(t0, span_of(p)[0]) for p in edges if known(p))
        lat = (self.lat if cut else self.lat_requested)[name]
        counted = [p for p in ser if known(p)]
        received = [p for p in ser if known(p, "recv")]
        holes = hole_fields(self.series, ser, t0, t1)
        span = self.span(name, cut)
        # span_s None (not known, never clamped to 0) where the window's bounds are out of order: only
        # wall bounds of an older record without monotonic marks can be
        out = {"from": t0, "to": t1, "seconds": len(ser), "span_s": shown(span, 1) if span >= 0 else None,
                # C56: the window's wall extent, the quantity covered_s (a wall union) is compared with;
                # span_s can be monotonic (the run's own marks), so the two are never subtracted
                "span_wall_s": shown(t1 - t0, 1) if t1 >= t0 else None,
                "covered_s": covered(ser), "counted_dt_s": counted_dt(ser), "counted_as": WINDOW_SEMANTICS,
                "counted_to": span_of(counted[-1])[1] if counted else None,
                # C43: per path, where the last interval whose own counter (acked / recv) is known
                # ended; counted_to (the publish counter's) stays for older consumers
                "publish_counted_to": span_of(counted[-1])[1] if counted else None,
                "consume_counted_to": span_of(received[-1])[1] if received else None,
                "approx": approx(ser + edges),
                "edge": {"seconds": len(edges), "inside_s": shown(max(0.0, overlap), 1),
                         **{k: total(edges, k) for k in ("acked", "errors", "recv")}},
                **{k: total(ser, k) for k in COUNTER_KEYS},
                # every interval of the window whose order counter was not read, whatever its receive
                # count: one whose receive count is unknown (gap, clock step) is not read either
                # None (not known) when one of them has no measured length (never a nominal second)
                "reordered_unread_s": secs([p for p in ser if not (known(p, "recv") and known(p, "reordered"))]),
                **coverage(ser),
                # clock_step_intervals, clock_step_unattributed_s, unplaced (hole_fields)
                **{k: holes[k] for k in ("clock_step_intervals", "clock_step_unattributed_s", "unplaced")},
                # C30: the longest stall, its span and whether that same stall reaches counted_to;
                # the tail: the stall still running at the last counted interval (0 when none);
                # lower_bound: a stall was established and some interval is an evidence gap (C36):
                # unknown_s, seconds that counted nothing while whether work was pending is not
                # known; counter_unknown_s, seconds whose counter is unknown (gap, clock step,
                # missing count, or uncounted time between intervals); never "no stall"
                **{f"{w}_stall{suf}": (st or {}).get(f)  # all None: nothing counted
                   for w, st in stalls.items()
                   for suf, f in (("_s", "s"), ("_from", "from"), ("_to", "to"), ("_ongoing", "ongoing"),
                                  ("_tail_s", "tail_s"), ("_tail_from", "tail_from"), ("_tail_to", "tail_to"),
                                  ("_tail_lower_bound", "tail_lower_bound"),
                                  # C40: ended / tail_separate true only on measured progress or
                                  # measured absence of work, null across evidence gaps
                                  ("_ended", "ended"), ("_tail_separate", "tail_separate"),
                                  ("_lower_bound", "lower_bound"), ("_unknown_s", "unknown_s"),
                                  ("_counter_unknown_s", "counter_unknown_s"),
                                  ("_unknown_len_n", "unknown_len_n"))},
                # C44: every stretch of the window that no counted interval covers: between counted
                # intervals (a stall joins across one only when it is shorter than TOUCH_S: adjacency
                # for joining, never coverage) and at the window's two ends (before the
                # first, after the last). counter_gap_s is their whole length (None when one between
                # intervals has an end that is not known); between_gap_s / edge_gap_s its two parts
                # (edge_gaps: the ends' stretches). Older records: counter_gap_s is the between part only
                **{k: holes[k] for k in ("counter_gaps", "counter_gaps_n", "counter_gap_s", "between_gap_s",
                                         "edge_gaps", "edge_gap_s")},
                # C28: backlog by its own observation time, one per admin generation: the start and
                # end are dated by backlog_to (the newest partition read the total came from);
                # _from: its oldest, so a total assembled over a span says so
                "backlog_start": known_b[0]["backlog"] if known_b else None,
                "backlog_start_t": known_b[0]["backlog_to"] if known_b else None,
                "backlog_start_from": known_b[0]["backlog_from"] if known_b else None,
                "backlog_end": known_b[-1]["backlog"] if known_b else None,
                "backlog_end_t": known_b[-1]["backlog_to"] if known_b else None,
                "backlog_end_from": known_b[-1]["backlog_from"] if known_b else None,
                "backlog_readings": len(known_b),
                # backlog values published without their observation times (C28): not placed in any window
                "backlog_undated": undated_b,
                "peak_backlog": max((p["backlog"] for p in known_b), default=None),
                # C27: over the backlog points above: True only when every one was precise, False
                # when any was the broker's estimate, None when any one's precision is unknown
                "backlog_precise": precision_of(known_b),
                "peak_inflight": max((p["inflight"] for p in inst if isinstance(p.get("inflight"), (int, float))),
                                     default=None),
                "partition_silence": self.silence(t0, t1),
                "publish_ms": lat}
        # C42: time nobody counted, intervals placed in no window and clock-stepped intervals hold
        # deliveries nobody classified, so they make the anomaly totals lower bounds too
        out["anomalies_lower_bound"] = out["anomalies_lower_bound"] or bool(window_holes(out))
        return out

    def silence(self, t0, t1):
        """partition_silence over the window, from the partition-wide ack seconds (every ledger's
        acks together); None when some were not kept (unknown, not zero) or the window is empty.
        A run without them (an older one) falls back to the per-ledger seconds, where overlapping
        ledgers give bounds, not exact gaps."""
        if t1 <= t0:
            return None
        if self.part_secs or self.dropped.get("partition ack seconds"):
            if self.dropped.get("partition ack seconds"):
                return None
            return partition_silence({p: {"partition": secs} for p, secs in self.part_secs.items()}, t0, t1)
        if self.dropped.get("ack seconds") or self.dropped.get("ack ledgers"):
            return None
        return partition_silence(self.ack_secs, t0, t1)

    def stale_frac(self, source, name="during") -> float:
        t0, t1 = self.win(name)
        xs = [s for s in self.samples if t0 <= s["t"] <= t1]
        return sum(not fresh(s, source) for s in xs) / len(xs) if xs else 1.0

    def last_t(self):
        return self.samples[-1]["t"] if self.samples else 0

    def stale_acks(self, t0=None, t1=None) -> dict:
        """Acks on an older ledger after a newer one, per partition: all of them, or those in (t0, t1]
        (see stale_times_dropped: past the kept times, the count in a window is not known)."""
        if t0 is None and t1 is None:
            return self.stale
        got = {str(p): sum(within(t, t0 if t0 is not None else -1e18, t1) for t in ts)
               for p, ts in self.stale_times.items()}
        return {p: n for p, n in got.items() if n}

    def grace_acks(self, t0, t1) -> dict:
        """Acks on an older ledger within STALE_GRACE of a newer ledger's first ack, per partition, in
        (t0, t1]: not counted by stale_acks (they may be callback timing), but they arrived."""
        got = {str(p): sum(within(t, t0, t1) for t in ts) for p, ts in self.grace_times.items()}
        return {p: n for p, n in got.items() if n}

    def old_ledger(self, p, t0):
        """The newest ledger partition p is known to have written before t0: the one read at the
        injection, or a newer one already acknowledged by then. None if the read was not usable."""
        read = (self.t.get("ledgers") or {}).get(p)
        if read is None:
            return None
        return max([read] + [lid for lid, e in self.acks.get(p, {}).items() if e[0] <= t0])

    def new_ledger_acks(self, parts, t0, t1, after=None, before=None) -> dict:
        """partition -> the first ack in (t0, t1], and at or after `after` when given, on a ledger
        newer than old_ledger at `before` (the injection; t0 when not given); None if none was seen
        or the earlier ledger is unknown. Times come from the first and last ack of each second on
        each ledger, so this never places an ack inside a window it was not in (it can miss one)."""
        lo = t0 if after is None else max(t0, after)
        out = {}
        for p in parts:
            old = self.old_ledger(p, t0 if before is None else before)
            got = [x for lid, secs in self.ack_secs.get(p, {}).items() if old is not None and lid > old
                   for fl in secs.values() for x in fl[:2] if after_start(x, t0) and x >= lo and x <= t1]
            out[p] = min(got) if got else None
        return out


def clock_step(marks: dict, mono: dict) -> str:
    """Why the run's wall-timed evidence cannot be placed in its windows (the wall clock stepped
    between two of its marks, against the monotonic clock), or ''."""
    ks = sorted((k for k in marks if k in mono), key=lambda k: mono[k])
    worst = max(((marks[b] - marks[a]) - (mono[b] - mono[a]) for a, b in zip(ks, ks[1:])), key=abs, default=0.0)
    if abs(worst) <= CLOCK_STEP_S:
        return ""
    return (f"the wall clock moved {worst:+.1f} s against the monotonic clock during the run, so observations, "
            "which are timed by wall clock, cannot be placed in its windows")


def uncovered_why(eff: dict) -> str:
    """Why a fault's exposure was not established by the ops helper's read-backs."""
    why = f"the fault's exposure was not established ({eff.get('why') or 'no verified read-back'})"
    b, t0 = eff.get("bad"), (eff.get("requested") or [None])[0]
    if b and t0 is not None:
        why += f"; the read-back of {b['label']} {fault_bad_said(b)} +{b['at'] - t0:.1f} s after the injection"
    return (why + ", so nothing measured can be attributed to it; the measurements are the workload's own behaviour "
            "over the requested window, not the fault's effect")


def fault_bad_said(b: dict) -> str:
    if b["ok"] is False:
        return f"said it no longer held ({b.get('detail') or 'no detail'}) at"
    return f"could not be read ({b.get('detail') or 'no error given'}) at"


def item(name, value, unit="", note="") -> dict:
    return {"name": name, "value": value, "unit": unit, "note": note}


def anomaly_item(name, value, note, lower_bound, unchecked, gap=None) -> dict:
    """A measurement of an anomaly count (contract C38): `lower_bound` true when some delivery was
    not checked for anomalies, or whether every one was is not known; `unchecked` how many were not
    (null: coverage not known). `value` stays the counted number; the note then starts "at least N"
    and says what was not checked (`gap`, when the caller words it). A value not known (null) is never
    a lower bound."""
    lb = bool(lower_bound) and value is not None
    if lb:
        gap = gap or (f"{unchecked} deliveries were not checked for duplicates or order" if unchecked is not None
                      else "whether every delivery was checked for duplicates or order is not known")
        note = f"at least {value}: {gap}" + (f"; {note}" if note else "")
    return {**item(name, value, "", note), "lower_bound": lb, "unchecked": unchecked}


def report_coverage(rep: dict) -> tuple[bool, int | None]:
    """(lower_bound, unchecked) of a reconciliation report's anomaly counts (C31b totals, C38): its
    epoch's unclassified deliveries, any of which may be a message of the window. Exact only when the
    report says classification was complete and counts 0 unclassified; a missing, null or
    inconsistent field means coverage is not known (lower bound, unchecked None)."""
    tot = rep.get("totals") if isinstance(rep.get("totals"), dict) else {}
    n, done = tot.get("unclassified"), tot.get("classification_complete")
    if not isinstance(n, int) or isinstance(n, bool) or n < 0:
        return True, None
    if n > 0:
        return True, n
    return (False, 0) if done is True else (True, None)


def _n(v) -> str:
    """A count in words: a whole number without a decimal point."""
    return str(int(v)) if isinstance(v, float) and v.is_integer() else str(v)


def _obj(x) -> dict:
    return x if isinstance(x, dict) else {}


def delivery_evidence(rep) -> dict:
    """The one delivery-evidence rule (contract C41), the same predicates the page implements
    (tests/c41_cases.json holds the shared cases). Each is explicit-true only: a missing, null or
    non-boolean field is never a yes; contradictory inputs are named (contradictions) and each resolves
    to the side that establishes nothing.

    identity: False when any unreadable count (report, totals or window `unreadable`) is a number
    > 0, whatever a flag says (a flag saying true then is a contradiction); else the explicit boolean
    identity_complete of the report, totals and window (False, named as a contradiction, when two of
    them disagree); else None. Zero unreadable without a flag is not True.
    accounting: coverage.complete True / False, else None.
    drained: the report's drained is True (a window saying drained False contradicts it: not drained).
    loss: drained, accounting and identity all True.
    held: drained, accounting True and window.acked_not_received a number equal to 0 (identity is
    exempt only by that zero: an unidentified delivery cannot hide a missing message when none is
    missing).
    processing: processing.complete True and identity True (processing complete while accounting
    is reported incomplete is a contradiction: not established).
    reasons: per input, the reason it fails (empty when it holds); not: per predicate, every failing
    reason; contradictions: the contradictory inputs, in words."""
    rep = _obj(rep)
    tot, w = _obj(rep.get("totals")), _obj(rep.get("window"))
    where = (("report", rep), ("totals", tot), ("window", w))
    contra = []
    unread = [d.get("unreadable") for _, d in where if num(d.get("unreadable")) is not None]
    unreadable = max(unread) if unread else None
    flags = [(k, d["identity_complete"]) for k, d in where if isinstance(d.get("identity_complete"), bool)]
    if unreadable is not None and unreadable > 0:
        identity = False
        if any(v for _, v in flags):
            contra.append(f"the report says every delivery was identified, but counts {_n(unreadable)} "
                          "deliveries it could not identify")
    elif flags:
        vals = {v for _, v in flags}
        identity = flags[0][1] if len(vals) == 1 else False
        if len(vals) > 1:
            contra.append("the report's identity_complete flags disagree ("
                          + ", ".join(f"{k}: {str(v).lower()}" for k, v in flags) + ")")
    else:
        identity = None
    cov = _obj(rep.get("coverage")).get("complete")
    accounting = cov if isinstance(cov, bool) else None
    d = rep.get("drained")
    drain_t = d if isinstance(d, bool) else None
    if drain_t is True and w.get("drained") is False:
        drain_t = False
        contra.append("the report says the drain completed, but its window says it did not")
    missing = w.get("acked_not_received")
    missing_n = num(missing)
    zero = missing_n is not None and missing_n == 0
    proc = _obj(rep.get("processing")).get("complete")
    proc_contra = proc is True and accounting is False
    if proc_contra:
        contra.append("the report says every received message was processed, but that delivery accounting was "
                      "not complete")
    why = {"drain": "" if drain_t is True else
           "the drain did not complete" if drain_t is False else "the report does not say the drain completed",
           "accounting": "" if accounting is True else
           "delivery accounting was not complete (past its limit message identities are not tracked)"
           if accounting is False else
           "the report does not say delivery accounting was complete (past its limit message identities are "
           "not tracked)",
           "identity": "" if identity is True else
           f"{_n(unreadable)} deliveries could not be identified (unreadable payloads)"
           if unreadable is not None and unreadable > 0 else
           "some deliveries could not be identified" if identity is False else
           "the report does not say every delivery was identified",
           "missing": "" if zero else
           "the report does not count the acknowledged messages not observed delivered" if missing_n is None else
           f"{_n(missing_n)} acknowledged messages were not observed delivered",
           "processing": "" if proc is True and not proc_contra else
           "the report says delivery accounting was not complete" if proc_contra else
           "the report does not say every received message was processed"}
    loss = drain_t is True and accounting is True and identity is True
    held = drain_t is True and accounting is True and zero
    processing = proc is True and not proc_contra and identity is True
    nots = {"loss": [why[k] for k in ("drain", "accounting", "identity") if why[k]],
            "held": [why[k] for k in ("drain", "accounting", "missing") if why[k]],
            "processing": [why[k] for k in ("processing", "identity") if why[k]]}
    return {"drained": drain_t is True, "drain_t": drain_t, "accounting": accounting, "identity": identity,
            "unreadable": unreadable, "missing": missing, "missing_n": missing_n, "zero_missing": zero,
            "processing_claimed": proc is True, "loss": loss, "held": held, "processing": processing,
            "reasons": why, "not": nots, "contradictions": contra}


def loss_evidence(rep: dict) -> dict:
    """What a reconciliation report establishes about loss, in the runner's words: delivery_evidence
    (C41, the one rule) plus the phrases add_delivery and reassess use. settled: every acknowledged
    message's fate is known (loss established, or held: none acknowledged is missing)."""
    ev = delivery_evidence(rep)
    w = _obj(rep.get("window"))
    gap = ev["reasons"]["identity"]
    contra = "; ".join(f"contradictory: {c}" for c in ev["contradictions"])
    unident = "; ".join(x for x in (
        ev["reasons"]["accounting"],
        f"{gap}, so any delivery not identified may be one of these" if gap else "", contra) if x)
    why = rep.get("why_not") or w.get("why_not") or ev["reasons"]["drain"]
    return {**ev, "coverage_t": ev["accounting"], "identity_t": ev["identity"], "identified": ev["identity"] is True,
            "covered": ev["accounting"] is True, "gap": gap, "unident": unident, "why": why,
            "none_missing": ev["zero_missing"], "settled": ev["held"] or (ev["loss"] and ev["missing_n"] is not None)}


# A saved verdict's definite loss claims (C39), every wording the runner has used: "After a complete
# drain, N acknowledged messages ... were not delivered" (and, earlier, "After a drain, ... were never
# delivered"; "... sends that failed ambiguously were not stored", a storage claim never measured).
# "were not observed delivered" (Loss not established / not assessed) is not a claim of loss.
_LOSS_TEXT = re.compile(r"\bwere (?:not|never) delivered\b")
# the number such a claim states: "<N> acknowledged messages <span> were not / never delivered"
_LOSS_NUM = re.compile(r"(\S+) acknowledged messages\b[^.;]*?\bwere (?:not|never) delivered\b")
_STORED_TEXT = re.compile(r"\bwere not stored\b")
_LOSS_ITEMS = ("acknowledged, never delivered", "acknowledged, not delivered")
REASSESS_RULES = "C56"  # C39/C41 loss and processing, C49 order (round 17: count claims checked) and the C38 anomaly rows, C56 coverage completeness (round 17)


def claimed_losses(text: str, rows) -> tuple[list, bool]:
    """The numbers a saved verdict's loss claims state (C39): each "<N> acknowledged messages ...
    were not / never delivered" in its text and each loss row's value; and whether some claim's
    number could not be read (a claim phrase without a number before it, or a row whose value is not
    a whole number)."""
    nums, unread = [], False
    for m in _LOSS_NUM.finditer(text):
        if re.fullmatch(r"\d+", m.group(1)):
            nums.append(int(m.group(1)))
        else:
            unread = True
    if len(_LOSS_TEXT.findall(text)) > len(_LOSS_NUM.findall(text)):
        unread = True
    for r in rows:
        v = r.get("value")
        if isinstance(v, int) and not isinstance(v, bool) and v >= 0:
            nums.append(v)
        else:
            unread = True
    return nums, unread


def reassess(rec: dict) -> dict:
    """A saved run's verdict checked against its own retained evidence under the current rules
    (contract C39, with C41's predicates). The saved verdict text is never rewritten: it stays the
    historical output; this says whether its claims still stand.
    loss: None when the saved verdict makes no loss claim (its text or its measurement rows say
    acknowledged messages were not / never delivered); else, from the retained reconciliation
    (delivery_evidence):
    - "not_supported" when the drain, delivery accounting or identity was reported incomplete
      (identity is not needed when none acknowledged is missing: C41 held; a contradiction among
      the inputs resolves to the side that establishes nothing), a number the claim states differs from the retained window's acked_not_received,
      or the claim is about storage (never measured);
    - "unknown" when any of those is not reported (an older record), no report was kept, the
      retained report keeps no count to check the claimed number against, or the claim's number
      cannot be read ("its prerequisites pass; its number was not revalidated");
    - "supported" otherwise: prerequisites established and every stated number equal to the retained
      count.
    processing: None unless the retained report claims every received message was processed
    (processing.complete true); then "supported" only when C41's processing predicate holds,
    "not_supported" when identity is reported incomplete or accounting incomplete (a contradiction),
    "unknown" when identity is not reported.
    order, rows (C49): reassess_order: the saved order claim and the exact C38 anomaly rows under
    the current coverage rules (C42, C44).
    why: the reasons, in words, for anything not "supported"."""
    v = _obj(rec.get("verdict"))
    text = v.get("text") if isinstance(v.get("text"), str) else ""
    rows = [m for m in v.get("measurements") or [] if isinstance(m, dict)
            and isinstance(m.get("name"), str) and m["name"].startswith(_LOSS_ITEMS)]
    claims = bool(_LOSS_TEXT.search(text)) or bool(rows)
    stored = bool(_STORED_TEXT.search(text))
    rep = rec.get("reconcile") if isinstance(rec.get("reconcile"), dict) else None
    if rep is not None and "skipped" in rep:
        rep = None
    why, loss, processing = [], None, None
    ev = delivery_evidence(rep) if rep is not None else None
    contra = [f"the retained report contradicts itself: {c}" for c in ev["contradictions"]] if ev else []
    if claims or stored:
        if ev is None:
            loss = "unknown"
            why.append("the record keeps no reconciliation report to check its loss claim against")
        else:
            nums, unread = claimed_losses(text, rows) if claims else ([], False)
            got = ev["missing_n"]
            # identity is exempt only when none acknowledged is missing (C41 held)
            ident_t = True if ev["zero_missing"] else ev["identity"]
            refuted = [x for x, t in (("the drain did not complete", ev["drain_t"]),
                                      ("delivery accounting was not complete", ev["accounting"]),
                                      ("not every delivery was identified: " + ev["reasons"]["identity"], ident_t))
                       if t is False]
            unreported = [x for x, t in (("the report does not say the drain completed", ev["drain_t"]),
                                         ("the report does not say delivery accounting was complete",
                                          ev["accounting"]),
                                         ("the report does not say every delivery was identified", ident_t))
                          if t is None]
            wrong = sorted({n for n in nums if got is not None and n != got})
            why += [f"{x}, so a message not observed delivered may have been delivered" for x in refuted] + contra
            why += [f"it says {n} acknowledged messages were not delivered, but the retained report counts "
                    f"{_n(got)} not observed delivered" for n in wrong]
            if refuted or wrong:
                loss = "not_supported"
            elif unreported:
                loss = "unknown"
                why += unreported
            elif claims and got is None:
                loss = "unknown"
                why.append("its completeness prerequisites pass, but the retained report keeps no count of "
                           "acknowledged messages not observed delivered, so the number it states was not "
                           "revalidated")
            elif unread:
                loss = "unknown"
                why.append("its completeness prerequisites pass; the number it states could not be read, so it "
                           "was not revalidated")
            else:
                loss = "supported"
        if stored:
            loss = "not_supported"
            why.append("it says sends were not stored: whether a send was stored is not measured")
    if ev is not None and ev["processing_claimed"]:
        if ev["processing"]:
            processing = "supported"
        elif ev["identity"] is False or ev["reasons"]["processing"]:
            processing = "not_supported"
            why.append("every received message processed is not established: "
                       + (ev["reasons"]["identity"] + " (a delivery not identified was not processed as any message)"
                          if ev["identity"] is False else ev["reasons"]["processing"]))
            why += [c for c in contra if c not in why]
        else:
            processing = "unknown"
            why.append("every received message processed cannot be checked: the report does not say every "
                       "delivery was identified")
    order, owhy, rows = reassess_order(rec)
    return {"loss": loss, "processing": processing, "order": order, "why": why + owhy, "rows": rows,
            "rules": REASSESS_RULES}


# C49: a saved order verdict's claims, every wording the order judge has used. A "none" claim:
# "none first delivered after a later message" (round 4 on), "none observed delivered after a later
# message" (before it), "none out of order"; scoped to the counted intervals when the text says "in the
# counted intervals (" (round 14, C44). A count: "with a Shared subscription N of M deliveries were ..."
# (or "messages were delivered ...", before round 4).
_ORDER_NONE = re.compile(r"\bnone (?:first delivered|observed delivered|out of order)\b")
_ORDER_SCOPED = "in the counted intervals ("
# the order judge's anomaly rows over the counter window (C38), every name they have had
ORDER_ROWS = ("first deliveries after a later message of the same conversation",
              "repeat deliveries after a later message of the same conversation", "duplicate deliveries",
              "delivered after a later message of the same conversation")


def series_complete(rec: dict):
    """Whether a record kept every series point the run was delivered (its capture entry for the
    series: nothing dropped past the cap, none without a cursor, no cursor reset): True, False, or
    None where the record does not say. A hole in an incomplete series may be a point not kept."""
    cap = next((c for c in rec.get("capture") or [] if isinstance(c, dict) and c.get("what") == "series"), None)
    if cap is None:
        return None
    ns = [cap.get(k) for k in ("dropped", "without_cursor", "cursor_resets")]
    if not all(isinstance(n, int) and not isinstance(n, bool) for n in ns):
        return None
    return all(n == 0 for n in ns)


def tenths(x) -> int:
    """A rounded seconds value in whole tenths: C55 compares values already rounded to 0.1 s in
    tenths, so Python and the page agree exactly (no float threshold at 0.1)."""
    y = x * 10 + 0.5
    return int(math.floor(y)) if math.isfinite(y) else (10 ** 309 if y > 0 else -10 ** 309)  # total (C56b)


# C56 / C56b: a window summary's hole fields: every one present as a valid number, and each 0, before its
# counted intervals can be complete (seconds: a finite number >= 0; counts: a whole number >= 0)
# (the page's C56_REQUIRED / C56_OPTIONAL, the same rule): the required C44 fields, and the unplaced /
# unattributed-clock fields, valid and 0 where the summary defines them (a record without one is not
# short of it). clock_step_intervals and counter_gaps_n are interval counts the rule reads (C56b): a
# whole number >= 0 where present, else unknown (named); a positive clock_step_intervals is not a
# hole by itself (clock_step_unattributed_s decides).
C56_REQUIRED = ("edge_gap_s", "between_gap_s", "counter_gap_s")
C56_OPTIONAL = ("unplaced", "clock_step_unattributed_s")
C56_COUNTS = ("unplaced", "clock_step_intervals", "counter_gaps_n")  # C56b: whole numbers >= 0
C56_FIELDS = C56_REQUIRED + C56_OPTIONAL
C56_INTERVAL_COUNTS = ("clock_step_intervals", "counter_gaps_n")  # read by the rule, not hole fields


def bad_value(v, count=False) -> bool:
    """A present, non-null value that is not usable: for a count, not a whole number >= 0 (a bool is
    not a number); for seconds, not a finite number >= 0."""
    if v is None:
        return False
    if count:
        return not (isinstance(v, int) and not isinstance(v, bool) and v >= 0)
    return num(v) is None or v < 0


def _invalid_words(k: str, v, count=False) -> str:
    return (f"{k} is recorded as {json.dumps(v, default=str)}, not "
            + ("a whole number of zero or more" if count else "a number of seconds of zero or more"))


def window_completeness(d) -> dict:
    """Contract C56 as amended by C56b (the page's c56Window applies it as written; both test
    tests/c55_cases.json, and tests/test_c56_parity.py compares the two over generated windows): whether
    a window summary's counted intervals cover the whole window. Total: any JSON value in any field
    gives a result, never an exception.
    Inputs are validated before inference (C56b):
    - the coverage values covered_s and the extent compared with it (span_wall_s, or span_s in an
      older summary without it) must each be a finite number >= 0. Absent or null: doubt; anything
      else (negative, non-numeric): invalid. Either way named, never "complete", and no shortfall is
      inferred from them (never a measured hole);
    - hole fields (C56_FIELDS) and the interval counts the rule reads (C56_INTERVAL_COUNTS): seconds a
      finite number >= 0, counts (C56_COUNTS) a whole number >= 0; otherwise invalid, named. A present
      null hole field is a hole of a length not known; a present null interval count is not known
      (doubt).
    Then:
    - holes: window_holes (C42, C44), in words, plus every valid positive or present-null hole field
      window_holes does not word, and `unlocated`;
    - unlocated: uncounted time the record's total (counter_gap_s) states beyond its located parts
      (between_gap_s + edge_gap_s, both valid), compared in whole tenths: where it lies is not known, so
      it bears on the counted intervals too (audit round 17, finding 3: a positive total with zero
      component holes is a hole for whole-window and scoped claims alike);
    - short: the covered_s shortfall beyond counter_gap_s, in words ("" when none), on one clock: with
      span_wall_s, a shortfall of more than one tenth (in whole tenths) is a hole; an older summary
      without span_wall_s compares with span_s, which can be monotonic: a hole only above max(0.1 s,
      0.1% of span_s), a smaller one doubt;
    - invalid / invalid_inner, doubt / doubt_inner: as above (the _inner parts bear on the counted
      intervals themselves: everything but the window's ends, edge_gap_s, and an older record's
      missing ends);
    - state (precedence): "holes" when any hole or shortfall is found; else "unknown" when anything is
      invalid or in doubt; else "complete";
    - legacy: the record keeps no C44 fields; lower_bound: state not "complete"."""
    if not isinstance(d, dict):
        t = "whole-window completeness is not known: the record keeps no summary of its window"
        return {"state": "unknown", "holes": [], "short": "", "unlocated": [], "invalid": [], "invalid_inner": [],
                "doubt": [t], "doubt_inner": [t], "legacy": True, "lower_bound": True, "reasons": [t]}
    # clock_step_intervals > 0 is not a hole by itself (C56b): the length field,
    # clock_step_unattributed_s, decides (the page's c56Window drops the count the same way)
    holes = list(window_holes({k: v for k, v in d.items() if k != "clock_step_intervals"}))
    invalid, inner_bad, doubt, doubt_inner = [], [], [], []
    for k in C56_FIELDS + C56_INTERVAL_COUNTS:
        if k in d and bad_value(d[k], k in C56_COUNTS):
            invalid.append(_invalid_words(k, d[k], k in C56_COUNTS))
            if k != "edge_gap_s":
                inner_bad.append(invalid[-1])
    for k in C56_INTERVAL_COUNTS:
        if k in d and d[k] is None:
            doubt.append(f"{k} is recorded as null: how many such intervals there were is not known")
            doubt_inner.append(doubt[-1])
    if "counter_gap_s" in d and d["counter_gap_s"] is None and not gap_holes(d)[0]:
        # window_holes reads a null counter_gap_s beside counter_gaps_n 0 as none (C42); C56: a
        # present null is a hole of a length not known
        holes.append("uncounted time of a length not known (its total is recorded as not known)")
    legacy = "edge_gap_s" not in d
    missing = [k for k in C56_REQUIRED if k not in d]

    def ok(k):
        return k in d and d[k] is not None and not bad_value(d[k], k in C56_COUNTS)
    unlocated = []
    if ok("counter_gap_s") and d["counter_gap_s"] > 0 and not legacy and ok("between_gap_s") and ok("edge_gap_s"):
        rest = tenths(d["counter_gap_s"]) - tenths(d["between_gap_s"]) - tenths(d["edge_gap_s"])
        if rest > 0:
            unlocated.append(f"{fs(shown(rest / 10, 1))} of uncounted time its total (counter_gap_s "
                             f"{fs(d['counter_gap_s'])}) states beyond the uncounted time it places between "
                             "counter intervals and at the window's ends: where it lies is not known")
    if not holes:
        # a valid positive value is a hole whether or not window_holes words it (contradictory fields are
        # holes, never complete; the page's rule)
        holes += [f"{k} recorded as {fs(d[k]) if k not in C56_COUNTS else d[k]}: uncounted time or intervals, "
                  "although its other hole fields do not show where" for k in C56_FIELDS
                  if ok(k) and d[k] > 0 and not (k == "counter_gap_s" and unlocated)]
    holes += unlocated
    if legacy:
        doubt.append("whole-window completeness is not known for this older record (it keeps neither its "
                     "window's uncounted ends, C44, nor the series to rebuild them)")
    elif missing:
        doubt.append(f"the record keeps only some of its window's hole fields ({', '.join(missing)} not kept)")
        doubt_inner.append(doubt[-1])
    wall = "span_wall_s" in d
    ext_k = "span_wall_s" if wall else "span_s"
    usable = True
    for k in ("covered_s", ext_k):  # C56b: the coverage values themselves, before any inference
        v = d.get(k)
        if v is None:
            usable = False
            doubt.append(f"its coverage cannot be compared with the window: {k} is "
                         + ("not kept" if k not in d else "recorded as null"))
            doubt_inner.append(doubt[-1])
        elif bad_value(v):
            usable = False
            invalid.append(_invalid_words(k, v) + ", so its coverage cannot be compared with the window")
            inner_bad.append(invalid[-1])
    gap = d.get("counter_gap_s") if ok("counter_gap_s") else 0
    short = ""
    # an invalid counter_gap_s leaves the shortfall beyond it unknowable: never inferred as a hole (C56b)
    if usable and not bad_value(d.get("counter_gap_s")):
        cov, ext = d["covered_s"], d[ext_k]
        excess = tenths(ext) - tenths(cov) - tenths(gap)
        what = f"of the window's {fs(ext)}"
        # older: max(0.1 s, 0.1% of span_s) in tenths, span_s as kept (the page's allow)
        if excess > 1 if wall else excess > max(1, ext / 100) + 1e-9:
            short = (f"{fs(shown(excess / 10, 1))} {what} counted by no interval although its hole fields do "
                     f"not show it (its counted intervals cover {fs(cov)})"
                     if not legacy and not holes else
                     f"{fs(shown(excess / 10, 1))} {what} not counted (its counted intervals cover {fs(cov)})")
        elif excess > 0 and not wall:
            doubt.append(f"its counted intervals cover {fs(cov)} {what}, {fs(shown(excess / 10, 1))} short: "
                         "within 0.1% of it, which may be the difference between the two clocks' rates (this "
                         "older record keeps no wall extent to compare with), or uncounted time")
            doubt_inner.append(doubt[-1])
    state = "holes" if holes or short else "unknown" if invalid or doubt else "complete"
    return {"state": state, "holes": holes, "short": short, "unlocated": unlocated, "invalid": invalid,
            "invalid_inner": inner_bad, "doubt": doubt, "doubt_inner": doubt_inner, "legacy": legacy,
            "lower_bound": state != "complete", "reasons": holes + ([short] if short else []) + invalid + doubt}


def _classified(src: dict):
    """("not" | "unknown" | "", words): whether every delivery of a window's counted intervals was
    classified (C31), from a window summary or a coverage() of retained points."""
    if bad_value(src.get("unclassified"), True):  # never a known zero (audit round 16, finding 6's class)
        return ("unknown", f"how many deliveries were not checked for order is not known "
                           f"({_invalid_words('unclassified', src.get('unclassified'), True)})", "invalid")
    if (num(src.get("unclassified")) or 0) > 0 or src.get("anomalies_flagged") is True:
        return ("not", not_checked(src) or "the lab marked some intervals as not fully checked for order")
    if src.get("unclassified") is None and "unclassified" in src and src.get("unclassified_unknown_s") == 0:
        return ("unknown", "how many deliveries were not checked for order is not known")
    if src.get("unclassified_unknown_s") != 0:
        return ("unknown", not_checked(src) or "whether every delivery was checked is not known")
    return ""


def _worst(*checks):
    """The conservative combination of ("not" | "unknown", words) / "" checks: any "not" wins, then
    any "unknown"; their words joined. Never a winning source: contrary evidence is kept."""
    for kind in ("not", "unknown"):
        got = [c[1] for c in checks if c and c[0] == kind]
        if got:
            return (kind, "; ".join(dict.fromkeys(got)))
    return ""


def _order_counters(src: dict, where: str):
    """(count, unread): each ("not" | "unknown", words) or "": whether a window's
    order counters are known to be zero (audit round 15, 2c). `reordered` (C31; `ooo` in records
    before it) counts first deliveries after a later message; reordered_unread_s the seconds whose
    order counter was not read. A count above zero contradicts "none"; a null count, or unread
    seconds (or their length not known), means none was not established; a field the record does
    not carry cannot be checked. A value that is not usable (a count not a whole number >= 0, an
    unread duration not a number >= 0: a string, a bool, a negative) is never a known zero (audit
    round 16, finding 6): ("unknown", words, "invalid"), kept whatever other source answers.
    count: the count itself (above zero, or not measured); unread: the seconds not read (what makes
    any count over the window a lower bound)."""
    key = "reordered" if "reordered" in src else "ooo" if "ooo" in src else None
    v = src.get(key) if key else None
    count = (("unknown", f"{where} does not keep its first-delivery order count") if key is None else
             ("not", f"{where} has no first-delivery order count (its order counters were not measured)")
             if v is None else
             ("unknown", f"{where} has a first-delivery order count that is not usable "
                         f"({_invalid_words(key, v, True)})", "invalid")
             if bad_value(v, True) else
             ("not", f"{where} counted {_n(v)} first deliveries after a later message of the same conversation")
             if v > 0 else "")
    unread = ""
    if "reordered_unread_s" in src:
        u = src.get("reordered_unread_s")
        if u is None:
            unread = ("not", f"{where} has order counters not read for intervals of a total length not known")
        elif bad_value(u):
            unread = ("unknown", f"{where} has an unread-order-counter duration that is not usable "
                                 f"({_invalid_words('reordered_unread_s', u)})", "invalid")
        elif u > 0:
            unread = ("not", f"{where} has order counters not read for {fs(u)}")
    elif key == "reordered":
        unread = ("unknown", f"{where} does not say whether its order counters were read over all of it")
    return count, unread


def order_evidence(rec: dict) -> dict:
    """The retained evidence of a saved record's "during" window for its order claims (C49), judged
    under the current rules (C42, C44 with round 15's interval union, C56):
    holes: every hole of the whole window, in words; inner: those other than its uncounted ends
    (what a claim scoped to the counted intervals must not have; a covered_s shortfall the hole
    fields do not place is always among them, whatever other holes there are: audit round 16,
    finding 2); doubt / doubt_inner: why the whole window's / the counted intervals' completeness
    is not established otherwise (C56: hole fields partly missing or invalid, a small older-record
    shortfall, an older record without the C44 fields; a retained series without holes, or one the
    record says is complete, settles all but invalid values); known: no such doubt remains (or the
    window has holes); maybe_kept: holes found only in a series the record says may be incomplete
    (a hole there may be a point it did not keep); check: "" when every delivery of the counted
    intervals was classified, else ("not", words) where some was not, ("unknown", words) where
    that is not known; counters: "" when the order counters are known zero over the whole counted
    span, else ("not" | "unknown", words) (_order_counters); unread: the part of that about order
    counters not read (what makes a count a lower bound); counts: the window's own anomaly counts
    {key: (present, value)} from the summary (reordered / ooo, dup_reordered, dups) and
    "rebuilt_reordered" (the rebuilt window's first-delivery count, or None), against which a
    claimed count is checked (finding 3); series_complete; source: what it was judged from.
    Sources are combined, never chosen (audit round 15, finding 2): every hole of each counts (an
    old record's lower_bound false never overrides one); the saved summary under C56
    (window_completeness: its holes, and a covered_s shortfall on comparable clocks); the
    window rebuilt from the retained series (hole_fields over [from, to], the same rule as a new
    summary, so a hole under the old 0.25 s touching tolerance shows); and the classification and
    order counters of both, the worse of the two standing (a contradiction between them is never
    resolved in favour of the claim)."""
    d = _obj(_obj(rec.get("measurements")).get("during"))
    out = {"holes": [], "inner": [], "known": False, "maybe_kept": False, "check": "", "counters": "",
           "unread": "", "source": [], "doubt": [], "doubt_inner": [], "counts": {}, "rebuilt_reordered": None,
           "rebuilt": {},
           "series_complete": series_complete(rec)}
    if not d:
        out["check"] = ("unknown", "the record keeps no summary of its window")
        out["counters"] = out["unread"] = ("unknown", "the record keeps no summary of its window")
        out["doubt"] = out["doubt_inner"] = ["the record keeps no summary of its window"]
        return out
    for k in ("reordered", "ooo", "dup_reordered", "dups", "recv"):
        out["counts"][k] = (k in d, d.get(k))
    out["approx"] = d.get("approx")
    c56 = window_completeness(d)
    saved = c56["holes"]
    between, edge = gap_holes(d)
    s_inner = [x for x in (between, *other_holes(d)) if x]
    if "counter_gap_s" in d and d["counter_gap_s"] is None and not between and saved and saved[-1] not in s_inner:
        s_inner.append(saved[-1])  # C56's unworded null total: where it lies is not known
    # uncounted time the total states beyond its located parts: where it lies is not known, inside the
    # counted span included (audit round 17, finding 3)
    s_inner += [x for x in c56["unlocated"] if x not in s_inner]
    out["source"].append("summary")
    t0, t1 = num(d.get("from")), num(d.get("to"))
    pts = [p for p in rec.get("series") or [] if isinstance(p, dict)] if isinstance(rec.get("series"), list) else []
    r_holes, r_inner, cov, r_cnt, r_unread, rebuilt, settled = [], [], None, "", "", False, False
    if t0 is not None and t1 is not None and t1 > t0 and pts:
        ser = series_window(pts, t0, t1)
        hf = hole_fields(pts, ser, t0, t1)
        r_holes = window_holes(hf)
        rb, _ = gap_holes(hf)
        r_inner = [x for x in (rb, *other_holes(hf)) if x]
        cov = coverage(ser)
        rebuilt = bool(ser)
        if ser:  # an empty rebuilt window says nothing of the counters (its holes say the rest)
            out["rebuilt_reordered"] = total(ser, "reordered")
            # the rebuilt window's own anomaly counts, exact ones only (a total rebuilt from rates
            # disputes nothing): each row's count is checked against them too (C58)
            out["rebuilt"] = {k: total(ser, k) if not approx(ser, (k,)) else None
                              for k in ("reordered", "dup_reordered", "dups")}
            r_cnt, r_unread = _order_counters(
                {"reordered": out["rebuilt_reordered"],
                 "reordered_unread_s": secs([p for p in ser if not (known(p, "recv") and known(p, "reordered"))])},
                "the window rebuilt from the retained series")
        out["source"].append("series")
        # the retained intervals cover the whole window, or the record says it kept every point
        settled = not r_holes or out["series_complete"] is True
    short = [c56["short"]] if c56["short"] else []
    in_series = [f"{h} (rebuilt from the retained series)" for h in r_holes if h not in saved]
    out["holes"] = saved + short + in_series
    # a shortfall the hole fields do not place may lie anywhere, inside the counted span included,
    # whatever other holes the record has (audit round 16, finding 2: an edge hole does not place it)
    if c56["short"] and not c56["legacy"]:
        s_inner = s_inner + [c56["short"]]
    out["inner"] = s_inner + [f"{h} (rebuilt from the retained series)" for h in r_inner if h not in s_inner]
    out["maybe_kept"] = bool(in_series) and not saved and not short and out["series_complete"] is not True
    # C56 doubt: invalid values stand whatever else was kept; missing fields and an older record's
    # small shortfall are settled by a series that establishes the window's coverage itself
    out["doubt"] = c56["invalid"] + ([] if settled else c56["doubt"])
    out["doubt_inner"] = c56["invalid_inner"] + ([] if settled else c56["doubt_inner"])
    if c56["short"] and c56["legacy"] and not settled:
        # an older record's counter_gap_s leaves out its ends: its shortfall may be them, or not
        out["doubt_inner"].append(f"{c56['short']}, and this older record does not say whether that is its "
                                  "uncounted ends or time inside its counted span")
    out["known"] = c56["state"] == "holes" or not out["doubt"]
    # classification over the counted intervals (C31): the summary's and the rebuilt coverage's, the
    # worse standing (audit round 15, 2b: series evidence never replaces the summary's own)
    s_chk = _classified(d) if "unclassified_unknown_s" in d or "unclassified" in d else None
    r_chk = _classified(cov) if cov is not None else None
    if s_chk is None and r_chk is None:
        out["check"] = ("unknown", "the record does not say whether every delivery was checked for order")
    else:
        out["check"] = _worst(s_chk or "", r_chk or "")
    s_cnt, s_unread = _order_counters(d, "the saved window")
    if rebuilt:
        # a field the summary does not carry is no contrary evidence: the rebuilt window answers it
        # (an invalid value the summary does carry stands: it is never a known zero, finding 6)
        s_cnt, s_unread = (c if c and (c[0] == "not" or len(c) > 2) else "" for c in (s_cnt, s_unread))
    out["counters"] = _worst(s_cnt, r_cnt, s_unread, r_unread)
    out["unread"] = _worst(s_unread, r_unread)
    return out


def dup_provenance(rec: dict, vm: list, i: int):
    """Which judge wrote the "duplicate deliveries" row vm[i] (audit round 15, finding 10; the
    page's dupProvenance, the same rule): "recon" directly after the reconciliation judge's
    "out-of-order deliveries" (add_delivery, before round 4); "order" directly after an order-judge
    row in an "order" experiment, or where the record keeps no reconciliation (add_delivery wrote no
    rows then); else None (ambiguous)."""
    prev = vm[i - 1].get("name") if i > 0 and isinstance(vm[i - 1], dict) else None
    if prev == "out-of-order deliveries":
        return "recon"
    if prev in ORDER_ROWS and prev != "duplicate deliveries" and rec.get("experiment") == "order":
        return "order"
    rp = rec.get("reconcile")
    if not isinstance(rp, dict) or rp.get("skipped"):
        return "order"
    return None


# C49 (round 17): a count claim and its number, from its text: "with a Shared subscription [at least |
# about] N of M ..." (about: rebuilt from rates); and the window counter each order-judge row counts
# round 18 (audit r17 2): the denominator and its unit too: "of [about ]M deliveries" (round 4 on) or
# "messages" (before it), or "of an unknown number of deliveries" where nothing measured it
_ORDER_SOME_N = re.compile(r"\bwith a Shared subscription (at least |about )?(\S+) of "
                           r"(?:(an unknown number of)|(about )?(\S+)) (deliveries|messages) were\b")
ROW_COUNTER = {"first deliveries after a later message of the same conversation": ("reordered", "ooo"),
               "delivered after a later message of the same conversation": ("ooo", "reordered"),
               "repeat deliveries after a later message of the same conversation": ("dup_reordered",),
               "duplicate deliveries": ("dups",)}


def whole(v) -> bool:
    """A whole number >= 0 (a bool is not one)."""
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0


def count_check(n, how, counts: dict, keys, rebuilt=None, series_done=None):
    """Whether a claimed count n of the window's occurrences agrees with the counts the record
    itself retains (audit round 16, finding 3; C58): "" when it does; ("disputed", words, counted)
    when the record contradicts it (its window counter says another number, or that nothing was
    measured; or the window rebuilt from its retained series counted more, or, where the record
    says it kept every series point, fewer), or the claimed count is not a whole number >= 0;
    counted: the count that disagrees (None: not measured or not usable); ("unknown", words) when
    the claim cannot be checked (the record keeps no such counter, or its value is not a whole
    number >= 0). how: "" for an exact claim, "at least" for a lower bound (agrees with any count
    >= n), "about" (the summary's own total, printed as approximate: checked against it only). A
    contradiction is never turned into a bound on either number: both are kept, neither asserted."""
    key = next((k for k in keys if counts.get(k, (False,))[0]), None)
    v = counts[key][1] if key is not None else None
    if not whole(n):
        return ("disputed", f"its count ({json.dumps(n, default=str)}) is not a whole number of zero or more",
                v if key is not None and whole(v) else None)
    if key is None:
        return ("unknown", "the record keeps no count of its window to check it against")
    if v is None:
        return ("disputed", "its window has no count (its order counters were not measured)", None)
    if bad_value(v, True):
        return ("unknown", f"its window's count is not usable ({_invalid_words(key, v, True)})")
    if (v < n) if how == "at least" else (v != n):
        return ("disputed", f"its window counts {_n(v)}, not {'at least ' if how == 'at least' else ''}{_n(n)}", v)
    if how != "about" and whole(rebuilt) and ((how == "" and rebuilt > n) or (rebuilt < n and series_done is True)):
        return ("disputed", f"the window rebuilt from its retained series counts {_n(rebuilt)}, not "
                            f"{'at least ' if how == 'at least' else ''}{_n(n)}", rebuilt)
    return ""


def denominator_check(text_m, unknown, counts: dict):
    """C49 (round 18, audit r17 2): a count claim's denominator, "N of M deliveries", against the
    window's delivery count (recv) the record keeps: "" when they agree; ("disputed", words) when M
    is not a whole number, or the record counts another number (or a number where the claim says
    none was measured, or none where it states one); ("unknown", words) when the record keeps no
    delivery count."""
    present, v = counts.get("recv", (False, None))
    if not present:
        return ("unknown", "the record keeps no delivery count of its window to check the claim's total against")
    if unknown:
        return "" if v is None else ("disputed", f"it says the number of deliveries is not known, but its window "
                                                 f"counts {_n(v)}")
    m = int(text_m) if re.fullmatch(r"\d+", text_m or "") else text_m
    if not whole(m):
        return ("disputed", f"its total ({json.dumps(text_m)}) is not a whole number")
    if v is None:
        return ("disputed", f"it says {_n(m)} deliveries, but its window has no delivery count")
    if bad_value(v, True):
        return ("unknown", f"its window's delivery count is not usable ({_invalid_words('recv', v, True)})")
    if v != m:
        return ("disputed", f"it says {_n(m)} deliveries, but its window counts {_n(v)}")
    return ""


ROW_REBUILT = {"first deliveries after a later message of the same conversation": "reordered",
               "delivered after a later message of the same conversation": "reordered",
               "repeat deliveries after a later message of the same conversation": "dup_reordered",
               "duplicate deliveries": "dups"}


def reassess_order(rec: dict) -> tuple:
    """(order, why, rows) of a saved record (contract C49). order: None when its verdict makes no
    order claim (not measured, or not about first-delivery order); else
    - for "none first delivered out of order" over the window: "not_supported" when the retained
      window has any hole (order_evidence, C56 shortfalls included), some delivery was not
      classified, or its order counters are not known zero (a count above zero, a count not
      measured, unread seconds: contradictory evidence is never "supported"); "unknown" when its
      completeness cannot be established (C56 doubt: an older record without the C44 fields or the
      series to rebuild them, hole fields partly missing or invalid, a small older-record
      shortfall), the only holes are in a series that may not be complete, whether every delivery
      was classified is not known, the record does not keep its order counters, or they are not
      usable (an invalid count is never zero); "supported" otherwise;
    - for the same scoped to the counted intervals (C44): the same, with only holes other than the
      window's ends counting; a covered_s shortfall the hole fields do not place always counts
      (audit round 16, finding 2);
    - for a count of first deliveries after a later message: checked against the occurrences the
      record retains (count_check, finding 3): "not_supported" when the record contradicts the
      count, "unknown" when it cannot be checked, "supported" only when its window counter agrees.
    rows (C38): each of the verdict's order-judge anomaly rows that is exact (lower_bound false, or
    absent in older records) while the retained window shows holes, unread order counters or
    unclassified deliveries ("holes"), or its completeness is not known ("unknown"):
    {"name", "value", "lower_bound": True, "completeness", "provenance", "note": "at least N: ..."}.
    A row (exact or saved as a lower bound) whose value the record's own window counter
    contradicts is "disputed": {"name", "value", "lower_bound": None, "disputed": True,
    "completeness": "disputed", "counted": the window's count (None: not measured), "provenance",
    "note"}: neither number is asserted, not even as a bound; one whose window counter is not
    usable gets lower_bound None and completeness "unknown" the same way.
    A "duplicate deliveries" row the reconciliation judge wrote (dup_provenance "recon") counts the
    reconciliation's deliveries, not the window: it keeps its saved exact value and is never listed.
    One whose judge is not clear is listed with provenance "ambiguous" (the conservative reading;
    never disputed by the window's count, which it may not be); order-judge rows carry "order". A
    row whose exactness still stands is not listed."""
    v = _obj(rec.get("verdict"))
    text = v.get("text") if isinstance(v.get("text"), str) else ""
    measured = v.get("outcome") == "measured" or text.startswith("Measured:")
    none_claim = measured and bool(_ORDER_NONE.search(text))
    some = _ORDER_SOME_N.search(text) if measured else None
    vm = v.get("measurements") if isinstance(v.get("measurements"), list) else []
    rows_in = []
    for i, m in enumerate(vm):
        # a row with no value claims nothing; any other value is checked (an invalid one is disputed, C58)
        if not (isinstance(m, dict) and m.get("name") in ORDER_ROWS and m.get("value") is not None):
            continue
        pv = dup_provenance(rec, vm, i) if m["name"] == "duplicate deliveries" else "order"
        if pv != "recon":
            rows_in.append((m, pv or "ambiguous"))
    if not (none_claim or some or rows_in):
        return None, [], []
    ev = order_evidence(rec)
    chk, cnt = ev["check"], ev["counters"]
    why, order = [], None
    if none_claim:
        scoped = _ORDER_SCOPED in text
        holes = ev["inner"] if scoped else ev["holes"]
        doubt = ev["doubt_inner"] if scoped else ev["doubt"]
        what = ("none first delivered out of order in the counted intervals" if scoped else
                "none first delivered out of order over the window")
        nots = [c[1] for c in (chk, cnt) if c and c[0] == "not"]
        if holes and not ev["maybe_kept"]:
            order = "not_supported"
            why.append(f"its order claim ({what}) is not established: the window has {' and '.join(holes)}; "
                       "deliveries there were not counted or classified")
        if nots:
            order = "not_supported"
            why.append(f"its order claim ({what}) is not established: {'; '.join(nots)}")
        if order is None:
            unk = [c[1] for c in (chk, cnt) if c and c[0] == "unknown"]
            if holes:
                order = "unknown"
                why.append(f"its order claim ({what}) cannot be checked: the retained series shows "
                           f"{' and '.join(holes)}, but the record may not have kept every series point")
            elif doubt:
                order = "unknown"
                why.append(f"its order claim ({what}) cannot be checked: {'; '.join(doubt)}")
            if unk:
                order = "unknown"
                why.append(f"its order claim ({what}) cannot be checked: {'; '.join(unk)}")
            if order is None:
                order = "supported"
    elif some:
        how = (some.group(1) or "").strip()
        raw = some.group(2)
        n = int(raw) if re.fullmatch(r"\d+", raw) else raw
        what = (f"{some.group(1) or ''}{raw} of {some.group(3) or (some.group(4) or '') + some.group(5)} "
                f"{some.group(6)} were first deliveries after a later message of the same conversation")
        got = count_check(n, how, ev["counts"], ROW_COUNTER["first deliveries after a later message of the same "
                                                            "conversation"],
                          ev["rebuilt"].get("reordered"), ev["series_complete"])
        den = denominator_check(some.group(5), bool(some.group(3)), ev["counts"])
        disputes = [x[1] for x in (got, den) if x and x[0] == "disputed"]
        unknowns = [x[1] for x in (got, den) if x and x[0] == "unknown"]
        if disputes:
            order = "not_supported"
            why.append(f"its order claim ({what}) is contradicted by its own record: {'; '.join(disputes)}; "
                       "neither number is established")
        elif unknowns:
            order = "unknown"
            why.append(f"its order claim ({what}) cannot be checked: {'; '.join(unknowns)}")
        elif how == "at least":
            order = "supported"  # an explicit lower bound: the window's own count establishes it
        else:
            # an exact (or approximate) count needs exact coverage: every delivery of the whole window
            # counted and classified, the order counters read throughout (audit round 17, finding 2);
            # otherwise the count the record keeps is only a lower bound of the number it states
            unread = ev["unread"]
            nots = ([f"the window has {' and '.join(ev['holes'])}"] if ev["holes"] and not ev["maybe_kept"] else []) \
                + [c[1] for c in (chk, unread) if c and c[0] == "not"]
            unks = ([f"the retained series shows {' and '.join(ev['holes'])}, but the record may not have kept "
                     "every series point"] if ev["holes"] and ev["maybe_kept"] else []) \
                + ([] if ev["known"] else list(ev["doubt"])) + [c[1] for c in (chk, unread) if c and c[0] == "unknown"]
            if nots:
                order = "not_supported"
                why.append(f"its order claim ({what}) states an exact count, but only at least {_n(n)} is "
                           f"established: {'; '.join(nots)}")
            elif unks:
                order = "unknown"
                why.append(f"its order claim ({what}) states an exact count, but whether every delivery was counted "
                           f"and classified is not known: {'; '.join(unks)}")
            else:
                order = "supported"
    # a row's count is a lower bound where deliveries went uncounted or unclassified: holes, unread
    # order counters, unclassified deliveries (a nonzero count is the row's own value, no reason)
    unread = ev["unread"] if ev["unread"] and ev["unread"][0] == "not" else ""
    rows = []
    # C58: the verdict text's own count of first deliveries, another count the record keeps for that row
    text_n = (int(some.group(2)) if some and re.fullmatch(r"\d+", some.group(2)) else None)
    for m, pv in rows_in:
        n = m.get("value")
        saved_lb = m.get("lower_bound") is True
        # C58, dispute before coverage: whatever its saved flag (true, false, absent) and provenance
        # (order or ambiguous), a row's count is first checked for validity and against every count the
        # record keeps of it: the window's counter, the window rebuilt from the retained series (exact
        # totals; fewer counted is a contradiction only where the record kept every point), and the
        # verdict text's count; any disagreement, or a count that is not a whole number, and the row is
        # not established (disputed), never qualified as "at least N"
        nn = int(n) if isinstance(n, float) and n.is_integer() else n
        how = "at least" if saved_lb else ""
        got = count_check(nn, how, ev["counts"], ROW_COUNTER[m["name"]], ev["rebuilt"].get(ROW_REBUILT[m["name"]]),
                          ev["series_complete"])
        if (not got and whole(nn) and text_n is not None and ROW_REBUILT[m["name"]] == "reordered"
                and text_n != nn):
            got = ("disputed", f"the verdict's own text says {_n(text_n)}", None)
        if got and (got[0] == "disputed" or got[1].startswith("its window's count is not usable")):
            dis = got[0] == "disputed"
            rows.append({"name": m["name"], "value": n, "lower_bound": None, "disputed": dis,
                         "completeness": "disputed" if dis else "unknown", "provenance": pv,
                         "counted": got[2] if dis else None,
                         "note": (f"disputed: the verdict says {'at least ' if saved_lb else ''}"
                                  f"{_n(n) if whole(nn) else json.dumps(n, default=str)}, "
                                  f"{got[1]}; neither number is established" if dis else
                                  f"not established: {got[1]}")
                                 + ("; which judge wrote this row is not clear from the record" if pv == "ambiguous"
                                    else "")})
            continue
        if saved_lb:
            continue
        bad = [x for x in ("the window has " + " and ".join(ev["holes"]) if ev["holes"] else "",
                           chk[1] if chk and chk[0] == "not" else "", unread[1] if unread else "") if x]
        if bad:
            comp, gap = "holes", "; ".join(bad)
        elif not ev["known"] or chk or ev["unread"]:
            comp, gap = "unknown", ("; ".join(c[1] for c in (chk, ev["unread"]) if c) if ev["known"] else
                                    "; ".join(ev["doubt"]))
        else:
            continue
        if pv == "ambiguous":
            gap += ("; which judge wrote this row is not clear from the record, so the ordering window's "
                    "completeness is applied to it")
        rows.append({"name": m["name"], "value": n, "lower_bound": True, "completeness": comp,
                     "provenance": pv, "note": f"at least {_n(n)}: {gap}"})
    return order, why, rows


def inconclusive(why, items=()):
    return "inconclusive", f"Inconclusive: {why}.", list(items)


def first_of(d: dict, *keys):
    """The value of the first of `keys` present in d (a report field may carry a newer name)."""
    return next((d[k] for k in keys if k in d), None)


def of_n(lat: dict) -> str:
    if lat.get("n") is None:
        return f"{lat['kept']} kept (how many were acknowledged in the window is not known once sampled)"
    return f"{lat['kept']} of {lat['n']}"


def silence_s(ps: dict) -> str:
    """A partition's longest silence in words: exact, or a lower bound with how long it can be."""
    if ps.get("exact", True):
        return fs(ps["s"])
    return (f"at least {fs(ps['s'])} (up to {fs(ps.get('s_max'))}: inside some seconds only the first and last "
            "ack times are exact)")


def silence_note(d: dict) -> str:
    ps = d.get("partition_silence")
    if ps is None:
        return ("not known: some ack times were not kept" if "partition_silence" in d and d.get("acked")
                else "no partition was acknowledged recently enough to judge")
    lead = (f"; partitions {ps['lead_not_judged']} were not judged before their first ack in the window (none "
            "acknowledged just before it)" if ps.get("lead_not_judged") else "")
    bound = "" if ps.get("exact", True) else f"; a lower bound, it may be up to {fs(ps.get('s_max'))}"
    who = f"partition {ps['partition']}" if ps.get("partition") is not None else "no partition exactly"
    return (f"{who}{', still silent at the end of the window' if ps['ongoing'] else ''}{bound}; "
            f"{ps.get('rule') or 'from each partition ack times'}{lead} (sends are not recorded per partition, so "
            "silence means no ack arrived, not that a send waited)")


def ongoing_phrase(d: dict, where="window", path="publish") -> str:
    """Where a stall of `path` ("publish" or "consume") was still going (contracts C30, C40): the
    longest one only when that same stall reached the last counted interval; else the stall still
    running there (the tail). The longest stall is said to have "ended", and the tail to be
    "another" stall, only when the summary's `_ended` and `_tail_separate` are true (measured
    progress or measured absence of work lies between them); across evidence gaps alone whether it
    ended or went on is not known, and is said so (a summary without those fields, an older one,
    never gets "ended"). "shorter" only when both lengths are exact (C36b). At the end of the window
    only when the last counted interval reached it; else at that interval, which ended before the
    window did."""
    def f(k):
        return d.get(f"{path}_stall_{k}")
    tail, last, end = f("tail_s"), f("tail_to"), d.get("to")
    if last is None and f("ongoing"):  # a summary without the tail's span (older): the path's own cutoff
        # (C43); the shared counted_to is the publish counter's, never the consume path's
        last = d.get(f"{path}_counted_to", d.get("counted_to") if path == "publish" else None)
    at = (f"at the last counted second, {end - last:.1f} s before the end of the {where} (the rest of it straddles "
          "the edge and is not counted)" if last is not None and end is not None and end - last > 1e-6
          else f"at the end of the {where}" if last is not None or not f("ongoing")
          else f"at the last counted interval of the {where} (where that was is not recorded)")
    if f("ongoing"):
        return f"still stalled {at}"
    if f("s") is None:
        return ""
    gaps = ("seconds that counted nothing with whether work was pending not known, or whose counter was not "
            "counted")
    if (tail or 0) > 0:
        if f("ended") is True and f("tail_separate") is True:
            # C36b: lengths are compared only when both are counted exactly; with a gap next to the
            # tail, or the longest only a lower bound, either may be the longer one
            if f("tail_lower_bound"):
                return (f"that stall ended; another stall, of at least {fs(tail)}, was still going {at} (an evidence "
                        "gap lies directly before it, so it may have begun earlier: which of the two was longer is "
                        "not known)")
            if f("lower_bound"):
                return f"that stall ended; another stall, of {fs(tail)}, was still going {at}"
            return f"that stall ended; a shorter one of {fs(tail)} was still going {at}"
        # only gaps between them: the tail may have begun before them (an older summary: as recorded)
        least = "at least " if f("tail_lower_bound") or (f("tail_separate") is None
                                                          and f"{path}_stall_tail_separate" in d) else ""
        between = (f"only evidence gaps ({gaps}) lie between it and the longest one"
                   if f("tail_separate") is None and f"{path}_stall_tail_separate" in d
                   else "nothing recorded says whether anything measured lies between it and the longest one")
        return (f"a stall of {least}{fs(tail)} was still going {at}; {between}, so whether the longest stall ended or continued "
                "through the unknown interval is not known")
    if f("ongoing") is None and f("lower_bound"):
        return (f"only evidence gaps followed it ({gaps}): whether it ended or continued through the unknown "
                "interval is not known")
    if tail is None and f"{path}_stall_tail_s" in d:
        return "whether a stall was still going at the last interval is not known (it is an evidence gap)"
    return ""


def stall_phrase(d: dict) -> str:
    """The publish stall in words: the whole workload's, then one partition's, which a stall of
    part of the traffic leaves at zero for the whole (the other partitions kept acknowledging)."""
    ps, pk = d.get("partition_silence"), d.get("peak_inflight")
    st = stall_args(d, "publish")
    whole = (f"the longest publish stall (no ack on any partition) was {stall_bound(*st)}"
             if st[0] is not None else
             f"the longest publish stall is {stall_bound(*st)}" if stall_gaps(*st[2:]) else
             "the longest publish stall is not known (no counter interval was counted in the window)")
    if ps is None or ps.get("partition") is None:
        return whole
    one = (f"partition {ps['partition']} went {silence_s(ps)} without an ack"
           f"{' and was still silent at the end of the window' if ps['ongoing'] else ''}")
    return f"{whole}; {one}" + (f", with up to {pk} sends in flight" if isinstance(pk, (int, float)) else "")


def window_length(d: dict, name="", wall=False) -> str:
    """"N s <name> window", or, where its length is not known (span_s null: its bounds are out of
    order), "<name> window (its length is not known: ...)"; never a clamped 0. wall: its wall
    extent (extent(), C56), the length covered_s is set against."""
    w = f"{name} window" if name else "window"
    v = extent(d) if wall else num(d.get("span_s"))
    return (f"{v} s {w}" if v is not None
            else f"{w} (its length is not known: its wall-clock bounds are out of order)")


def uncounted_note(d: dict) -> str:
    """The note of the uncounted-time measurement (C44): its stretches, and its two parts where the
    record has them (an older record's counter_gap_s is the between part only)."""
    n = d.get("counter_gaps_n")
    head = f"{n} stretches no interval counted; a stall is never measured across one"
    if "edge_gap_s" not in d:
        return head + "; the window's uncounted ends are not included (an older record)"
    return (head + f"; {fs(d.get('between_gap_s'))} between counter intervals, {fs(d.get('edge_gap_s'))} at the "
            "window's ends (before its first and after its last counted interval)")


def traffic_items(d: dict, label="during") -> list:
    rebuilt = "about: rebuilt from per-second rates (no exact counts kept)" if d.get("approx") else ""
    ps = d.get("partition_silence") or {}
    return [item(f"publish acks ({label})", d["acked"], "", rebuilt),
            item(f"publish errors ({label})", d["errors"], "", rebuilt),
            item(f"longest publish stall ({label}: sends pending, none acknowledged)", d["publish_stall_s"], "s",
                 "; ".join(x for x in (ongoing_phrase(d), stall_note(*stall_args(d, "publish")[1:],
                                                                     s=d.get("publish_stall_s"))) if x)),
            item(f"longest silence on one partition ({label}: no ack on it)", ps.get("s"), "s", silence_note(d)),
            item(f"peak sends in flight ({label})", d.get("peak_inflight"), "",
                 "sends handed to the client and not yet answered, at the lab's 1 s readings"),
            item(f"messages received ({label})", d["recv"], "", rebuilt),
            item(f"receive errors ({label})", d["recv_errors"], "", rebuilt),
            item(f"longest consume stall ({label}: backlog, nothing received)", d["consume_stall_s"], "s",
                 "; ".join(x for x in (ongoing_phrase(d, path="consume"),
                                       stall_note(*stall_args(d, "consume")[1:], s=d.get("consume_stall_s")))
                           if x)),
            item(f"publish latency p50 ({label})", d["publish_ms"]["p50"], "ms", f"{of_n(d['publish_ms'])} acknowledged "
                 "sends"),
            item(f"publish latency p99 ({label})", d["publish_ms"]["p99"], "ms"),
            item(f"slowest acknowledged send ({label})", d["publish_ms"].get("max"), "ms",
                 "send to acknowledgement, of every send acknowledged in the window"),
            item(f"seconds of client counters ({label})", d.get("covered_s"), "s",
                 f"of the {window_length(d, wall=True)}; {d.get('counted_as', WINDOW_SEMANTICS)}"
                 + (f"; {d['unplaced']} counter intervals measured in it have no known start or length and are "
                    "placed in no window" if d.get("unplaced") else "")),
            item(f"uncounted time in the window ({label}: between counter intervals and at its ends)",
                 d.get("counter_gap_s"), "s", uncounted_note(d)),
            item(f"counter seconds with a wall-clock step ({label}, attributed to no window)",
                 d.get("clock_step_unattributed_s"), "s",
                 f"{d.get('clock_step_intervals')} intervals whose wall and monotonic lengths differ by more than "
                 f"{STEP_POINT_S} s, with an endpoint in the window: their counts are not placed in any window"
                 + ("; their total length is not known (some have no measured length)"
                    if d.get("clock_step_unattributed_s") is None and d.get("clock_step_intervals") else "")),
            item(f"unattributed at the window edges ({label})", (d.get("edge") or {}).get("acked"), "acks",
                 f"{(d.get('edge') or {}).get('seconds')} straddling seconds, "
                 f"{(d.get('edge') or {}).get('recv')} messages received in them")]


def quiet(m: Measure):
    b = m.summary("baseline")
    if b["acked"] is None:
        return inconclusive("no counter interval of the lab's clients was counted inside the baseline")
    if b["acked"] < 5:
        return inconclusive(f"only {qty(b, 'acked')} sends were acknowledged in the baseline: too little traffic to "
                            "compare")
    return None


def gaps(m: Measure, names=("baseline", "during")) -> str:
    """Why the lab's own per-second counters do not cover a window, or ''. Only intervals wholly
    inside it count: a second straddling an edge is attributed to neither side, so it covers
    nothing. A window with no counted interval at all is never covered, however short."""
    out = []
    for k in names:
        d = m.summary(k)
        if not d["seconds"] or not d["covered_s"]:
            out.append(f"no counter interval of the lab's clients lies wholly inside the {window_length(d, k)}"
                       + (f" ({d['edge']['seconds']} straddle its edges and are attributed to neither side)"
                          if (d.get("edge") or {}).get("seconds") else ""))
        elif extent(d) is None:
            out.append(f"the lab's own counters cover {d['covered_s']} s of the {window_length(d, k, wall=True)}")
        elif extent(d) >= 2 and d["covered_s"] < 0.8 * extent(d) - 1:  # one clock (C56): the wall extent
            out.append(f"the lab's own counters cover {d['covered_s']} of the {extent(d)} s {k} window")
    return "; ".join(out)


def session_phrase(gone, t0, t1):
    last, at, read = gone
    if at is not None:
        return f"its ZooKeeper registration was gone {at - t0:.1f} s after (last seen {last - t0:+.1f} s)"
    if last is None:
        return ("its ZooKeeper registration could not be read" if read is None else
                "it was not seen registered in any fresh ZooKeeper read")
    return (f"its ZooKeeper registration was still present at the last fresh ZooKeeper read, "
            f"{t1 - read:.0f} s before the fault's verified window ended")


def grace_phrase(m: Measure, grace: dict) -> str:
    """The acks on an older ledger kept apart as possible callback timing (within STALE_GRACE of a
    newer ledger's first ack): they arrived, so they are named, never denied; '' when none."""
    out = []
    if grace:
        out.append(f"{sum(grace.values())} acknowledgements on an older ledger did arrive within {STALE_GRACE:.0f} s "
                   f"of a newer ledger's first acknowledgement for the same partition ({grace}); they are not counted "
                   "as writes to a superseded ledger, because an order that close may be the client's callback "
                   "timing rather than the server's")
    if m.dropped.get("stale grace ack times"):
        out.append(f"the times of {m.dropped['stale grace ack times']} acknowledgements on an older ledger within "
                   f"that {STALE_GRACE:.0f} s were not kept, so whether more fell in the window is not known")
    return "; ".join(out)


def stale_phrase(m: Measure, stale: dict, d: dict, grace: dict | None = None) -> str:
    """Acks on an older ledger after a newer one in the window, in words. Only those more than
    STALE_GRACE after the newer ledger's first ack are counted; those within it are named apart
    (grace_phrase): the text never says none arrived when one did."""
    g = grace_phrase(m, grace or {})
    tail = f"; {g}" if g else ""
    if stale:
        return (f"acknowledgements on an older ledger more than {STALE_GRACE:.0f} s after a newer one had been "
                f"acknowledged: {stale}{tail}")
    if m.dropped.get("stale ack times"):
        return (f"whether acknowledgements on an older ledger fell in the window is not known (the times of "
                f"{m.dropped['stale ack times']} such acks were not kept){tail}")
    if m.dropped.get("ack ledgers"):
        return (f"acknowledgements on older ledgers could not all be checked ({m.dropped['ack ledgers']} acks on "
                f"ledgers past the 32 tracked per partition were not tracked){tail}")
    if not d["acked"]:
        return ("no send was counted acknowledged in the window, so none could be checked for a superseded ledger"
                + tail)
    return (f"no acknowledgement arrived on an older ledger more than {STALE_GRACE:.0f} s after a newer one was first "
            f"acknowledged for the same partition ({qty(d, 'acked')} acknowledged in the window){tail}")


def judge_broker(verb):
    def judge(m: Measure):
        if q := quiet(m):
            return q
        t, t0, d = m.t, m.marks["inject"], m.summary("during")
        w0, w1 = m.win("during")  # the fault's verified lifetime: every judgement below is placed in it
        if m.stale_frac("admin") > 1 / 3:
            return inconclusive(f"the admin API readings were stale for {m.stale_frac('admin'):.0%} of the observed "
                                "seconds, so who owned what is not known", traffic_items(d))
        ho = handover(m.samples, t["name"], t["partitions"], w0, w1)
        h = ho["at"]
        gone = reg_gone(m.samples, t["name"], w0, w1)
        mc = owner_move_counts(m.samples, w0, w1)
        moves = mc["inside"]
        stale = m.stale_acks(w0, w1)
        ongoing = ongoing_phrase(d, "verified window")
        bits = [(f"after {verb.format(t['name'])} (it owned partitions {t['partitions']}) {stall_phrase(d)}"
                 f"{', ' + ongoing if ongoing else ''}"),
                f"{qty(d, 'errors')} publish errors (timeouts included)", moves_phrase(mc),
                handover_phrase(ho, t0, m.span("during"))]
        grace = m.grace_acks(w0, w1)
        bits += [session_phrase(gone, t0, w1), stale_phrase(m, stale, d, grace)]
        unlocked, undated = claimed_unlocked(m.samples, t["name"], w0, w1)
        if unlocked:
            bits.append(f"it was observed claiming partitions {unlocked} "
                        f"{holders_phrase(unlocked_holders(m.samples, t['name'], unlocked, w0, w1))}")
        if undated:
            bits.append(f"it was shown claiming partitions {undated} without the lock in readings whose claim or lock "
                        "read is not timed inside the window (not counted either way)")
        items = traffic_items(d) + [
            item("owner changes placed inside the window", moves, "", "between readings that showed both owners holding the lock"),
            item("owner changes straddling the window's start", mc["straddling"], "",
                 "old owner last read before the verified window, new owner first read in it"),
            item("partitions it claimed without the lock", unlocked),
            item("all its partitions observed owned elsewhere after", None if h is None else shown(h - t0, 1), "s",
                 "" if h is not None or ho["unresolved"] is None else
                 "seen, but with a claim or lock read not timed inside the window: when they moved is unresolved"),
            item("its ZooKeeper registration gone after", None if gone[1] is None else shown(gone[1] - t0, 1), "s"),
            item("acks on a superseded ledger (per partition)", stale, "",
                 f"after a {STALE_GRACE:.0f} s grace" + (f"; {m.dropped['ack ledgers']} acks not tracked"
                                                        if m.dropped.get("ack ledgers") else "")),
            item(f"acks on an older ledger within the {STALE_GRACE:.0f} s grace (per partition)", grace, "",
                 "arrived, but not counted as superseded-ledger writes: that close an order may be callback timing"
                 + (f"; the times of {m.dropped['stale grace ack times']} were not kept"
                    if m.dropped.get("stale grace ack times") else ""))]
        if m.run.spec.probe:
            bits.append(probe_phrase(m, h, w1))
        return "measured", "Measured: " + "; ".join(bits) + ".", items
    return judge


def handover_phrase(ho: dict, t0, span) -> str:
    if ho["at"] is not None:
        return (f"all its partitions were observed owned by other brokers holding their ZooKeeper locks "
                f"{ho['at'] - t0:.1f} s after")
    if ho["unresolved"] is not None:
        return (f"its partitions were shown owned by other brokers holding their ZooKeeper locks in an admin reading "
                f"{ho['unresolved'] - t0:.1f} s after, but an owner's claim or a lock in it was read outside the "
                f"fault's verified window or is not timed, so when they moved is unresolved; they were not all "
                f"observed owned elsewhere on reads timed inside the {span:.0f} s verified")
    return (f"its partitions were not all observed owned by other brokers holding their ZooKeeper locks in the "
            f"{span:.0f} s the fault was verified in place")


def probe_answers(m: Measure, h, t1) -> tuple[list, list]:
    """(probes asked at or after the takeover that completed by the end of the window, those the
    broker answered). A probe asked before the takeover, or answered after the window, says
    nothing about the broker inside it."""
    asked = [p for p in m.probes if h is not None and p["t"] >= h and p.get("done") is not None and p["done"] <= t1]
    return asked, [p for p in asked if isinstance(p.get("owned"), list)]


def probe_phrase(m, h, t1) -> str:
    """What the target broker itself said it owned, asked directly, after the takeover."""
    if h is None:
        return "no takeover was observed, so the broker was not checked for overlapping ownership"
    asked, ok = probe_answers(m, h, t1)
    if not ok:
        return f"after the takeover {m.t['name']} did not answer when asked what it owns ({len(asked)} tries)"
    overlap = sorted({b for p in ok for b in p["owned"] if b in m.t["part_bundles"]})
    if overlap:
        return (f"after the takeover {m.t['name']}, asked directly, still reported owning {overlap} "
                f"({len(ok)} answers): two brokers reported owning the same bundles")
    return (f"after the takeover {m.t['name']}, asked directly {len(ok)} times, reported owning none of the bundles "
            "of its old partitions")


def judge_isolation(m: Measure):
    """Fencing is claimed only with all of, observed between the injection and the restore: its
    registration znode absent (which is not its session ending: a session can outlive its
    registration, and the lab does not track the original session id to its end, so session expiry
    is never claimed), its ownership znodes held by other brokers' sessions, every partition owned
    elsewhere with the lock, each acknowledged on a newer ledger after that takeover, no ack on an
    older ledger more than STALE_GRACE after a newer one's first ack in the window (and every such
    ack's time kept), and the broker itself, asked after the takeover and answering before the
    restore, not reporting its old bundles. Anything not observed is listed as missing. Acks on an
    older ledger within the grace are not counted against fencing (that close an order may be
    callback timing) but are named in the text and the measurements, never denied."""
    outcome, text, items = judge_broker("cutting {} off from ZooKeeper")(m)
    if outcome != "measured":
        return outcome, text, items
    t, t0 = m.t, m.marks["inject"]
    w0, w1 = m.win("during")  # the fault's verified lifetime
    h = handover_at(m.samples, t["name"], t["partitions"], w0, w1)
    gone = reg_gone(m.samples, t["name"], w0, w1)
    znodes = znodes_moved_at(m.samples, t["name"], t["part_bundles"], w0, w1)
    newer = m.new_ledger_acks(t["partitions"], w0, w1, before=t0)
    after_h = m.new_ledger_acks(t["partitions"], w0, w1, after=h, before=t0) if h is not None else dict.fromkeys(newer)
    unread = [p for p in t["partitions"] if (t.get("ledgers") or {}).get(p) is None]
    unlocked, undated = claimed_unlocked(m.samples, t["name"], h, w1) if h is not None else ([], [])
    asked, probes = probe_answers(m, h, w1)
    stale = m.stale_acks(w0, w1)
    grace = m.grace_acks(w0, w1)
    reasons = []
    if gone[1] is None:
        reasons.append("its ZooKeeper registration was not observed absent")
    if znodes is None:
        reasons.append("the ownership znodes of its partitions' bundles were not observed held by another broker's "
                       "session while its own registration was absent")
    if h is None:
        reasons.append("its partitions were not all observed owned by another broker")
    if unread:
        reasons.append(f"the ledger partitions {unread} wrote before the fault was not read (fresh, OPEN, without "
                       "error), so a newer one cannot be told apart")
    missing = [p for p, v in after_h.items() if not v and p not in unread]
    if missing:
        reasons.append(f"no ack on a newer ledger after the takeover and within the fault's verified window for "
                       f"partitions {missing}")
    if stale:
        reasons.append(f"acks on older ledgers more than {STALE_GRACE:.0f} s after newer ones: {stale}")
    if m.dropped.get("ack ledgers"):
        reasons.append(f"{m.dropped['ack ledgers']} acks on ledgers past the 32 tracked per partition were not "
                       "checked for a superseded ledger")
    if m.dropped.get("stale ack times"):
        reasons.append(f"the times of {m.dropped['stale ack times']} acks on an older ledger were not kept, so "
                       "whether they fell in the window is not known")
    if unlocked:
        reasons.append(f"after the takeover it was observed claiming partitions {unlocked} without the lock")
    if undated:
        reasons.append(f"it was shown claiming partitions {undated} without the lock with a claim or lock read not "
                       "timed after the takeover, so whether it claimed them after the takeover is not known")
    if h is not None and not probes:
        reasons.append(f"the isolated broker gave no answer, after the takeover, to what it owns ({len(asked)} asked)")
    if any(set(p["owned"]) & set(t["part_bundles"]) for p in probes):
        reasons.append("the isolated broker still reported owning its old bundles")
    items += [item("ownership znodes held by other brokers' sessions after",
                   None if znodes is None else shown(znodes - t0, 1), "s"),
              item("first ack on a newer ledger, per partition (s after isolation)",
                   {str(p): None if v is None else shown(v - t0, 1) for p, v in newer.items()}),
              item("first ack on a newer ledger after the takeover, per partition (s after isolation)",
                   {str(p): None if v is None else shown(v - t0, 1) for p, v in after_h.items()}),
              item("answers from the isolated broker after the takeover", len(probes), "",
                   f"of {len(asked)} asked after the takeover and answered within the fault's verified window")]
    if reasons:
        return "measured", text + " Fencing not established: " + "; ".join(reasons) + ".", items
    g = grace_phrase(m, grace)
    return "measured", (text + " Fencing evidence: while the fault was verified in place, its ZooKeeper registration was "
                        "absent (whether its original session ended is not observed: a session can outlive its "
                        "registration) and its bundles' "
                        "ownership znodes were held by other brokers' sessions, every partition it owned was owned by "
                        "another broker holding the lock and then acknowledged on a newer ledger, no acknowledgement "
                        f"on an older ledger arrived more than {STALE_GRACE:.0f} s after a newer one's first "
                        "acknowledgement in the window, and the broker itself, asked "
                        f"{len(probes)} times after the takeover, answered within that window reporting none of its "
                        "old bundles" + (f". That evidence excludes what the grace kept apart: {g}" if g else "")
                        + "."), items


def znodes_moved_at(samples, name, bundles, t0, t1=None):
    """First fresh ZooKeeper dump read in (t0, t1] in which `name` has no registration and every one
    of `bundles` is held by another broker's session. A missing registration is not shown to be an
    ended session: the original session may still hold other znodes or none."""
    for s in samples:
        if not bundles or not regs_fresh(s) or not within(s["zk"]["regs_at"], t0, t1):
            continue
        regs = s["zk"]["regs"]
        others = {b for k, v in regs.items() if k != name for b in v.get("bundles") or []}
        if name not in regs and set(bundles) <= others:
            return s["zk"]["regs_at"]
    return None


def open_ensembles(s, parts, t0, t1=None):
    """(when, {partition: ensemble}) from sample s if, for every one of `parts`, the newest ledger
    was read OPEN, with its ensemble and without error, by a read that both started and completed
    in (t0, t1] and is no older than LEDGER_FRESH_S at the reading, drawn from a catalog listing that
    is current and complete at that reading (part_catalog_ok: a failed, old or incomplete listing
    never shows the newest ledger, audit round 17, finding 4); else None. `when` is the latest
    of those completions. A read that started before t0 (or completed after t1) spans the window's
    edge: it is evidence for neither side, so it decides nothing."""
    if not parts or not fresh(s, "ledger metadata"):
        return None
    st, got, ats = parts_of(s), {}, []
    for n in parts:
        p = st.get(n)
        if p is None or p[P_LEDGER] is None or p[P_ENS] is None or col(p, P_LSTATE) != "OPEN" or col(p, P_LERR) \
                or not part_fresh(p, P_LREAD_AGE, P_LREAD, s["t"], LEDGER_FRESH_S) \
                or not part_catalog_ok(p, s["t"]) \
                or not all_within((col(p, P_LSTART), col(p, P_LREAD)), t0, t1) or col(p, P_LSTART) > col(p, P_LREAD):
            return None
        got[n] = p[P_ENS]
        ats.append(col(p, P_LREAD))
    return max(ats), got


def ensemble_watch(samples, name, parts, t0, t1=None) -> dict:
    """From complete open-ensemble reads (open_ensembles) in (t0, t1]: when `name` was first out
    of all of them, or else the last such read that still had it, and which partitions. A read
    missing any partition, or showing a ledger not OPEN, decides nothing."""
    reads, last_in, holding, seen = 0, None, [], set()
    for s in samples:
        got = open_ensembles(s, parts, t0, t1)
        if got is None or got[0] in seen:
            continue
        seen.add(got[0])
        at, ens = got
        reads += 1
        held = [n for n in parts if name in ens[n]]
        if not held:
            return {"out_at": at, "reads": reads, "last_in": last_in, "holding": []}
        last_in, holding = at, held
    return {"out_at": None, "reads": reads, "last_in": last_in, "holding": holding}


def replaced_at(m, t0, t1=None):
    return ensemble_watch(m.samples, m.t["name"], m.t["partitions"], t0, t1)["out_at"]


def ensemble_phrase(w: dict, name, parts, t0, t1) -> str:
    if w["out_at"] is not None:
        return f"{name} was out of every open ensemble that had it {w['out_at'] - t0:.1f} s after"
    if not w["reads"]:
        return (f"its replacement was not observed: no fresh, error-free ledger metadata read that started and "
                f"completed in the fault's verified window showed an OPEN newest ledger for every one of partitions {parts}")
    return (f"its replacement was not observed: the last complete ledger metadata read, {t1 - w['last_in']:.0f} s "
            f"before the fault's verified window ended, still had {name} in the ensembles of the OPEN ledgers of partitions "
            f"{w['holding']} ({w['reads']} complete reads)")


def judge_bookie(m: Measure):
    if q := quiet(m):
        return q
    t, t0, d = m.t, m.marks["inject"], m.summary("during")
    w0, w1 = m.win("during")
    w = ensemble_watch(m.samples, t["name"], t["partitions"], w0, w1)
    bits = [f"after killing {t['name']} (in the ensembles of partitions {t['partitions']}) {stall_phrase(d)}",
            f"{qty(d, 'errors')} publish errors, {qty(d, 'recv_errors')} receive errors",
            f"{qty(d, 'acked')} sends acknowledged", ensemble_phrase(w, t["name"], t["partitions"], t0, w1)]
    return "measured", "Measured: " + "; ".join(bits) + ".", traffic_items(d) + [
        item("out of every open ensemble after", None if w["out_at"] is None else shown(w["out_at"] - t0, 1), "s"),
        item("complete ledger metadata reads in the window", w["reads"])]


def quorum_said(q: dict) -> str:
    """The write path's E, Qw and Qa in words, bound to the ledger they were read from."""
    led = q.get("ledgers")
    src = (f"the same in each of the {len(set(led.values()))} open ledgers of partitions {q.get('partitions')}, "
           "each read from its own metadata" if isinstance(led, dict) and len(set(led.values())) > 1 else
           f"ledger {q.get('ledger')}, the open ledger of partitions {q.get('partitions')}")
    out = f"E={q['E']}, Qw={q['Qw']}, Qa={q['Qa']} ({src}"
    if q.get("not_read"):
        out += f"; the quorums of partitions {q['not_read']}'s ledgers were not read and may differ"
    return out + ")"


def judge_slow_bookie(m: Measure):
    if q := quiet(m):
        return q
    t = m.t
    ph = {k: m.summary(k) for k in ("baseline", "during", "after")}
    short = [k for k, v in ph.items() if v["publish_ms"]["kept"] < 50]
    q = t.get("quorum")
    q = q if isinstance(q, dict) and q.get("partitions") and all(q.get(k) for k in ("E", "Qw", "Qa")) else None
    items = [item(f"publish latency {p} ({k})", v["publish_ms"][p], "ms",
                  f"{of_n(v['publish_ms'])} acknowledged sends")
             for k, v in ph.items() for p in ("p50", "p99")]
    items += [item("ensemble / write quorum / ack quorum", None if q is None else f"E={q['E']} Qw={q['Qw']} Qa={q['Qa']}",
                   "", "not bound to an open ledger whose ensemble holds the target" if q is None else
                   quorum_said(q)),
              item("publish errors (during)", ph["during"]["errors"])]
    if short:
        return inconclusive(f"fewer than 50 acknowledged sends in the {', '.join(short)} window", items)
    if q is None:
        return inconclusive("the write and ack quorum of an open ledger whose ensemble holds the target was not read, "
                            "so what the delay acts on is not known", items)
    lat = {k: v["publish_ms"] for k, v in ph.items()}
    t0, (w0, w1) = m.marks["inject"], m.win("during")
    w = ensemble_watch(m.samples, t["name"], t["partitions"], w0, w1)
    ens = (f"{t['name']} left every open ensemble that had it, as read from ledger metadata" if w["out_at"] is not None
           else ensemble_phrase(w, t["name"], t["partitions"], t0, w1))
    return "measured", (f"Measured: with a {t['delay_ms']} ms delay"
                        f"{' (jitter ' + str(t['jitter_ms']) + ' ms)' if t.get('jitter_ms') else ''} on every packet "
                        f"{t['name']} sends (as the ops helper reported applying it) and {quorum_said(q)}, publish p50 "
                        f"was {lat['baseline']['p50']} / {lat['during']['p50']} / {lat['after']['p50']} ms and p99 "
                        f"{lat['baseline']['p99']} / {lat['during']['p99']} / {lat['after']['p99']} ms (before / during / "
                        f"after); {qty(ph['during'], 'errors')} publish errors; {ens}."), items


def zk_outage(samples, t0, t1=None) -> tuple:
    """From the members' own qualified evidence observed in (t0, t1] (quorum_seen: each member's
    fresh, error-free read or current process-down evidence; never the collector's composite):
    (first without a quorum, first with one again after that, last without one before that), each
    the time of the observation that completed that evidence. Unknown evidence is neither."""
    lost = back = last_down = None
    for s in samples:
        q, at = quorum_seen(s["zk"].get("mem"), t0, t1)
        if at is None or (last_down is not None and at <= last_down):
            continue
        if q is False:
            lost = at if lost is None else lost
            last_down = at
        elif q is True and lost is not None:
            back = at
            break
    return lost, back, last_down


def judge_zk(m: Measure):
    """The quorum's loss is the fault's effect only where the members' own evidence inside their
    verified stop showed it; the quorum's return comes after the helper started them again, outside
    that window: it is reported as recovery, never as part of what the stop did. Traffic is counted
    only over counter intervals wholly inside the stretch with no quorum seen in the verified window;
    with none there, what clients saw is not measured."""
    if q := quiet(m):
        return q
    t0, (w0, w1) = m.marks["inject"], m.win("during")
    end = m.win("during", cut=False)[1]
    lost = zk_outage(m.samples, w0, w1)[0]
    if lost is None:
        return inconclusive("ZooKeeper was not observed without a quorum, from its members' own fresh readings, "
                            "while the members' stop was verified in place", traffic_items(m.summary("during")))
    _, back, last_down = zk_outage(m.samples, w0, end)  # the same loss; its return may come after the window
    upto = min(back, w1) if back is not None else w1
    ser = series_window(m.series, lost, upto) if upto > lost else []
    pst, cst = stall_runs(ser, "acked", in_flight), stall_runs(ser, "recv", unconsumed)
    stall, cstall = (pst or {}).get("s"), (cst or {}).get("s")
    pbound, cbound = stall_bound(*stall_dict_args(pst)), stall_bound(*stall_dict_args(cst))
    d = {k: total(ser, k) for k in ("acked", "recv", "errors", "recv_errors")}
    d["approx"] = approx(ser)
    outside = back is not None and back > w1
    if back is None:
        span = (f"from {lost - t0:.0f} s after the stop and was not observed back before the restore (last read "
                f"without a quorum {last_down - lost:.0f} s after the first)")
    elif outside:
        span = (f"from {lost - t0:.0f} s after the stop; it was observed back {back - t0:.0f} s after the stop, after "
                f"the last read-back that verified the members stopped (+{w1 - t0:.0f} s): that return is recovery "
                "after the fault, not part of its verified effect")
    else:
        span = f"for {back - lost:.0f} s, from the first fresh reading without one to the first with one again"
    items = [
        item("no quorum from (s after the stop)", shown(lost - t0, 1), "s",
             "the members' own evidence first showed no majority could serve"),
        item("quorum back after (s after the stop)", None if back is None else shown(back - t0, 1), "s",
             "recovery: after the fault's verified window" if outside else ""),
        item("no quorum for", None if back is None else shown(back - lost, 1), "s",
             "includes recovery after the fault's verified window" if outside else ""),
        item("no-quorum stretch inside the verified window", shown(max(0.0, upto - lost), 1), "s"),
        item("seconds counted while no quorum (inside the verified window)", covered(ser), "s",
             "counter intervals wholly inside the stretch"),
        item("acks while no quorum", d["acked"]), item("received while no quorum", d["recv"]),
        item("publish errors while no quorum", d["errors"]), item("receive errors while no quorum", d["recv_errors"]),
        item("longest publish stall while no quorum", stall, "s",
             stall_note(*stall_dict_args(pst)[1:], s=stall)),
        item("longest consume stall while no quorum", cstall, "s",
             stall_note(*stall_dict_args(cst)[1:], s=cstall))]
    if not any(known(p) for p in ser):
        return inconclusive(f"ZooKeeper had no quorum {span}, but no counter interval of the lab's clients lies "
                            f"wholly inside the {max(0.0, upto - lost):.1f} s stretch without one inside the verified "
                            "window, so what the clients saw then is not measured", items)
    return "measured", (f"Measured: ZooKeeper had no quorum {span} (1 s sampling); while no quorum was seen inside "
                        f"the verified window ({upto - lost:.0f} s, {covered(ser)} s of it counted), {qty(d, 'acked')} "
                        f"sends were acknowledged and {qty(d, 'recv')} messages received, with {qty(d, 'errors')} "
                        f"publish and {qty(d, 'recv_errors')} receive errors; longest publish stall {pbound}, "
                        f"consume stall {cbound}."), items


# C46: unload requests in the lab's event log. A current record's event carries the structured
# action; older records only the text, in one of two historical forms: "unloaded namespace|partition
# ..." (before round 13: emitted once the admin API had answered without error) and "unload of
# namespace|partition ... accepted by the admin API ..." (round 13).
_UNLOAD_TEXT = (re.compile(r"unloaded (namespace|partition)\b"),
                re.compile(r"unload of (namespace|partition)\b.*\baccepted by the admin API\b", re.S))


def unload_action(e: dict) -> dict | None:
    """The unload request an event records (contract C46), or None when it records none:
    {"scope", "target", "accepted" (True / False / None: no answer, so whether it arrived is not
    known), "status", "from" ("action" or "text")}. The structured action decides whenever the event
    has one (an action of another kind is no unload, whatever msg says); only an event without one
    (an older record) is read from its text, whose two historical forms were each emitted only
    after the admin API accepted the request."""
    a = e.get("action")
    if "action" in e:
        if not isinstance(a, dict) or a.get("kind") != "unload":
            return None
        acc, st = a.get("accepted"), a.get("status")
        return {"scope": a.get("scope"), "target": a.get("target"),
                "accepted": acc if isinstance(acc, bool) else None,
                "status": st if isinstance(st, int) and not isinstance(st, bool) else None, "from": "action"}
    msg = e.get("msg")
    hit = next((r.match(msg) for r in _UNLOAD_TEXT if isinstance(msg, str) and r.match(msg)), None)
    return None if hit is None else {"scope": hit.group(1), "target": None, "accepted": True, "status": None,
                                     "from": "text"}


def unloads_phrase(unloads: list, lost=0) -> str:
    """The unload requests of a window in words: how many, and the admin API's answer to them (an
    answer is what it said, never an observation of what followed). lost: events the lab's bounded
    log no longer held, among which more may have been: then the count is a lower bound."""
    acc = sum(u["accepted"] is True for u in unloads)
    ref = sum(u["accepted"] is False for u in unloads)
    unk = sum(u["accepted"] is None for u in unloads)
    n = len(unloads)
    head = (f"at least {n} unload{'s' if n != 1 else ''} {'were' if n != 1 else 'was'} requested from the lab "
            f"({lost} of the lab's events in the run were no longer held, so more may have been)" if lost
            else f"{n} unload{'s' if n != 1 else ''} {'were' if n != 1 else 'was'} requested from the lab")
    parts = [x for x in (f"{acc} accepted by the admin API" if acc else "",
                         f"{ref} refused by it" if ref else "",
                         f"{unk} with no answer (whether {'it' if unk == 1 else 'they'} arrived is not known)"
                         if unk else "") if x]
    return head + (f": {', '.join(parts)}" if parts else "")


def judge_scale(m: Measure):
    t0, t1, before = m.marks["inject"], m.win("during")[1], {base_name(b) for b in m.t["brokers_before"]}
    joined = next(((obs_at(s, "admin"), b) for s in m.samples if within(obs_at(s, "admin"), t0, t1)
                   and fresh(s, "admin") for b in s["brokers"] if b not in before), None)
    if joined is None:
        return inconclusive("no new broker was observed joining on a fresh admin reading before the restore")
    tj, name = joined
    since = [s for s in m.samples if within(obs_at(s, "admin"), tj - 1e-9, t1)]
    read = [s for s in since if fresh(s, "admin")]
    first = next((max(owner_times(p, s)) for s in read for p in s["parts"]
                  if locked(p, s) and p[P_OWNER] == name and all_within(owner_times(p, s), t0, t1)), None)
    # the unloads counted over the interval the verdict names (finding 10): from the join to the
    # first observed ownership when there was one ("in between"), else to the end of observation
    end = t1 if first is None else first
    unloads = [u for e in m.events if isinstance(e, dict) and within(num(e.get("t")), tj - 1e-9, end)
               for u in [unload_action(e)] if u is not None]
    lost = getattr(m.run, "events_dropped", 0)
    asked = unloads_phrase(unloads, lost)
    span = ("between its joining and its first observed ownership" if first is not None else
            "between its joining and the end of observation")
    items = [item("joined after", shown(tj - t0, 1), "s"), item("first partition owned after joining",
                                                                 None if first is None else shown(first - tj, 1), "s"),
             item(f"unloads requested from the lab {span}", len(unloads) if not lost else None, "",
                  f"{asked} ({fs(shown(end - tj, 1))}: {span})"),
             item("fresh admin readings after it joined", len(read), "", f"of {len(since)} readings")]
    if first is None:
        if not read:
            return inconclusive(f"{name} joined {tj - t0:.0f} s after the scale-up, but no fresh admin reading followed "
                                "before the restore, so what it owned is not known", items)
        return "measured", (f"Measured: {name} joined {tj - t0:.0f} s after the scale-up and was not observed owning a "
                            f"partition with its ZooKeeper lock in the next {t1 - tj:.0f} s ({len(read)} of {len(since)} readings fresh; "
                            f"{asked} meanwhile)."), items
    return "measured", (f"Measured: {name} joined {tj - t0:.0f} s after the scale-up and was first observed owning a "
                        f"partition, with its ZooKeeper lock, {first - tj:.0f} s after joining; in between, {asked} (the load "
                        "shedder's own unloads are not visible here)."), items


def window_holes(d: dict) -> list:
    """The evidence holes of a window summary that no anomaly classification covers (contracts C42,
    C44), in words: uncounted time between counter intervals and at the window's ends (counter_gap_s:
    between_gap_s + edge_gap_s; an older record's counter_gap_s is the between part only), intervals
    measured in it that are placed in no window (unplaced), and counter intervals near it during
    which the wall clock stepped (clock_step_unattributed_s, or their count where their length is
    not known). Deliveries there were neither counted nor classified, and how many there were is not
    known. A field the summary does not carry (an older one) adds nothing here; coverage() covers
    what it knew. A null counter_gap_s is a hole unless counter_gaps_n is a number saying there were
    none (C42 parity with the page's winHoles: an absent or unusable count is taken as some)."""
    return [x for x in (*gap_holes(d), *other_holes(d)) if x]


def gap_holes(d: dict) -> tuple:
    """window_holes' uncounted time (C42, C44): (between counter intervals, at the window's ends),
    each "" when there is none."""
    gap_s = d.get("counter_gap_s")
    n = num(d.get("counter_gaps_n"))
    edge = num(d.get("edge_gap_s")) if "edge_gap_s" in d else 0
    between = d.get("between_gap_s") if "between_gap_s" in d else gap_s
    if gap_s is None and "counter_gap_s" in d and (n is None or n > 0):
        between_txt = (f"{fs(between)} between counter intervals that no interval counted" if (num(between) or 0) > 0
                       else f"{d.get('counter_gaps_n')} stretches of a length not known between counter intervals "
                            "that no interval counted" if n is not None
                       else "uncounted time between counter intervals, of a length not known")
    else:
        between_txt = (f"{fs(between)} between counter intervals that no interval counted"
                       if (num(between) or 0) > 0 else
                       # present but null (C56): uncounted time between intervals of a length not known,
                       # never none (audit round 16, finding 7)
                       "uncounted time between counter intervals, of a length not known"
                       if "between_gap_s" in d and between is None else "")
    edge_txt = (f"{fs(edge)} at the window's ends, before its first or after its last counted interval"
                if (edge or 0) > 0 else
                "uncounted time at the window's ends, of a length not known"
                if "edge_gap_s" in d and d["edge_gap_s"] is None else "")  # an invalid value: C56 doubt
    return between_txt, edge_txt


def other_holes(d: dict) -> list:
    """window_holes' holes other than uncounted time: clock-stepped and unplaced intervals."""
    steps, step_s, unplaced = d.get("clock_step_intervals"), d.get("clock_step_unattributed_s"), d.get("unplaced")
    # a count that is not a whole number >= 0 says nothing here (C56: it is invalid, named as doubt)
    steps = 0 if bad_value(steps, True) else steps
    unplaced = 0 if bad_value(unplaced, True) else unplaced
    step_s = 0 if bad_value(step_s) else step_s  # an invalid length likewise (never worded, never read as a hole)
    return [x for x in (
        (f"{steps} counter intervals near it during which the wall clock stepped (attributed to no window"
         + (", of a total length not known)" if step_s is None else f", {fs(step_s)})"))
        if (num(steps) or 0) > 0 or (num(step_s) or 0) > 0
        or (step_s is None and "clock_step_unattributed_s" in d) else "",
        f"{unplaced} counter intervals measured in it with no known start or length (placed in no window)"
        if (num(unplaced) or 0) > 0 else
        # present but null: how many were placed in no window is not known (C42 parity with winHoles)
        "counter intervals measured in it that may be placed in no window (how many is not known)"
        if unplaced is None and "unplaced" in d else "") if x]


def extent(d: dict):
    """C56: the window length to set covered_s (a wall union) against: its wall extent span_wall_s
    where the summary has it, else span_s (an older summary)."""
    return num(d.get("span_wall_s" if "span_wall_s" in d else "span_s"))


def counted_scope(d: dict) -> str:
    """C44: what the counted intervals of a window cover, "N s of the window's M s" (covered_s of
    its wall extent, C56, or span_s in an older summary; either not known said so)."""
    c, w = num(d.get("covered_s")), extent(d)
    cs = fs(c) if c is not None else "a length not known"
    return f"{cs} of the window's {fs(w)}" if w is not None else f"{cs} of the window, whose length is not known"


def not_checked(d: dict) -> str:
    """How many deliveries the anomaly classifier did not check over a window (C31), in words."""
    n, unk = d.get("unclassified"), d.get("unclassified_unknown_s")
    # unclassified_unknown_s None: some such interval has no measured length (not known, not none)
    over = "intervals of a total length not known" if unk is None and "unclassified_unknown_s" in d else fs(unk)
    parts = ([f"{n} deliveries not checked"] if n else []) + (
        [f"an unknown number of deliveries not checked over {over}"] if unk != 0 and "unclassified_unknown_s" in d
        else [])
    return "; ".join(parts)


def at_least(d: dict, k: str) -> str:
    """An anomaly total for a verdict: "at least N" when the classifier did not check every
    delivery of the window (C31), else qty()."""
    return f"at least {d.get(k)}" if d.get("anomalies_lower_bound") and d.get(k) is not None else qty(d, k)


def judge_order(m: Measure):
    """By first deliveries (`reordered`: a message first delivered after a later message of its
    conversation); late repeat deliveries (`dup_reordered`) are reported apart. Where the lab's
    classifier did not check every delivery of the window (C31: unclassified > 0, or its coverage
    unknown), the counts are lower bounds and no "none" is concluded."""
    d = m.summary("during")
    lb = d.get("anomalies_lower_bound")
    holes = window_holes(d)  # C42: they make the totals lower bounds too (summary)
    gap = "; ".join(x for x in (not_checked(d), "; ".join(
        f"deliveries in {h} were not counted or classified" for h in holes)) if x)
    # C38: how many deliveries were not checked, when that is a known count (None: not known; a hole
    # in the window holds a number of deliveries nobody counted)
    n_un = d.get("unclassified")
    unchecked = (0 if not lb else n_un if isinstance(n_un, int) and n_un > 0 and d.get("unclassified_unknown_s") == 0
                 and not holes else None)
    items = traffic_items(d) + [
        anomaly_item("first deliveries after a later message of the same conversation", d["reordered"], "", lb,
                     unchecked, gap),
        anomaly_item("repeat deliveries after a later message of the same conversation", d["dup_reordered"],
                     "a message delivered again late; not counted in the first-delivery order", lb, unchecked, gap),
        anomaly_item("duplicate deliveries", d["dups"], "", lb, unchecked, gap),
        item("deliveries the anomaly classifier did not check", d.get("unclassified"), "",
             "plus intervals of a total length not known whose classification coverage is not known"
             if d.get("unclassified_unknown_s") is None
             else f"plus {fs(d.get('unclassified_unknown_s'))} whose classification coverage is not known"
             if d.get("unclassified_unknown_s") else ""),
        item("seconds whose order counters were not read", d["reordered_unread_s"], "s",
             "not known: some of those intervals have no measured length" if d["reordered_unread_s"] is None else "")]
    late = (f"; {at_least(d, 'dup_reordered')} repeat deliveries also arrived after a later message"
            if d["dup_reordered"] else "")
    if d["reordered"]:
        return "measured", (f"Measured: with a Shared subscription {at_least(d, 'reordered')} of {qty(d, 'recv')} "
                            f"deliveries were first deliveries after a later message of the same conversation{late}"
                            + (f" ({gap})." if lb else ".")), items
    if (d["consume_stall_s"] or 0) > 10:
        return "measured", (f"Measured: consumers received nothing for "
                            f"{stall_bound(*stall_args(d, 'consume'))} "
                            "with a backlog."), items
    if d["reordered_unread_s"] != 0:  # None: unread intervals whose length was not measured
        return inconclusive(f"the order counters were not read for "
                            f"{fs(d['reordered_unread_s']) if d['reordered_unread_s'] is not None else 'intervals of a total length not known'}"
                            " of the window, and none out of order was seen in the rest", items)
    if lb and not_checked(d):
        return inconclusive(f"at least {d['reordered'] or 0} first deliveries after a later message; {gap}: the lab's "
                            "classifier did not check every delivery, so none out of order is not established", items)
    between, edge = gap_holes(d)
    inner = [x for x in (between, *other_holes(d)) if x]
    scope = counted_scope(d)
    if inner:
        # C31, C42: "none" needs classification evidence over the whole window; time nobody counted
        # inside it, or intervals placed in no window, have none
        return inconclusive(f"none first delivered out of order in the counted intervals ({scope}), but the window "
                            f"has {' and '.join(holes)}: deliveries there were not counted or classified, so none out "
                            "of order over the window is not established", items)
    if d.get("anomalies_flagged") or (lb and not edge and "anomalies_flagged" not in d):  # a point's own flag (C31)
        return inconclusive("none first delivered out of order in the counted intervals, but the lab marked some of "
                            "them as not fully checked for order, so none out of order is not established", items)
    if d["recv"] is not None and d["recv"] >= 300:
        if edge:
            # C44: only the window's ends are uncounted: the conclusion is about the counted intervals,
            # and says so; nothing is concluded about the ends
            return "measured", (f"Measured: in the counted intervals ({scope}), {qty(d, 'recv')} messages with a "
                                f"Shared subscription, none first delivered after a later message of the same "
                                f"conversation{late}; deliveries in {edge} were not counted or classified, so the "
                                "window's ends are not covered by this."), items
        return "measured", (f"Measured: {qty(d, 'recv')} messages with a Shared subscription, none first delivered "
                            f"after a later message of the same conversation{late}."), items
    return inconclusive(f"only {qty(d, 'recv')} messages arrived"
                        + (f" in the counted intervals ({scope})" if edge else "")
                        + ", none first delivered out of order: too few to tell", items)


def judge_backlog(m: Measure):
    """Backlog growth decides the verdict only from precise readings (C27): where any contributing
    point was the broker's estimate, or of unknown precision, the figures are reported as such and
    the verdict is inconclusive."""
    d = m.summary("during")
    t0, t1 = m.win("during")
    # every partition read of the start total within 3 s after the window opened, and of the end
    # total within 3 s before it closed: by the reads' own times (C28), not their publication
    ends = (d["backlog_start_t"] is not None and d["backlog_start_t"] - t0 <= 3
            and t1 - (d.get("backlog_end_from") if d.get("backlog_end_from") is not None else d["backlog_end_t"]) <= 3)
    growth = d["backlog_end"] - d["backlog_start"] if ends else None
    prec = d.get("backlog_precise")
    pnote = ("" if prec is True else "estimated by the broker (some readings not precise)" if prec is False
             else "precision unknown")
    undated = (f"; {d['backlog_undated']} published without their read times, not counted"
               if d.get("backlog_undated") else "")
    items = traffic_items(d) + [item("backlog growth", growth, "", f"{d['backlog_readings']} backlog readings (distinct "
                                     "admin reads, by the partitions' own read times)" + undated
                                     + (f"; {pnote}" if pnote else "")),
                                item("peak backlog", d["peak_backlog"], "", pnote),
                                item("peak producer pending", d["peak_inflight"])]
    if growth is None:
        return inconclusive("the subscription backlog was not read within 3 s of both the start and the end of the "
                            f"window, by the partitions' own read times ({d['backlog_readings']} readings{undated})",
                            items)
    if prec is not True:
        return inconclusive(f"the subscription backlog grew by {backlog_qty(growth, prec)} (peak "
                            f"{backlog_qty(d['peak_backlog'], prec)}), but "
                            + ("the broker reported some of those backlog readings as estimates" if prec is False else
                               "whether those backlog readings were precise is not known")
                            + ", so the growth is not a measurement", items)
    if growth <= 50 and (d["peak_inflight"] or 0) <= 500:
        return inconclusive(f"the consumers kept up (backlog {growth:+d}, producers peaked at {d['peak_inflight']} "
                            "pending)", items)
    return "measured", (f"Measured: with consumers spending {m.t['work_ms']} ms per message the subscription backlog "
                        f"grew by {growth} (peak {d['peak_backlog']}), while producers peaked at {d['peak_inflight']} "
                        "sends pending."), items


def judge_proxy(m: Measure):
    b, d = m.summary("baseline")["publish_ms"], m.summary("during")["publish_ms"]
    if (m.t or {}).get("from") == "proxy":  # started through the proxy, switched to direct
        b, d = d, b
    items = [item("publish p50 direct", b["p50"], "ms", of_n(b)),
             item("publish p50 via proxy", d["p50"], "ms", of_n(d)),
             item("publish p99 direct", b["p99"], "ms"), item("publish p99 via proxy", d["p99"], "ms")]
    if b["kept"] < 50 or d["kept"] < 50:
        return inconclusive("fewer than 50 acknowledged sends before or after the switch", items)
    return "measured", (f"Measured: publish p50 {b['p50']} ms direct and {d['p50']} ms through the proxy "
                        f"(p99 {b['p99']} and {d['p99']} ms; {b['kept']} and {d['kept']} sends)."), items


def done_broker(extra_s=0):
    def done(m: Measure):
        if not m.verified():  # nothing is placed until the fault is read back in place over an interval
            return None
        w0, w1 = m.win("during")
        h = handover_at(m.samples, m.t["name"], m.t["partitions"], w0, w1)
        if h and m.last_t() - h >= extra_s and flowing(m.series, h):
            return "every partition it owned observed owned elsewhere while the fault was verified, and acks flowing for 5 s"
        return None
    return done


def done_bookie(m: Measure):
    if not m.verified():
        return None
    r = replaced_at(m, *m.win("during"))
    return "out of every open ensemble while the fault was verified, and acks flowing for 5 s" \
        if r and flowing(m.series, r) else None


def done_zk(m: Measure):
    if not m.verified():
        return None
    w0, w1 = m.win("during")
    if zk_outage(m.samples, w0, w1)[0] is None:
        return None
    _, back, _ = zk_outage(m.samples, w0)
    return "quorum observed back and acks flowing for 5 s" if back and flowing(m.series, back) else None


def done_scale(m: Measure):
    before = {base_name(b) for b in m.t["brokers_before"]}
    for s in m.samples:
        if within(obs_at(s, "admin"), m.marks["inject"]) and fresh(s, "admin") and \
                any(locked(p, s) and p[P_OWNER] not in before and all_within(owner_times(p, s), m.marks["inject"])
                    for p in s["parts"]):
            return "the new broker owns a partition, with its lock"
    return None


def choose_workload(key, want, patch):
    def choose(r, params):
        cur = (r.get("workload") or {}).get(key)
        ok = cur == want
        full = {**patch, **{k: v for k, v in (params or {}).items() if k in WL_KEYS}}
        t = {"workload_before": {k: (r.get("workload") or {}).get(k) for k in full}, "patch": full, **full}
        return (t if ok else None), [check(f"workload {key} is {want}", ok, cur)]
    return choose


def choose_proxy(r, params):
    """Direct vs proxy from whichever mode the workload is in: the run switches to the other one
    (judge_proxy reads the baseline as the starting mode)."""
    cur = (r.get("workload") or {}).get("mode")
    ok = cur in ("direct", "proxy")
    if not ok:
        return None, [check("workload mode is direct or proxy", False, cur)]
    t, checks = choose_workload("mode", cur, {"mode": "proxy" if cur == "direct" else "direct"})(r, params)
    return {**t, "from": cur}, [check("workload mode is direct or proxy", True, cur)]


def choose_scale(r, params):
    b = sorted({base_name(x) for x in r.get("brokers") or []})  # names, not labels (C14)
    ok = 0 < len(b) < 4
    return ({"what": "broker", "brokers_before": b, "count": len(b)} if ok else None), [
        check("room for another broker (the lab runs at most 4)", ok, f"{len(b)} brokers")]


S = 20  # fault timer beyond the observation: the ops watchdog reverts it if the lab never does
SPECS = {s.id: s for s in (
    Spec("graceful", "Stop a broker gracefully",
         "You stop the busiest broker with a normal shutdown. What do producers see?",
         "the broker owning the most partitions", "docker stop (SIGTERM, 10 s grace)",
         choose_broker, fault("stop", 45 + S), undo_fault, broker_back, judge_broker("stopping {}"), 45,
         done=done_broker()),
    Spec("kill", "kill -9 a broker",
         "The busiest broker dies without warning. How long do its partitions stall?",
         "the broker owning the most partitions", "docker kill (SIGKILL)",
         choose_broker, fault("kill", 90 + S), undo_fault, broker_back, judge_broker("killing {}"), 90,
         done=done_broker()),
    Spec("scale", "Add a broker",
         "You add a broker. When does it start serving partitions?",
         "the broker set", "scale brokers up by one; scaled back down on restore",
         choose_scale, lambda t, p: {"kind": "ops", "path": "/op", "body": {"op": "scale", "what": "broker",
                                                                          "count": t["count"] + 1}},
         lambda t: {"kind": "ops", "path": "/op", "body": {"op": "scale", "what": "broker", "count": t["count"]}},
         scale_back,
         judge_scale, 120, done=done_scale, read_back=False),
    Spec("bookie", "Lose a bookie",
         "A bookie in the open ledgers' ensembles dies. What do clients see?",
         "the bookie in the most open-ledger ensembles", "docker kill (SIGKILL)",
         choose_bookie, fault("kill", 45 + S), undo_fault, bookie_back, judge_bookie, 45, done=done_bookie),
    Spec("zk", "Lose ZooKeeper's quorum for 15 s",
         "Two of the three ZooKeeper members stop for 15 seconds. What happens to connected clients?",
         "ZooKeeper members 1 and 2", "docker stop for 15 s; the ops helper starts them again itself",
         lambda r, p: ({"what": "zookeeper", "members": [1, 2]}, []),
         lambda t, p: {"kind": "ops", "path": "/op", "body": {"op": "outage", "what": "zookeeper",
                                                              "members": t["members"], "seconds": 15}},
         lambda t: {"kind": "wait", "why": "the ops helper starts the members again after 15 s by itself"},
         zk_back, judge_zk, 40, done=done_zk, ends_itself=True),
    Spec("order", "Shared vs Key_Shared order",
         "Switch the subscription from Key_Shared to Shared. What happens to per-conversation order?",
         "the lab's own subscription",
         "workload sub_type Shared, at the run's rate and conversations (restarts the clients: a new epoch)",
         choose_workload("sub_type", "Key_Shared", {"sub_type": "Shared"}),
         lambda t, p: {"kind": "workload", "patch": t["patch"]},
         lambda t: {"kind": "workload", "patch": t["workload_before"]},
         workload_back, judge_order, 30, workload=True, reconcile_first=True, settle_s=2,
         params={"rate": (1, 500, 100), "conversations": (1, 200000, 200)}),
    Spec("backlog", "Slow consumers, backpressure",
         "Consumers spend work_ms per message while producers send at `rate` each, faster than the consumers can "
         "process. What fills up?",
         "the lab's own consumers", "workload work_ms and rate as the run's parameters",
         choose_workload("work_ms", 0, {"work_ms": 25}),
         lambda t, p: {"kind": "workload", "patch": t["patch"]},
         lambda t: {"kind": "workload", "patch": t["workload_before"]},
         workload_back, judge_backlog, 40, workload=True, part_readings=("backlog",),
         params={"rate": (1, 2000, 100), "work_ms": (1, 1000, 25)}),
    Spec("proxy", "Direct vs proxy",
         "Switch clients between connecting directly and through the proxy. What changes?",
         "the lab's own clients", "workload mode switched to the other of direct and proxy (restarts the clients: a new epoch)",
         choose_proxy,
         lambda t, p: {"kind": "workload", "patch": t["patch"]},
         lambda t: {"kind": "workload", "patch": t["workload_before"]},
         workload_back, judge_proxy, 30, baseline_s=20, workload=True, reconcile_first=True, settle_s=5,
         min_acks=50),
    Spec("freeze", "Freeze a broker",
         "The busiest broker is frozen (docker pause: the cgroup freezer suspends its processes; no signal is "
         "sent): its sockets stay open but it answers nothing. What do clients see, and does its ownership move?",
         "the broker owning the most partitions",
         "docker pause (the cgroup freezer suspends its processes, no signal sent) until restored",
         choose_broker, fault("pause", 60 + S), undo_fault, broker_back, judge_broker("freezing {}"), 60,
         done=done_broker(), probe=True),
    Spec("isolation", "Session isolation and ownership recovery",
         "The busiest broker can no longer reach ZooKeeper, while clients and bookies still reach it. What happens to "
         "its session and its partitions, and does it stop acknowledging writes once another broker takes over?",
         "the broker owning the most partitions",
         "drop every packet between it and the ZooKeeper members (network partition)",
         lambda r, p: choose_broker(r, p, need_bundles=True, need_ledgers=True),
         fault("partition", 75 + S, peers=["zookeeper"], action="DROP"), undo_fault,
         lambda s, t, since: broker_back(s, t, since, zk_reg=True), judge_isolation, 75, done=done_broker(15), probe=True),
    Spec("slow-bookie", "A slow bookie in the write path",
         "Every packet one bookie of the open ensembles sends is delayed. What happens to publish latency?",
         "the bookie in the most open-ledger ensembles", "tc netem delay on its packets",
         lambda r, p: choose_bookie(r, p, need_quorum=True), fault("delay", 30 + S), undo_fault, bookie_back,
         judge_slow_bookie, 30, params={"delay_ms": (1, 5000, 200), "jitter_ms": (0, 5000, 0)}, min_acks=50),
)}


# ---- persistence ------------------------------------------------------------------------------

class Store:
    """One JSON file per run under `root`. Unwritable: runs still work, kept in memory, and say so.

    `error` says why runs are not all on disk: the directory could not be written at start, or a
    run's save failed (cleared when that run is saved after all)."""

    def __init__(self, root: str, cap: int = HISTORY_CAP):
        self.root, self.cap, self.init_error = Path(root), cap, ""
        self.unsaved: dict[str, str] = {}  # run id -> why its last save failed
        self.bad: dict[str, str] = {}  # file name -> why it is not a usable run record (kept on disk)
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            probe = self.root / ".write-test"
            probe.write_text("ok")
            probe.unlink()
        except OSError as e:
            self.init_error = f"{type(e).__name__}: {e}"

    @property
    def error(self) -> str:
        if self.init_error:
            return self.init_error
        if self.unsaved:
            return f"{len(self.unsaved)} run(s) not saved: " + "; ".join(f"{k}: {v}" for k, v in self.unsaved.items())
        return ""

    def status(self) -> dict:
        return {"dir": str(self.root), "error": self.error, "init_error": self.init_error or None,
                "unsaved": dict(self.unsaved), "bad_files": dict(self.bad)}

    def save(self, rec: dict) -> str:
        """'' or why it could not be saved."""
        if self.init_error:
            return self.init_error
        try:
            # strict JSON (no NaN or Infinity): what read() accepts back, and what an HTTP reply can carry
            body = json.dumps(rec, default=str, allow_nan=False)
            tmp = self.root / f".{rec['id']}.tmp"
            tmp.write_text(body)
            os.replace(tmp, self.root / f"{rec['id']}.json")
        except (OSError, ValueError) as e:
            self.unsaved[rec["id"]] = err = f"{type(e).__name__}: {e}"
            while len(self.unsaved) > HISTORY_CAP:
                self.unsaved.pop(next(iter(self.unsaved)))
            return err
        self.unsaved.pop(rec["id"], None)
        return ""

    def files(self) -> list:
        if self.init_error:
            return []
        return sorted((p for p in self.root.glob("*.json") if RUN_ID.match(p.stem)), reverse=True)

    def load(self, rid: str) -> dict | None:
        """A saved record, or None when there is none or it cannot be used (unreadable, not JSON, or
        not the shape of a run record: kept on disk, and why is in `bad`)."""
        if not RUN_ID.match(rid) or self.init_error:
            return None
        rec = self.read(self.root / f"{rid}.json")
        return None if rec is None else interrupted(rec)

    def read(self, path: Path) -> dict | None:
        """A record file decoded and checked (record_problem), or None, with why in `bad`. A bad
        file is never rewritten or removed here: it stays for whoever looks into it."""
        try:
            rec = strict_json(path.read_text())
        except FileNotFoundError:
            self.bad.pop(path.name, None)
            return None
        except (OSError, ValueError, RecursionError) as e:
            self._bad(path, f"{type(e).__name__}: {e}")
            return None
        why = record_problem(rec, path.stem)
        if why:
            self._bad(path, why)
            return None
        self.bad.pop(path.name, None)
        return norm_record_commands(rec)

    def _bad(self, path: Path, why: str):
        self.bad[path.name] = why[:300]
        while len(self.bad) > HISTORY_CAP:
            self.bad.pop(next(iter(self.bad)))

    def settle(self) -> int:
        """At start, before any run: records a stopped lab left 'running' are rewritten as
        interrupted, so the file, its summary and the page agree. How many. A file that is not a
        usable record is left as it is (and reported in `bad`); it never stops the lab starting."""
        n = 0
        for p in self.files():
            rec = self.read(p)
            if rec is not None and rec.get("state") == "running":
                n += not self.save(interrupted(rec))
        return n

    def prune(self):
        """Keep the newest `cap` usable records; delete only older records that read back as usable.
        A file that is not a usable record (unreadable, not strict JSON, not a run record's shape) is
        never deleted: it is outside retention, kept for whoever looks into it, and still reported
        (summaries, `bad`). Nor is one that could not be read this time (it might be usable)."""
        kept = 0
        for p in self.files():
            if self.read(p) is None:
                continue
            kept += 1
            if kept > self.cap:
                try:
                    p.unlink()
                except OSError:
                    pass

    def summaries(self) -> list:
        """The newest `cap` usable records' summaries, and every file that is not a usable record,
        newest first, as "unreadable" with why (they are outside retention, never pruned)."""
        out, kept = [], 0
        for p in self.files():
            rec = self.read(p)
            if rec is None:
                if p.name in self.bad:
                    out.append({"id": p.stem, "state": "unreadable", "error": self.bad[p.name]})
                continue
            if kept < self.cap:
                kept += 1
                out.append(summary(interrupted(rec), saved=True))
        return out


_STR = (str, type(None))
_NUM = (int, float, type(None))
# The fields of a saved run record that summary(), interrupted() and the page read without further
# checks, and the types each may have (None: absent or null).
RECORD_TYPES = {"experiment": _STR, "title": _STR, "question": _STR, "prediction": _STR, "state": (str,),
                "phase": _STR, "error": _STR, "persist_error": _STR, "interrupted_in": _STR,
                "started": _NUM, "ended": _NUM, "deadline": _NUM, "phase_started": _NUM,
                "verdict": (dict, type(None)), "recovery": (dict, type(None)), "reconcile": (dict, type(None)),
                "measurements": (dict, type(None)), "target": (dict, type(None)), "params": (dict, type(None)),
                "phases": (list, type(None)), "actions": (list, type(None)), "interventions": (list, type(None)),
                "preconditions": (list, type(None))}


def strict_json(text: str):
    """JSON decoded strictly (ValueError otherwise): NaN, Infinity and -Infinity are not JSON and
    are refused, and so is any number out of a double's range, which Python would read as infinity
    (1e999, as logic.loads_strict refuses it) or keep as an integer that a browser's JSON.parse reads
    as Infinity (a 400-digit integer)."""
    def refuse(name):
        raise ValueError(f"{name} is not valid JSON")
    return json.loads(text, parse_constant=refuse, parse_float=_finite_float, parse_int=_finite_int)


def _finite_float(text: str) -> float:
    v = float(text)
    if not math.isfinite(v):
        raise ValueError(f"number {text[:40]} is out of range (it would read as infinity)")
    return v


def _finite_int(text: str) -> int:
    v = int(text)
    try:
        float(v)
    except OverflowError:
        raise ValueError(f"integer {text[:40]}... is out of range (a browser reads it as infinity)") from None
    return v


def nonfinite_problem(x, where: str = "record") -> str:
    """Where a decoded record holds a number that is not finite, or out of a double's range ('' when
    none): every nested value is checked, iteratively (no recursion limit), so a record built in
    memory is held to the same rule as one read with strict_json."""
    todo = [(x, where)]
    while todo:
        v, at = todo.pop()
        if isinstance(v, bool) or v is None or isinstance(v, str):
            continue
        if isinstance(v, float):
            if not math.isfinite(v):
                return f"{at} is {v}, not a finite number"
        elif isinstance(v, int):
            try:
                float(v)
            except OverflowError:
                return f"{at} is an integer out of range"
        elif isinstance(v, dict):
            todo.extend((y, f"{at}.{k}") for k, y in v.items())
        elif isinstance(v, (list, tuple)):
            todo.extend((y, f"{at}[{i}]") for i, y in enumerate(v))
    return ""


@dataclass(frozen=True)
class Shape:
    """The shape a nested part of a saved record must have for summary() and the page's evidence
    renderers to read it without further checks: `kind` dict or list; `null` whether absent/null is
    allowed; `fields`: name -> Shape of that key of a dict; `each`: the Shape of every list element
    (or every value of a dict)."""
    kind: type
    null: bool = True
    fields: tuple = ()
    each: "Shape | None" = None


def OBJ(null=True, each=None, **fields) -> Shape:  # noqa: N802 (a shape constructor)
    return Shape(dict, null, tuple(fields.items()), each)


def LIST(each=None, null=True) -> Shape:  # noqa: N802
    return Shape(list, null, (), each)


def shape_problem(x, spec: Shape, where: str) -> str:
    """Why `x` does not have the shape `spec` ('' when it does), naming where."""
    if x is None:
        return "" if spec.null else f"{where} is missing or null"
    if not isinstance(x, spec.kind):
        return f"{where} is a {type(x).__name__}, not {'an object' if spec.kind is dict else 'a list'}"
    if spec.kind is object:
        return ""
    for k, sub in spec.fields:
        why = shape_problem(x.get(k), sub, f"{where}.{k}")
        if why:
            return why
    if spec.each is not None:
        items = x.items() if isinstance(x, dict) else enumerate(x)
        for k, y in items:
            why = shape_problem(y, spec.each, f"{where}[{k!r}]" if isinstance(x, dict) else f"{where}[{k}]")
            if why:
                return why
    return ""


_ENTRY = OBJ(null=False)  # an object, whatever its fields
# the ops helper's commands: a list, each entry checked by command_problem (an object of the fields
# below, or a legacy argv list, which norm_command turns into one)
_CMDS = LIST(Shape(object, null=False))

# A command record's fields the page's cmdState/cmdLine/cmdsHtml read, and what each may be (absent
# or null always allowed): the ops helper's call() entry (ops.py), plus `argv` (an older helper's name
# for cmd), and `legacy`/`unreadable`, which norm_command sets. Other fields are kept as they are.
_CMD_STR = ("line", "state", "error", "out", "stdin", "by", "persist_error", "legacy", "unreadable", "cmd_from")
_CMD_ARGV = ("cmd", "argv")
_CMD_INT = ("rc", "seq", "rev")
_CMD_NUM = ("t", "dur_s")


def _is_num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def command_problem(c) -> str:
    """Why one entry of an ops `commands` list is not a command record ('' when it is): an object
    whose cmd/argv are lists of strings, line/state/error/out/stdin/by strings, env an object of
    scalar values, rc/seq/rev integers and t/dur_s finite numbers, each absent or null where not
    known. A legacy argv list (a list of strings) is not a record: norm_command converts it."""
    if not isinstance(c, dict):
        return f"a {type(c).__name__}, not an object"
    for k in _CMD_STR:
        if c.get(k) is not None and not isinstance(c[k], str):
            return f"{k} is a {type(c[k]).__name__}, not a string"
    for k in _CMD_ARGV:
        v = c.get(k)
        if v is not None and not (isinstance(v, list) and all(isinstance(a, str) for a in v)):
            return f"{k} is not a list of strings"
    for k in _CMD_INT:
        v = c.get(k)
        if v is not None and (not isinstance(v, int) or isinstance(v, bool)):
            return f"{k} is a {type(v).__name__}, not an integer"
    for k in _CMD_NUM:
        if c.get(k) is not None and not _is_num(c[k]):
            return f"{k} is not a finite number"
    env = c.get("env")
    if env is not None and not (isinstance(env, dict) and all(
            v is None or isinstance(v, (str, bool)) or _is_num(v) for v in env.values())):
        return "env is not an object of strings, numbers or booleans"
    return ""


def is_argv(c) -> bool:
    return isinstance(c, list) and all(isinstance(a, str) for a in c)


def norm_command(c):
    """One command entry as the page can render it: a command record kept as it is; a legacy argv
    list (an older helper's or the fake lab's bare ["docker", ...]) as {"cmd": argv, legacy}, with
    its state and exit code not known (null, never assumed done or 0); anything else as a
    placeholder naming why it was not readable, with no command line, state or exit code (never
    guessed) and the original's text kept in `raw`.

    One canonical command field: a record that names its command only by `argv` (an older
    helper's name) gets it as `cmd` too, with `cmd_from: "argv"` saying where it came from (the
    original `argv` is kept). Where both are given, `cmd` is the command and `argv` is kept as it
    was. A bare argv list gets `cmd_from: "bare list"`. Done at record time and when
    a saved record is read, so whatever renders `cmd` sees every accepted command."""
    if is_argv(c):
        return {"cmd": list(c), "line": None, "state": None, "rc": None, "cmd_from": "bare list",
                "legacy": "a bare argument list: its state and exit code were not recorded"}
    why = command_problem(c)
    if why:
        return _unreadable_command(f"not a command record: {why}", c)
    argv = c.get("argv")
    if argv is not None and c.get("cmd") is None:
        return {**c, "cmd": list(argv), "cmd_from": "argv"}
    return c


def _unreadable_command(why: str, raw) -> dict:
    return {"cmd": None, "line": None, "state": None, "rc": None, "unreadable": why,
            "raw": json.dumps(raw, default=str)[:300]}


def norm_commands(cmds):
    """An ops reply's `commands` as recorded (norm_command for each): None when the reply has none
    (not known, never "no commands"); a value that is not a list becomes one placeholder entry."""
    if cmds is None:
        return None
    if not isinstance(cmds, list):
        return [_unreadable_command(f"the reply's commands is a {type(cmds).__name__}, not a list", cmds)]
    return [norm_command(c) for c in cmds]
# The nested structures summary() and the page's evidence renderers dereference (an entry's fields,
# a list's .map/.slice/.join), by top-level key of a run record.
RECORD_SHAPE = {
    "verdict": OBJ(measurements=LIST(_ENTRY)),
    "measurements": OBJ(each=OBJ(edge=OBJ(), publish_ms=OBJ(window=LIST()), counter_gaps=LIST(LIST(null=False)),
                                 edge_gaps=LIST(LIST(null=False)),
                                 partition_silence=OBJ(lead_not_judged=LIST()))),
    "recovery": OBJ(checks=LIST(_ENTRY)),
    "reconcile": OBJ(window=OBJ(keys=OBJ()), totals=OBJ(), workload=OBJ(), processing=OBJ(),
                     producers=OBJ(acknowledged=LIST(), unacknowledged=LIST()), caveats=LIST(),
                     findings=LIST(OBJ(null=False, examples=LIST()))),
    "records": OBJ(records=LIST(OBJ(null=False, findings=LIST(_ENTRY), findings_dropped=OBJ(each=_ENTRY),
                                    notes=LIST(_ENTRY)))),
    "fault_effect": OBJ(requested=LIST(), labels=LIST(), bad=OBJ(), per_label=OBJ(each=OBJ(bad=OBJ()))),
    "fault_commands": OBJ(labels=LIST(), active=LIST(OBJ(null=False, commands=_CMDS)),
                          ended=LIST(OBJ(null=False, commands=_CMDS))),
    "actions": LIST(OBJ(null=False, commands=_CMDS)),
    "interventions": LIST(OBJ(null=False, commands=_CMDS, results=LIST(_ENTRY))),
    "phases": LIST(_ENTRY), "preconditions": LIST(_ENTRY),
    "capture": LIST(_ENTRY), "events": LIST(_ENTRY), "probes": LIST(OBJ(null=False, owned=LIST())),
    "versions": OBJ(brokers=OBJ(each=_ENTRY), zookeeper=OBJ(each=_ENTRY), client=OBJ()),
    "dropped": OBJ(),
}


def record_problem(rec, rid: str) -> str:
    """Why a decoded run file is not a usable run record, or '': a JSON object whose id is the
    file's own run id, whose fields have the types RECORD_TYPES lists (a missing state is not
    allowed), whose phases, actions and interventions are objects, whose verdict text and outcome,
    if any, are strings, and whose nested evidence has the shapes RECORD_SHAPE lists (what summary()
    and the page's evidence renderers read without further checks)."""
    if not isinstance(rec, dict):
        return f"not a run record: a JSON {type(rec).__name__}, not an object"
    if rec.get("id") != rid:
        return f"not a run record: its id {str(rec.get('id'))[:40]!r} is not the file's run id {rid}"
    if "state" not in rec:
        return "not a run record: no state"
    for k, types in RECORD_TYPES.items():
        if not isinstance(rec.get(k), types) or (types is _NUM and isinstance(rec.get(k), bool)):
            return f"not a run record: {k} is a {type(rec.get(k)).__name__}"
    for k in ("phases", "actions", "interventions", "preconditions"):
        if any(not isinstance(x, dict) for x in rec.get(k) or []):
            return f"not a run record: an entry of {k} is not an object"
    v = rec.get("verdict") or {}
    for k in ("outcome", "text"):
        if not isinstance(v.get(k), _STR):
            return f"not a run record: verdict {k} is a {type(v.get(k)).__name__}"
    for k, spec in RECORD_SHAPE.items():
        why = shape_problem(rec.get(k), spec, k)
        if why:
            return f"not a run record: {why}"
    for where, cmds in command_lists(rec):
        for i, c in enumerate(cmds or []):
            why = "" if is_argv(c) else command_problem(c)
            if why:
                return f"not a run record: {where}[{i}] is {why}"
    for i, m in enumerate(v.get("measurements") or []):
        lb, un = m.get("lower_bound"), m.get("unchecked")
        if lb is not None and not isinstance(lb, bool):
            return f"not a run record: verdict.measurements[{i}].lower_bound is not a boolean"
        if un is not None and (not isinstance(un, int) or isinstance(un, bool) or un < 0):
            return f"not a run record: verdict.measurements[{i}].unchecked is not a count"
    why = nonfinite_problem(rec)
    return f"not a run record: {why}" if why else ""


def command_lists(rec: dict):
    """(where, list) of every ops `commands` list a run record keeps (validated by RECORD_SHAPE as
    lists): its actions', its interventions' and its fault_commands' active and ended faults'."""
    for k in ("actions", "interventions"):
        for i, x in enumerate(rec.get(k) or []):
            yield f"{k}[{i}].commands", x.get("commands")
    fc = rec.get("fault_commands") or {}
    for k in ("active", "ended"):
        for i, f in enumerate(fc.get(k) or []):
            yield f"fault_commands.{k}[{i}].commands", f.get("commands")


def norm_fault_commands(fc):
    """The lab's fault_commands reply as recorded: each listed fault's commands through
    norm_commands (a copy; the reply itself is not changed)."""
    if not isinstance(fc, dict):
        return fc
    out = dict(fc)
    for k in ("active", "ended"):
        if isinstance(fc.get(k), list):
            out[k] = [dict(f, commands=norm_commands(f.get("commands"))) if isinstance(f, dict) and "commands" in f
                      else f for f in fc[k]]
    return out


def norm_record_commands(rec: dict) -> dict:
    """A record (checked by record_problem) with every legacy argv-list command turned into a
    command record (norm_command), so what the store serves has one command shape. In place."""
    for _, cmds in command_lists(rec):
        if cmds:
            cmds[:] = [norm_command(c) for c in cmds]
    return rec


def interrupted(rec: dict) -> dict:
    """A record a stopped lab left 'running', made consistent: state interrupted, the open phase
    closed as interrupted, and an inconclusive verdict. Any other record is returned as it is."""
    if rec.get("state") != "running":
        return rec
    phase = rec.get("phase")
    phases = [dict(p) for p in rec.get("phases") or []]
    if phases and phases[-1].get("ended") is None:
        phases[-1].update(outcome="interrupted", detail="the lab stopped during this phase")
    return {**rec, "state": "interrupted", "interrupted_in": phase, "phase": None, "deadline": None, "phases": phases,
            "verdict": rec.get("verdict") or {
                "outcome": "inconclusive", "measurements": [],
                "text": f"Inconclusive: the lab stopped during the {phase} phase and the run never finished. Whether "
                        "anything it injected was reverted was not observed by this run (the ops helper's watchdog "
                        "reverts a fault when its timer ends; see its fault history)."}}


def summary(rec: dict, saved: bool | None = None) -> dict:
    """saved: True for a record read from disk; otherwise from the run's own last save."""
    v = rec.get("verdict") or {}
    err = rec.get("persist_error") or ""
    return {"id": rec["id"], "experiment": rec.get("experiment"), "title": rec.get("title"),
            "prediction": (rec.get("prediction") or "")[:200], "started": rec.get("started"),
            "ended": rec.get("ended"), "state": rec.get("state"), "phase": rec.get("phase"),
            "outcome": v.get("outcome"), "verdict": v.get("text"),
            # C39: the saved verdict text is kept as it was; this says whether its claims still stand
            "reassessed": reassess(rec),
            "recovered": (rec.get("recovery") or {}).get("verified"),
            "interventions": len(rec.get("interventions") or []),
            "saved": saved if saved is not None else (None if rec.get("persist_error") is None else not err),
            "persist_error": None if saved else (err or None)}


# ---- the runner -------------------------------------------------------------------------------

NO_CURSOR = (None, -1)  # a delivery cursor naming no incarnation: the lab returns every retained point (C35)


def cursor_of(p) -> tuple | None:
    """A series point's delivery cursor (contract C35): (inc, seq), the lab incarnation's string and
    its strictly increasing int; None when the point carries no usable one."""
    inc, seq = p.get("inc") if isinstance(p, dict) else None, p.get("seq") if isinstance(p, dict) else None
    if not isinstance(inc, str) or not inc or not isinstance(seq, int) or isinstance(seq, bool):
        return None
    return inc, seq


def take_series(points, cursor) -> tuple[list, tuple, int]:
    """(points after `cursor`, the cursor after them, points dropped for carrying no cursor) from
    the points Lab.series_after(cursor) returned (C35). Points are taken in the lab's delivery order and
    never filtered by wall time: a backward wall-clock step must not hide the point that carries
    its evidence (C33). A point of the cursor's own incarnation at or before its seq is a repeat and
    skipped; a point of another incarnation is new (the lab restarted its count). A point without a
    cursor cannot be placed in delivery order and is dropped, counted."""
    out, bad = [], 0
    for p in points or []:
        c = cursor_of(p)
        if c is None:
            bad += 1
            continue
        if c[0] == cursor[0] and c[1] <= cursor[1]:
            continue
        out.append(p)
        cursor = c
    return out, cursor, bad


def recent_series(lab, t_from) -> list:
    """The retained series points measured after wall time t_from, for a precondition's look at the
    last few seconds (a user query by time, not a delivery cursor: C35)."""
    return [p for p in lab.series_since(NO_CURSOR) if (t := num(p.get("t"))) is not None and t > t_from]

class Run:
    def __init__(self, rid, spec: Spec, prediction: str, params: dict, t: float):
        self.read_mono = None  # Runner.tick: the monotonic time its latest reading was requested
        # Runner.tick (C59): the lab-monotonic time that reading's capture began (Lab.reading's
        # capture_mono), or None where the lab did not give a usable one
        self.capture_mono = None
        self.id, self.spec, self.params = rid, spec, params
        self.rec = {"id": rid, "experiment": spec.id, "title": spec.title, "question": spec.question,
                    "prediction": prediction, "params": params, "started": t, "ended": None, "state": "running",
                    "phase": None, "phase_started": None, "deadline": None, "phases": [], "preconditions": [],
                    "target": None, "actions": [], "measurements": {}, "recovery": None, "reconcile": None,
                    "observe_end": None, "verdict": None, "error": "", "persist_error": None,
                    "interventions": [], "fault_commands": None, "fault_effect": None}
        self.marks: dict = {}  # wall time of each step, for records and to place wall-timed evidence
        self.mono: dict = {}  # the monotonic time of the same steps, for durations and deadlines
        self.phase_mono = None  # when the open phase started, on the monotonic clock
        self.deadline_mono = None  # the open phase's deadline on the monotonic clock (C53); None: none
        self.target: dict | None = None
        self.samples: list = []
        self.series: list = []
        self.events: list = []
        self.probes: list = []
        self.dropped = Counter()
        self.lat = {k: Reservoir(seed=i) for i, k in enumerate(("baseline", "during", "after"))}
        self.acks: dict = {}  # partition -> {ledger: [first t, last t, count]}
        self.ack_secs: dict = {}  # partition -> {ledger: {int(t): [first t, last t] of the acks in that second}}
        # partition -> {int(t): [first, last, longest gap, gap exact]} of every ack of the partition in
        # that second, whatever its ledger: partition-wide silence is measured from this (partition_silence)
        self.part_secs: dict = {}
        self.top: dict = {}  # partition -> (highest ledger acked, when it was first acked)
        self.stale_acks: Counter = Counter()  # partition -> acks on an older ledger after a newer one
        self.stale_times: dict = {}  # partition -> when each of those arrived (bounded)
        # acks on an older ledger within STALE_GRACE of a newer ledger's first ack: kept apart
        self.grace_acks: Counter = Counter()
        self.grace_times: dict = {}  # partition -> when each of those arrived (bounded)
        self.abort = threading.Event()
        # the lab's delivery cursor (contract C35): (incarnation, seq) of the last series point taken;
        # (None, -1) before any, which names no incarnation, so the lab returns every retained point
        self.series_cursor: tuple = NO_CURSOR
        self.window_r = None  # the last reading of the latest baseline/after window
        self.injected = False  # something may have changed in the cluster: restore and verify
        self.mark = None  # the delivery ledger's mark at the start of the baseline
        self.event_id0 = 0
        self.events_dropped = 0
        self.instances: dict = {}  # fault label -> {"since": ...}, as the helper's reply to the injection named it
        self.restore_ids: dict = {}  # fault label -> instance id a failed injection's error named (C23)
        self.fault_hist = None  # the helper's fault history, read when the run evaluates (fault_effect)
        self.fault_seen: set = set()  # read-backs and gaps already kept in an earlier reading


@dataclass
class Intervention:
    entry: dict  # what the run keeps
    runs: list = field(default_factory=list)  # (run, kept in its record)


class Runner:
    def __init__(self, lab, store: Store, clock=Clock, specs=None):
        self.lab, self.store, self.clock = lab, store, clock
        self.specs = specs or SPECS
        self._lock = threading.Lock()
        self.current: Run | None = None
        self.inflight: dict[int, "Intervention"] = {}  # requests begun and not yet answered
        self.recent: OrderedDict[str, dict] = OrderedDict()  # full records, newest last
        self.background = True  # runs and probes on their own threads (tests run them inline)
        store.settle()
        self.history = store.summaries()

    # -- API --
    def catalog(self) -> list:
        return [s.public() for s in self.specs.values()]

    def start(self, experiment, prediction="", params=None, background=True) -> str:
        spec = self.specs.get(experiment)
        if spec is None:
            raise ValueError(f"experiment is one of {list(self.specs)}")
        prediction = str(prediction or "")
        if len(prediction) > 2000:
            raise ValueError("prediction is at most 2000 characters")
        given = dict(params or {})
        if set(given) - set(spec.params):
            raise ValueError(f"params for {spec.id}: {list(spec.params) or 'none'}")
        clean = {}
        for k, (lo, hi, d) in spec.params.items():
            v = int(given.get(k, d))
            if not lo <= v <= hi:
                raise ValueError(f"{k} is {lo} to {hi}")
            clean[k] = v
        t = self.clock.time()
        rid = time.strftime("%Y%m%d-%H%M%S", time.gmtime(t)) + "-" + secrets.token_hex(2)
        with self._lock:
            if self.current is not None:
                raise Busy(f"run {self.current.id} ({self.current.spec.id}) is in progress")
            run = self.current = Run(rid, spec, prediction, clean, t)
            for x in self.inflight.values():  # begun before the run and still running: kept in it too
                x.entry["began_before_run"] = True
                self._attach(run, x)
        run.event_id0 = self.lab.last_event_id()
        self.background = background
        if background:
            threading.Thread(target=self.execute, args=(run,), daemon=True, name=f"run-{rid}").start()
        else:
            self.execute(run)
        return rid

    def stop(self, rid: str) -> str:
        with self._lock:
            run = self.current
        if run is None or run.id != rid:
            raise ValueError(f"run {rid} is not in progress")
        run.abort.set()
        return (f"stopping run {rid}: restoring anything injected and verifying its recovery will be attempted; "
                "the result is reported in the run when done")

    def distances(self, run: Run, at_mono=None) -> dict:
        """C53b: the open phase's elapsed time and the distance to its deadline, from the runner's
        monotonic clock as of one reference time: at_mono (the caller's capture, e.g. a frame's, on
        the same monotonic clock) or now. phase_elapsed_s: seconds since the phase started (null
        when no phase is open); deadline_in_s: seconds to its deadline, negative once past (null when
        it has none); snap_age_s: 0, the distances being as of that reference time: a frame's
        consumer ages them by the frame's age only (never this plus the frame's age, which counted
        the frame's assembly twice: audit round 16, finding 9); a standalone answer's age is filled
        by get() and the lab's serialization. The wall fields (phase_started, deadline) stay for
        correlation only: a wall step moves them, not the schedule. Call with the lock held."""
        cap = self.clock.mono() if at_mono is None else at_mono
        return {"phase_elapsed_s": None if run.phase_mono is None else shown(cap - run.phase_mono, 3),
                "deadline_in_s": None if run.deadline_mono is None else shown(run.deadline_mono - cap, 3),
                "snap_age_s": 0.0}

    def live(self, at_mono=None) -> dict | None:
        """The run in progress for a frame (None: none), with its C53b monotonic distances as of
        at_mono (the frame's capture) or now; snap_age_s 0 (the frame's age ages them)."""
        with self._lock:
            run = self.current
            if run is None:
                return None
            r = run.rec
            return {"id": run.id, "experiment": run.spec.id, "title": run.spec.title, "phase": r["phase"],
                    "phase_started": r["phase_started"], "deadline": r["deadline"], "started": r["started"],
                    **self.distances(run, at_mono),
                    "target": (run.target or {}).get("name"), "stopping": run.abort.is_set(),
                    "preconditions": [dict(c) for c in r["preconditions"]]}

    def summaries(self) -> list:
        with self._lock:
            cur = [summary(self._record(self.current))] if self.current else []
            return cur + list(self.history)

    def get(self, rid: str) -> dict | None:
        """A run record as served: with `reassessed` (C39), worked out from the record itself when
        it is served (never saved), so a saved verdict is checked under the current rules. A run in
        progress also carries its C53b distances as of one capture, and snap_mono: the lab's
        monotonic time (time.monotonic) taken at that same moment. The lab (served_run) turns
        snap_mono into snap_age_s at the end of serialization and drops it from the reply. Until
        then snap_age_s is the runner's own age of that capture at the end of this call, its
        reassessment included (audit round 16, finding 11)."""
        cap = None
        with self._lock:
            if self.current and self.current.id == rid:
                cap, snap = self.clock.mono(), time.monotonic()
                rec = json.loads(json.dumps(self._record(self.current), default=str))
                rec.update(self.distances(self.current, cap))  # C53b, as of this capture; never saved
            else:
                rec = self.recent.get(rid)
        if rec is None:
            rec = self.store.load(rid)
        if rec is None:
            return None
        out = {**rec, "reassessed": reassess(rec)}
        if cap is not None:
            out["snap_mono"] = snap
            out["snap_age_s"] = shown(max(0.0, self.clock.mono() - cap), 3)
        return out

    def on_ack(self, t: float, part, ledger, ms: float):
        """Every acknowledged send (from the producers' callbacks), while a run is active."""
        run = self.current
        if run is None or part is None:
            return
        with self._lock:
            m = run.marks
            if "baseline" in m and "inject" not in m:
                run.lat["baseline"].add(ms, t)
            elif "effect" in m and t >= m["effect"] and "restore" not in m and "reconcile" not in m:
                run.lat["during"].add(ms, t)
            elif "recovered" in m and "after_end" not in m:
                run.lat["after"].add(ms, t)
            if "baseline" not in m:
                return
            note_second(run.part_secs.setdefault(part, {}), t, run.dropped, "partition ack seconds")
            if ledger is None:
                return
            per = run.acks.setdefault(part, {})
            e = per.get(ledger)
            if e is None:
                if len(per) >= 32:
                    run.dropped["ack ledgers"] += 1
                    return
                e = per[ledger] = [t, t, 0]
            e[1], e[2] = t, e[2] + 1
            note_second(run.ack_secs.setdefault(part, {}).setdefault(ledger, {}), t, run.dropped, "ack seconds")
            top = run.top.get(part)
            if top is None or ledger > top[0]:
                run.top[part] = (ledger, t)
            elif ledger < top[0]:
                # an ack on an older ledger after a newer one: within STALE_GRACE of the newer
                # ledger's first ack it may be callback timing, so it is kept apart (never dropped,
                # never denied), not counted as a write to a superseded ledger
                grace = t - top[1] <= STALE_GRACE
                (run.grace_acks if grace else run.stale_acks)[part] += 1
                times = (run.grace_times if grace else run.stale_times).setdefault(part, [])
                if len(times) < 1000:
                    times.append(t)
                else:
                    run.dropped["stale grace ack times" if grace else "stale ack times"] += 1

    def intervention_begin(self, path: str, body) -> "Intervention":
        """Before a request to the lab's API that can change the cluster or the workload is carried
        out: keep its intent in the active run (outcome "pending" until intervention_end). One begun
        before a run starts and still running then is kept in that run too."""
        with self._lock:
            x = Intervention({"t": self.clock.time(), "done_t": None, "phase": None, "path": path,
                              "body": json.loads(json.dumps(body, default=str)) if isinstance(body, dict)
                              else str(body)[:300], "outcome": "pending", "error": "", "commands": None,
                              "results": None})
            self.inflight[id(x)] = x
            if self.current is not None:
                x.entry["phase"] = self.current.rec["phase"]
                self._attach(self.current, x)
            return x

    def intervention_end(self, x: "Intervention", outcome: str, reply=None, error: str = "", mutated=MISSING):
        """outcome: ok, or the request failed. A failed one is "refused" (nothing was changed) only
        when the lab marked it mutated false (contract C29: the `mutated` argument, else the error
        reply's `mutated`); never from the outcome the caller inferred, the exception class or the
        HTTP status. mutated true: it changed something, then failed; null or not given: whether it
        changed anything is not known. Both are "failed", and count as possible changes."""
        if mutated is MISSING:
            mutated = reply.get("mutated") if isinstance(reply, dict) else None
        mutated = mutated if mutated in (True, False) else None
        if outcome != "ok":
            outcome = "refused" if mutated is False else "failed"
        with self._lock:
            self.inflight.pop(id(x), None)
            x.entry.update(done_t=self.clock.time(), outcome=outcome, error=(error or "")[:300],
                           mutated=None if outcome == "ok" else mutated,
                           commands=norm_commands(reply.get("commands")) if isinstance(reply, dict) else None,
                           results=reply.get("results") if isinstance(reply, dict) else None)
            for run, kept in x.runs:
                if not kept and known_refused(x.entry):
                    run.dropped["interventions refused"] += 1

    def intervention(self, path: str, body, outcome: str, reply=None, error: str = "", mutated=MISSING):
        """A request begun and answered at once (see intervention_begin)."""
        self.intervention_end(self.intervention_begin(path, body), outcome, reply, error, mutated)

    @staticmethod
    def _attach(run: "Run", x: "Intervention"):
        """Keep x in the run. Past 100, the oldest refused one makes room; with none, x is dropped
        and counted, and a dropped one not known to be refused makes the verdict inconclusive."""
        xs = run.rec["interventions"]
        if len(xs) >= 100:
            old = next((i for i, e in enumerate(xs) if known_refused(e)), None)
            run.dropped["interventions"] += 1
            if old is None:
                x.runs.append((run, False))
                return
            xs.pop(old)
            run.dropped["interventions refused"] += 1
        xs.append(x.entry)
        x.runs.append((run, True))

    # -- the run itself --
    def execute(self, run: Run):
        spec = run.spec
        try:
            if self.preconditions(run) and not run.abort.is_set():
                self.baseline(run)
                if not run.abort.is_set() and self.retarget(run):
                    self.inject(run)
                    if run.marks.get("inject"):
                        self.observe(run)
                    if spec.reconcile_first and run.marks.get("inject"):
                        self.reconcile(run)
            if run.injected:
                self.restore(run)
                self.after(run)
            if not spec.reconcile_first and run.marks.get("inject"):
                self.reconcile(run)
            self.evaluate(run)
        except Exception as e:  # noqa: BLE001 - a broken run still restores and says what happened
            self._set(run, error=f"{type(e).__name__}: {e}"[:500])
            if run.injected and run.rec["recovery"] is None:
                try:
                    self.restore(run)
                except Exception as e2:  # noqa: BLE001
                    self._set(run, error=run.rec["error"] + f"; restore failed: {e2}"[:300])
            self.evaluate(run, failed=True)
        finally:
            self.finish(run)

    def _measure(self, run: Run) -> Measure:
        with self._lock:
            return Measure(run, self.fault_labels(run), run.fault_hist)

    def _mark(self, run: Run, name: str, wall=None, mono=None):
        """Mark a step of the run in wall and monotonic time. Call with the lock held."""
        run.marks[name] = self.clock.time() if wall is None else wall
        run.mono[name] = self.clock.mono() if mono is None else mono

    def _set(self, run: Run, **kw):
        with self._lock:
            run.rec.update(kw)

    def _deadline(self, mono_deadline):
        """A monotonic deadline as the wall time to display it at."""
        return None if mono_deadline is None else self.clock.time() + (mono_deadline - self.clock.mono())

    @staticmethod
    def _close_phase(run: Run, wall, mono):
        p = run.rec["phases"][-1]
        p["ended"] = wall
        if run.phase_mono is not None:
            p["took_s"], run.phase_mono = shown(mono - run.phase_mono, 1), None

    def _phase(self, run: Run, name: str, deadline_s=None):
        """Start a phase; deadline_s: how long it may take, if bounded. Times shown are wall times;
        took_s is measured on the monotonic clock."""
        with self._lock:
            now, mono = self.clock.time(), self.clock.mono()
            if run.rec["phases"] and run.rec["phases"][-1]["ended"] is None:
                self._close_phase(run, now, mono)
            run.rec["phases"].append({"name": name, "started": now, "ended": None, "outcome": "running", "detail": "",
                                      "took_s": None})
            run.phase_mono = mono
            run.deadline_mono = None if deadline_s is None else mono + deadline_s
            run.rec.update(phase=name, phase_started=now, deadline=None if deadline_s is None else now + deadline_s)
        self.persist(run)

    def _outcome(self, run: Run, outcome: str, detail=""):
        with self._lock:
            run.rec["phases"][-1].update(outcome=outcome, detail=detail)
            self._close_phase(run, self.clock.time(), self.clock.mono())

    def window(self, run: Run, m0: float, base_s: float, phase: str, each=None) -> str:
        """Read once a second for base_s, then on (up to EXTEND_S more) until the spec's min_acks
        acknowledged sends were recorded for the phase: the same latencies its verdict uses.
        Returns a note on any extension."""
        def got_n():
            with self._lock:
                return run.lat[phase].n
        r = None
        while not run.abort.is_set():
            took = self.clock.mono() - m0
            short = run.spec.min_acks and got_n() < run.spec.min_acks
            if took >= base_s and (not short or took >= base_s + EXTEND_S):
                break
            r, s = self.tick(run)
            if each:
                each(s)
        took, got = self.clock.mono() - m0, got_n()
        note = ""
        if run.spec.min_acks and took > base_s + 0.5:
            note = (f"; extended to {took:.0f} s to count {run.spec.min_acks} acknowledgements"
                    if got >= run.spec.min_acks else
                    f"; only {got} acknowledgements in {took:.0f} s (wanted {run.spec.min_acks})")
        run.window_r = r
        return note

    def tick(self, run: Run, interruptible=True, wait=True):
        """Wait a second (wait), then take one reading of the lab and the new series points.
        run.read_mono: the runner's monotonic time just before that reading was requested;
        run.capture_mono (C59): the lab-monotonic time its capture began, after the lab acquired its
        lock (Lab.reading's capture_mono), used only when it lies between the request and the reply
        (the same clock: the lab and the runner share a process); else None, and a later age is
        measured from the request, an upper bound (evidence_ref)."""
        if wait:
            self.clock.sleep(1, run.abort if interruptible else None)
        run.read_mono = self.clock.mono()
        r = self.lab.reading()
        cap = num(r.get("capture_mono")) if isinstance(r, dict) else None
        run.capture_mono = cap if cap is not None and run.read_mono <= cap <= self.clock.mono() else None
        s = compact(r, run.rec["phase"])
        self._new_fault_obs(run, s)
        reply = self.lab.series_after(run.series_cursor)
        reply = reply if isinstance(reply, dict) else {}
        # a reset against a cursor of a known incarnation: the lab's count restarted (another
        # incarnation), so points of the old one after the cursor, if any, were never delivered
        reset = bool(reply.get("cursor_reset")) and run.series_cursor[0] is not None
        new, cursor, bad = take_series(reply.get("points"), run.series_cursor)
        if isinstance(reply.get("inc"), str) and reply["inc"] and isinstance(reply.get("seq"), int) \
                and not isinstance(reply.get("seq"), bool) and (reply["inc"] != cursor[0] or reply["seq"] >= cursor[1]):
            cursor = (reply["inc"], reply["seq"])  # the lab's own cursor after this reply
        with self._lock:
            run.dropped["series without a cursor"] += bad
            run.dropped["series cursor resets"] += reset
            for xs, x in ((run.samples, [s]), (run.series, new)):
                xs.extend(x)
                if len(xs) > MAX_SAMPLES:
                    run.dropped["readings" if xs is run.samples else "series"] += len(xs) - MAX_SAMPLES
                    del xs[:len(xs) - MAX_SAMPLES]
            run.series_cursor = cursor
        return r, s

    @staticmethod
    def _new_fault_obs(run: Run, s: dict):
        """Keep in each reading only the read-backs and gaps of a fault instance not kept in an
        earlier one: the helper lists every kept read-back each time, and the union over the run's
        readings (fault_effect) is the same either way."""
        for lb, o in (s.get("fault_obs") or {}).items():
            key = (lb, o.get("instance"), o.get("since"))
            fresh_c = [c for c in o["checks"] if (key, "c", c["start"], c["ok"]) not in run.fault_seen]
            fresh_g = [g for g in o["gaps"] if (key, "g", g["from"], g["to"], g["why"]) not in run.fault_seen]
            run.fault_seen.update((key, "c", c["start"], c["ok"]) for c in fresh_c)
            run.fault_seen.update((key, "g", g["from"], g["to"], g["why"]) for g in fresh_g)
            o["checks"], o["gaps"] = fresh_c, fresh_g

    def preconditions(self, run: Run) -> bool:
        spec, m0 = run.spec, self.clock.mono()
        self._phase(run, "preconditions", PRECHECK_S)
        while True:
            r = self.lab.reading()
            series = recent_series(self.lab, r["t"] - 6)
            target, own = spec.choose(r, run.params)
            checks = self.common_checks(r, series, spec) + own
            with self._lock:
                run.rec["preconditions"] = checks
            if target is not None and all(c["ok"] for c in checks):
                target.update(run.params)
                run.target = target
                self._set(run, target=target)
                self._outcome(run, "ok", "all checks hold on fresh readings")
                return True
            if run.abort.is_set() or self.clock.mono() - m0 >= PRECHECK_S:
                failed = [c for c in checks if not c["ok"]]
                why = "; ".join(f"{c['name']} (observed {c['observed']})" for c in failed) or "stopped by request"
                self._outcome(run, "failed", why)
                self._set(run, state="aborted")
                return False
            self.clock.sleep(1, run.abort)

    def common_checks(self, r, series, spec: Spec) -> list:
        src = r.get("sources") or {}
        need = [n for n in NEEDED if n in src or not spec.workload] + (["faults"] if not spec.workload else [])
        stale = {n: f"age {(src.get(n) or {}).get('age')}" for n in need
                 if (src.get(n) or {"stale": True}).get("stale", True)}
        stale.update({n: f"latest read failed: {src[n]['err']}" for n in need  # its value is an older read's
                      if n not in stale and (src.get(n) or {}).get("err")})
        zk = r.get("zk") or {}
        members = zk.get("members") or []
        max_age = num((src.get("zookeeper") or {}).get("stale_after"))
        serving = {m.get("name"): member_serving(m, r["t"], max_age) for m in members}
        parts = r.get("partitions") or []
        clients = r.get("clients") or []
        conn = {c.get("name"): client_connected(c, r["t"]) for c in clients}
        roles = Counter(c.get("role") for c in clients if conn[c.get("name")] is True)
        # the lab's own wall stamps (points carry no monotonic time): never a point dated after the
        # reading (a wall step back would otherwise make every older point "recent")
        recent = [p for p in series if num(p.get("t")) is not None and 0 <= r["t"] - p["t"] <= 6]
        faults = r.get("faults")
        failing = {k: v.get("error") for k, v in (r.get("readings") or {}).items() if (v or {}).get("error")}
        out = [check("readings fresh", not stale, stale or "all fresh",
                     f"not stale, latest read not failed: {', '.join(need)}"),
               check("admin sub-readings read", not failing, failing or "all read",
                     "the latest read of bundle ranges, partition count and partition bundles succeeded"),
               # every member serving by its own fresh read implies the quorum; the lab's combined
               # zk.up is not used (it is not dated per member)
               check("ZooKeeper quorum, every member serving", bool(members) and
                     all(v is True for v in serving.values()),
                     {**{str(k): "serving" if v is True else "not serving" if v is False
                                                 else "not read fresh, or its read failed" for k, v in serving.items()}},
                     "a quorum, and each member's own read, fresh (within the ZooKeeper source's "
                     f"{fs(max_age) if max_age is not None else 'unknown'} limit) and without error, saying it serves"),
               check("brokers registered and answering", bool(r.get("brokers")) and not r.get("down"),
                     {"registered": r.get("brokers"), "silent": r.get("down")}),
               check("every partition owned, its lock held by the owner (fresh ZooKeeper dump)",
                     bool(parts) and all(lock_ok(p, r) for p in parts),
                     {str(p["n"]): lock_said(compact_part(p, r["t"]), r) for p in parts},
                     "each owner's ownership reply, the ZooKeeper dump showing its lock and the partition's bundle "
                     "mapping all read fresh and without error (one ownership-evidence policy)"),
               check("partition inventory read", inventory_ok(r),
                     r.get("inventory") if isinstance(r.get("inventory"), dict) else "not read",
                     "the latest partition-count read succeeded, and the reading holds every partition it counted"),
               check("clients connected", roles["producer"] > 0 and roles["consumer"] > 0 and
                     all(v is True for v in conn.values()),
                     {str(k): "connected" if v is True else "not connected" if v is False
                      else "connection not observed fresh, or its observation failed" for k, v in conn.items()},
                     f"every client's connection observed, without error, in the last {CONN_FRESH_S:.0f} s"),
               check("traffic flowing", (total(recent, "acked") or 0) >= 5 and (total(recent, "recv") or 0) >= 5,
                     f"{total(recent, 'acked')} acked, {total(recent, 'recv')} received in the last "
                     f"{len(recent)} s", "at least 5 of each in the last 6 s"),
               check("no reconciliation draining", not r.get("draining"), r.get("draining"))]
        if "backlog" in spec.part_readings:
            unread = [p["n"] for p in parts if not backlog_ok(p, r["t"])]
            out.append(check("every partition's backlog read", bool(parts) and not unread,
                             f"not read fresh and without error for partitions {unread}" if unread else "all read",
                             f"each partition's backlog read without error in the last {STATS_FRESH_S:.0f} s"))
        if faults is None:
            out.append(check("no active fault", True if spec.workload else None,
                             "no ops helper: faults from a terminal cannot be seen" if spec.workload else
                             "fault list not read", "the ops helper lists no fault"))
        else:
            out.append(check("no active fault", not faults, [f["label"] for f in faults] or "none"))
        return out

    def baseline(self, run: Run):
        with self._lock:
            self._mark(run, "baseline")
            m0 = run.mono["baseline"]
        self._set(run, workload_start=None, quorum_baseline=None, versions=None)
        self._phase(run, "baseline", run.spec.baseline_s)
        run.mark = self.lab.ledger_mark()
        note = self.window(run, m0, run.spec.baseline_s, "baseline")
        r = run.window_r or self.lab.reading()
        self._set(run, workload_start=r.get("workload"), quorum_baseline=r.get("quorum"),
                  versions=getattr(self.lab, "versions", None))
        self._outcome(run, "ok" if not run.abort.is_set() else "stopped", f"{len(run.samples)} readings{note}")

    def retarget(self, run: Run) -> bool:
        """The target chosen before the baseline must still be what the experiment needs."""
        r = self.lab.reading()
        t, checks = run.spec.choose(r, run.params)
        checks = self.common_checks(r, recent_series(self.lab, r["t"] - 6), run.spec) + checks
        same = t is not None and base_name(t.get("name")) == base_name(run.target.get("name")) and \
            t.get("container_id") == run.target.get("container_id")  # the same container, not only the same name
        ok = same and all(c["ok"] for c in checks)
        if ok:
            run.target = {**t, **run.params}  # ledgers and bundles as they are now, at the injection
            self._set(run, target=run.target)
            return True
        self._phase(run, "inject")
        why = "; ".join(([] if same else [f"the target changed during the baseline (now {t and t.get('name')}, "
                                          f"container {t and t.get('container_id')})"]) +
                        [f"{c['name']} (observed {c['observed']})" for c in checks if not c["ok"]])
        self._outcome(run, "failed", f"preconditions no longer hold: {why}")
        self._set(run, state="aborted")
        return False

    def act(self, run: Run, action: dict) -> tuple[bool, str]:
        """Do one action and keep the exact request and reply."""
        entry, m0 = {"t": self.clock.time(), "phase": run.rec["phase"], "via": action["kind"]}, self.clock.mono()
        try:
            if action["kind"] == "ops":
                entry["request"] = {"path": action["path"], "body": action["body"]}
                resp = self.lab.ops_call(action["body"], action["path"], origin=f"run {run.id} ({run.spec.id})")
                entry.update(ok=True, response=resp, commands=norm_commands(resp.get("commands")),
                             message=resp.get("message"))
            elif action["kind"] == "workload":
                entry["request"] = {"patch": action["patch"]}
                entry.update(ok=True, response=self.lab.apply(action["patch"], origin=f"run {run.id} ({run.spec.id})"),
                             commands=None)
            else:
                entry.update(ok=True, message=action.get("why", ""), commands=None)
        except (ValueError, RuntimeError, OSError) as e:
            reply = getattr(e, "reply", None) or {}  # the helper's commands and results, kept with the error
            mutated = mutated_of(e)
            # refused only where the helper guarantees it changed nothing (C22 mutated: false); a
            # command it ran (a read-only inspect) is not a mutation, and a missing or null flag
            # means it may have changed something
            entry.update(ok=False, error=str(e)[:500], refused=mutated is False, mutated=mutated,
                         commands=norm_commands(reply.get("commands")), results=reply.get("results"),
                         # the fault instance(s) the helper named in its error (C15): a restore binds to them
                         **{k: reply[k] for k in ("instance", "instances") if k in reply})
        entry["took_s"] = shown(self.clock.mono() - m0, 2)
        with self._lock:
            run.rec["actions"].append(entry)
        return entry["ok"], entry.get("error", "")

    def inject(self, run: Run):
        self._phase(run, "inject")
        action = run.spec.inject(run.target, run.params)
        with self._lock:
            run.injected = True  # also on failure: a half-done docker action is restored (by instance) and verified
            self._mark(run, "inject")
            if not run.spec.workload:
                self._mark(run, "effect", run.marks["inject"], run.mono["inject"])
        ok, err = self.act(run, action)
        if ok:
            with self._lock:
                self._mark(run, "inject_done")  # the helper answered: its read-back held by then
                run.instances = injected_instances(run.rec["actions"][-1].get("response"))
            self._outcome(run, "ok", run.rec["actions"][-1].get("message") or "")
            return
        last = run.rec["actions"][-1]
        refused = last.get("refused")
        with self._lock:
            for k in ("inject", "effect"):
                run.marks.pop(k, None)
                run.mono.pop(k, None)
            run.injected = not refused  # refused (C22 mutated false): nothing was done, nothing to restore
            # an error naming the instance it created binds the restore to it (C23)
            if isinstance(last.get("instance"), str) and last["instance"] and "n" in run.target:
                run.restore_ids[fault_label(run.target["what"], run.target["n"])] = last["instance"]
        if not refused:
            bound = "n" in run.target and run.restore_ids.get(fault_label(run.target["what"], run.target["n"]))
            err += (" (the ops helper did not say it changed nothing: " +
                    ("it says it changed something" if last.get("mutated") is True else "whether it did is unknown") +
                    ("; the run restores the instance it named and verifies the target)" if bound or run.spec.workload
                     or "n" not in run.target else
                     f"; it named no instance, so the run sends no restore ({UNBOUND_CLEANUP}) and checks the "
                     "target's recovery)"))
        self._outcome(run, "failed", err)
        self._set(run, state="failed")

    def observe(self, run: Run):
        spec, m0 = run.spec, run.mono["inject"]
        hard = m0 + spec.observe_s + (30 if spec.workload else 0)
        self._phase(run, "observe", m0 + spec.observe_s - self.clock.mono())
        why, last_probe = "", None
        while not run.abort.is_set():
            _, s = self.tick(run)
            if spec.workload and "effect" not in run.marks and s["clients"] and not s["clients_down"] and \
                    all(s["workload"].get(k) == v for k, v in run.target["patch"].items()):
                with self._lock:  # the reading's wall time places evidence; the monotonic one times the bound
                    self._mark(run, "effect", s["t"] + spec.settle_s, self.clock.mono() + spec.settle_s)
                with self._lock:
                    run.deadline_mono = min(hard, run.mono["effect"] + spec.observe_s)
                    run.rec["deadline"] = self._deadline(run.deadline_mono)
            if spec.probe and (last_probe is None or self.clock.mono() - last_probe >= 3):
                last_probe = self.clock.mono()
                self.probe(run)
            end = min(hard, run.mono["effect"] + spec.observe_s) if "effect" in run.mono else hard
            if self.clock.mono() >= end:
                why = f"observation bound reached ({round(self.clock.mono() - m0)} s)"
                break
            if "effect" in run.marks and (why := spec.done(self._measure(run))):
                why = f"ended early: {why}"
                break
        if run.abort.is_set():
            why = "stopped by request"
        self._set(run, observe_end=why)
        self._outcome(run, "stopped" if run.abort.is_set() else "ok", why)

    def probe(self, run: Run):
        """Ask the target broker what it owns, off the sampling thread: a frozen broker takes its
        whole timeout to not answer, and the once-a-second readings must not wait for it."""
        if not run.target.get("id"):
            return
        if self.background:
            threading.Thread(target=self._probe, args=(run,), daemon=True, name="run-probe").start()
        else:
            self._probe(run)

    def _probe(self, run: Run):
        """t: when it was asked; done: when the answer (or failure) came back."""
        t, m0 = self.clock.time(), self.clock.mono()
        try:
            got = self.lab.probe_broker(run.target["id"])
        except Exception as e:  # noqa: BLE001 - no answer, with why
            got = {"owned": None, "error": f"{type(e).__name__}: {e}"[:200]}
        done, took = self.clock.time(), self.clock.mono() - m0
        p = {**got, "t": t, "done": done, "answered_after_s": shown(took, 2)}
        with self._lock:
            if len(run.probes) < 200:
                run.probes.append(p)
            else:
                run.dropped["probes"] += 1

    def restore(self, run: Run):
        spec, t = run.spec, run.target
        self._phase(run, "restore", spec.recover_s)
        with self._lock:
            self._mark(run, "restore")
        action, unbound = bind_restore(spec.restore(t), run)
        if action is None:  # no instance to bind to: nothing is sent (C23); the watchdog's timer reverts it
            ok, err, note = False, "", unbound
        else:
            ok, err = self.act(run, action)
            note = unbound
        res = run.rec["actions"][-1].get("response") if ok and action is not None else None
        # C23: what the restore did to the instance this run injected
        restored = {"instance": action["body"].get("instance") if action and isinstance(action.get("body"), dict)
                    else None, "restored": None, "ended_how": None, "ended_at": None, "active_instance": None,
                    "sent": action is not None}
        if ok and isinstance(res, dict) and res.get("restored") in (True, False):
            restored.update({k: res.get(k) for k in ("restored", "ended_how", "ended_at", "active_instance")})
        elif not ok and "instance changed" in err:
            restored["restored"] = False
        if ok and isinstance(res, dict) and res.get("restored") is False:
            how = res.get("ended_how")
            note = _join(note, "the ops helper had already ended this fault instance before the restore"
                         + (f" ({how})" if how else " (how it ended not said)") + "; nothing was reverted by the run"
                         + (f"; another instance ({res['active_instance']}) holds the label and was left alone"
                            if res.get("active_instance") else ""))
        elif not ok and "instance changed" in err:
            note = _join(note, f"the ops helper did not restore: the fault on that target is no longer the instance "
                               f"this run injected ({err}); a fault someone else placed there was left alone")
        elif not ok and "has no fault" in err:
            note = _join(note, "the ops helper had no fault left to revert (its watchdog timer ran out, or the "
                               "injection failed)")
        elif not ok and action is not None:
            note = _join(note, f"restore request failed: {err}")
        with self._lock:
            self._mark(run, "restore_done")
            since = run.marks["restore_done"]
        m0, checks = self.clock.mono(), []
        label = fault_label(t["what"], t["n"]) if not spec.workload and "n" in t else None
        containers = [("zookeeper", m) for m in t.get("members", [])] if t.get("what") == "zookeeper" else \
            [(t["what"], t["n"])] if label else []
        status: dict = {}  # "what-n" -> {"status", "at" (monotonic), "error"}, every read timed

        def read_status():
            for what, n in containers:
                at = self.clock.mono()
                try:
                    status[f"{what}-{n}"] = {"status": self.lab.container_status(what, n), "at": at, "error": ""}
                except Exception as e:  # noqa: BLE001 - unknown, not "running"
                    status[f"{what}-{n}"] = {"status": None, "at": at, "error": str(e)[:200]}

        def container_checks(now):
            out = []
            for what, n in containers:
                st = status.get(f"{what}-{n}") or {}
                seen = st.get("status")
                # aged from when its read was requested (no later than the status it returned), at
                # `now`: older than CONTAINER_FRESH_S it no longer confirms anything (finding 4)
                age = None if "at" not in st else now - st["at"]
                ok = None if seen is None or age is None or not 0 <= age <= CONTAINER_FRESH_S else seen == "running"
                out.append(check(f"container {what}-{n} running", ok,
                                 {"status": seen, "read_s_ago": None if age is None else shown(age, 1),
                                  **({"error": st["error"]} if st.get("error") else {})} if st else "not read",
                                 "a status read after the restore, confirmed at the moment recovery is declared "
                                 f"(read no more than {CONTAINER_FRESH_S:.0f} s before it)"))
            return out

        def evaluate(s):
            checks = list(spec.recovered(s, t, since))
            labels = [label] if label else self.fault_labels(run)  # an outage's tracked stop faults
            if labels:
                checks.insert(0, check("fault gone from the ops helper's list",
                                       None if s["faults"] is None or not fresh(s, "faults")
                                       or not within(obs_at(s, "faults"), since)
                                       else not set(labels) & set(s["faults"]), {"faults": s["faults"], "ours": labels},
                                       "a fresh list, read after the restore, without them"))
            return checks, 1 if labels else 0

        verified, status_at, first, lag, lag_bound = False, None, True, None, False
        while True:
            r, s = self.tick(run, interruptible=False)
            lag = None
            if first and action is None:  # say what the first reading after it showed on the label; act on nothing
                note = f"{note}; {label_fault_seen(s, fault_label(t['what'], t['n']))}"
            first = False
            if containers and (status_at is None or self.clock.mono() - status_at >= 5):
                read_status()  # every container, every time: no status is kept as a latch
                status_at = self.clock.mono()
            checks, at = evaluate(s)
            if all(c["ok"] for c in checks):
                if containers:
                    if self.clock.mono() - status_at > 1:
                        read_status()  # the other checks hold now: confirm the containers at this same moment
                        status_at = self.clock.mono()
                    # the container reads block: the reading the checks held on is older now, and a
                    # client may have gone meanwhile (audit round 16, finding 4): read again
                    r, s = self.tick(run, interruptible=False, wait=False)
                # admission: the evidence judged as it stands now, every reading aged to this moment
                now = self.clock.mono()
                # C59: aged from the reading's own capture, never from its request (time spent
                # waiting for the lab's lock before the capture is no age of what it observed);
                # without a capture time, from the request: an upper bound (audit round 17, finding 8)
                ref, lag_bound = evidence_ref(run)
                lag = max(0.0, now - ref)
                checks, at = evaluate(compact(aged_reading(r, lag), run.rec["phase"]) if lag else s)
                checks[at:at] = container_checks(now)
            else:
                checks[at:at] = container_checks(self.clock.mono())
            if all(c["ok"] for c in checks):
                verified = True
                break
            if self.clock.mono() - m0 >= spec.recover_s:
                break
        took = shown(self.clock.mono() - m0, 1)
        with self._lock:
            if verified:
                self._mark(run, "recovered")
            # evidence_age_s (C59): how long before the admission the reading its checks were judged on
            # was captured (Lab.reading's capture_mono), they being aged by it (aged_reading); where
            # the lab gave no capture time, since it was requested: an upper bound, ceiled to the
            # millisecond (C52c), and evidence_age_upper_bound says so; null where the last checks
            # did not reach admission (judged on that tick's reading as captured)
            run.rec["recovery"] = {"verified": verified, "took_s": took, "bound_s": spec.recover_s,
                                   "checks": checks, "note": note, "restore": restored,
                                   "evidence_age_s": None if lag is None else
                                   math.ceil(lag * 1000 - 1e-6) / 1000 if lag_bound else shown(lag, 3),
                                   "evidence_age_upper_bound": None if lag is None else lag_bound}
        failing = "; ".join(f"{c['name']} (observed {c['observed']})" for c in checks if not c["ok"])
        self._outcome(run, "ok" if verified else "failed",
                      f"recovery verified after {took} s" if verified else
                      f"recovery NOT verified within {spec.recover_s} s: {failing}")

    def after(self, run: Run):
        if run.abort.is_set() or not run.marks.get("inject"):
            return
        m0 = self.clock.mono()
        self._phase(run, "after", run.spec.after_s)
        last_probe = [None]

        def each(s):
            if run.spec.probe and len(run.probes) < 200 and (last_probe[0] is None or
                                                             self.clock.mono() - last_probe[0] >= 3):
                last_probe[0] = self.clock.mono()
                self.probe(run)
        note = self.window(run, m0, run.spec.after_s, "after", each)
        with self._lock:
            self._mark(run, "after_end")
        self._outcome(run, "ok" if "recovered" in run.marks else "unverified",
                      ("" if "recovered" in run.marks else "measured although recovery was not verified") + note)

    def reconcile(self, run: Run):
        self._phase(run, "reconcile", 130)
        if run.abort.is_set():
            self._set(run, reconcile={"skipped": "the run was stopped by request; loss not assessed"})
            self._outcome(run, "skipped", "stopped by request")
            return
        m0 = self.clock.mono()
        with self._lock:
            if "reconcile" not in run.marks:
                self._mark(run, "reconcile")
        while self.lab.reading().get("draining") and self.clock.mono() - m0 < 130:
            self.clock.sleep(1)
        try:
            rep = self.lab.reconcile(run.mark)
        except (ValueError, RuntimeError) as e:
            self._set(run, reconcile={"skipped": f"could not reconcile: {e}"})
            self._outcome(run, "failed", str(e))
            return
        self._set(run, reconcile=rep)
        w = rep.get("window") or {}
        self._outcome(run, "ok" if delivery_evidence(rep)["drained"] else "not drained",  # C41: explicit true
                      rep.get("why_not") or f"{w.get('attempted', '?')} messages in the window classified")

    def evaluate(self, run: Run, failed=False):
        self._phase(run, "evaluate")
        with self._lock:
            self._mark(run, "end")
        evs, run.events_dropped = self.lab.events_since(run.event_id0)
        run.events = evs
        labels = self.fault_labels(run)
        if run.spec.read_back and labels and run.marks.get("inject"):
            try:  # ended records: every read-back to each fault's end, and how it ended (C10)
                hist = self.lab.fault_commands(labels, run.rec["started"])
            except Exception as e:  # noqa: BLE001 - not read: an end on the helper's timer is then not established
                hist = {"error": f"{type(e).__name__}: {e}"[:200], "ended": None}
            with self._lock:
                run.fault_hist = hist
        m = self._measure(run)
        measured = {k: m.summary(k) for k in ("baseline", "during", "after") if k == "baseline" or run.marks.get("inject")}
        if "during" in measured and m.effect is not None:
            if m.verified():
                measured["during"]["basis"] = (f"the fault's verified lifetime (ops helper read-backs: "
                                               f"{m.effect['assumption']})")
            else:  # nothing verified: the requested window, as the workload's own behaviour only
                measured["during"] = {**m.summary("during", cut=False),
                                      "basis": "the requested window (injection to restore); the fault was not "
                                               "verified in place, so this is the workload's own behaviour, not the "
                                               "fault's effect"}
        state = run.rec["state"]
        if failed:
            v = inconclusive(f"the run failed in {self._failed_phase(run)}: {run.rec['error']}")
            state = "failed"
        elif state == "aborted" and not run.marks.get("inject"):
            p = next((p for p in run.rec["phases"] if p["outcome"] == "failed"), None)
            v = inconclusive(f"not started: {p['detail']}" if p else "stopped by request before anything was injected")
        elif state == "failed":
            v = inconclusive(f"the fault could not be injected: {run.rec['actions'][-1].get('error') if run.rec['actions'] else '?'}")
        elif run.abort.is_set():
            v = inconclusive(f"stopped by request during {self._stopped_phase(run)}", [
                i for k in ("baseline", "during") if k in measured for i in traffic_items(measured[k], k)])
            state = "aborted"
        else:
            state = "done"
            eff = m.effect or {}
            if why := clock_step(run.marks, run.mono):
                v = inconclusive(why, traffic_items(measured["during"]))
            elif run.spec.workload and "effect" not in run.marks:
                v = inconclusive("the workload change was not observed in effect: the clients did not all reconnect "
                                 "with the new settings before observation ended",
                                 traffic_items(measured["during"]))
            elif run.spec.read_back and not eff.get("covered"):
                v = inconclusive(uncovered_why(eff), traffic_items(m.summary("during", cut=False), "requested window, the workload's own behaviour"))
            elif why := self.too_short(m):
                v = inconclusive(why, traffic_items(measured["during"]))
            elif why := gaps(m):
                v = inconclusive(why, traffic_items(measured["during"]))
            else:
                v = run.spec.judge(m)
        outcome, text, items = self.add_fault_effect(run, m, *v)
        outcome, text, items = self.add_interventions(run, outcome, text, items)
        text, items = self.add_recovery(run, text, items)
        text, items = self.add_delivery(run, text, items)
        self._set(run, verdict={"outcome": outcome, "text": text, "measurements": items},
                  measurements=measured, state=state, fault_effect=m.effect)
        self._outcome(run, "ok", outcome)

    @staticmethod
    def _failed_phase(run):
        return next((p["name"] for p in reversed(run.rec["phases"]) if p["name"] != "evaluate"), "?")

    @staticmethod
    def _stopped_phase(run):
        return next((p["name"] for p in run.rec["phases"] if p["outcome"] == "stopped"), run.rec["phase"])

    @staticmethod
    def too_short(m: Measure) -> str:
        """Why the fault's verified lifetime leaves nothing to judge, or ''."""
        eff = m.effect or {}
        if not eff.get("covered"):
            return ""
        span = m.span("during")
        if span >= 2:
            return ""
        t0 = eff["requested"][0]
        b = eff.get("bad")
        said = (f"; the ops helper's read-back of {b['label']} {fault_bad_said(b)} +{b['at'] - t0:.1f} s after the "
                "injection") if b else ""
        return f"the fault was verified in effect for only {max(0.0, span):.1f} s of the window{said}"

    @staticmethod
    def add_fault_effect(run, m: Measure, outcome, text, items):
        """The fault's requested lifetime (injection to restore) beside the lifetime its read-backs
        verified, which is the only one judged; the verdict says so, with the assumption that the
        fault held between read-backs, and where a read-back said it no longer held, or could not be
        read, it says that too."""
        eff = m.effect
        if not eff or not eff["labels"]:
            return outcome, text, items
        t0 = eff["requested"][0]

        def rel(x):
            return None if x is None else shown(x - t0, 1)
        items = items + [item("fault requested in effect", f"+0 to +{m.span('during', cut=False):.0f}", "s",
                              "injection to restore"),
                         item("fault verified in effect (ops helper read-backs)",
                              None if eff["verified_from"] is None else
                              f"+{rel(eff['verified_from'])} to +{rel(eff['verified_to'])}", "s",
                              f"{eff['read_backs']} read-backs in place"
                              + (f" ({eff['rejected_future']} dated after the list that showed them, not counted)"
                                 if eff.get("rejected_future") else "")
                              + "; where several faults were injected, only the time every one was verified in place"
                                " together; " + (eff.get("assumption") or "a single read-back verifies no interval")),
                         item("assumed between read-backs", eff.get("assumption"), "",
                              "what the verified window rests on: the read-backs are points in time")]
        b = eff["bad"]
        if eff.get("covered"):
            text += (f" The fault's effect was judged only from +{rel(eff['verified_from'])} to "
                     f"+{rel(eff['verified_to'])} s after the injection, between the ops helper's read-backs that "
                     f"verified it: {eff['assumption']}; nothing measured outside that window counts toward it.")
            if b:
                text += (f" The ops helper's read-back of {b['label']} {fault_bad_said(b)} +{b['at'] - t0:.1f} s after "
                         "the injection.")
        return outcome, text, items

    @staticmethod
    def add_interventions(run, outcome, text, items):
        """Requests to the lab's API that may have changed the cluster or the workload while the run
        measured (any not refused and not answered before the baseline, including one still
        pending, and any dropped past the cap and not known to be refused) make the verdict
        inconclusive: what was read cannot be attributed to the experiment alone."""
        xs = run.rec["interventions"]
        lost = run.dropped["interventions"] - run.dropped["interventions refused"]
        if not xs and not lost:
            return outcome, text, items
        t0 = run.marks.get("baseline", run.rec["started"])
        hits = [x for x in xs if not known_refused(x) and (x.get("done_t") is None or x["done_t"] >= t0)]
        items = items + [item("requests to the lab's API during the run", len(xs) + run.dropped["interventions"], "",
                              f"{len(hits)} kept and {lost} dropped could have changed what was measured")]
        if not hits and not lost:
            return outcome, text, items
        said = "; ".join(f"{x['path']} {json.dumps(x['body'], default=str)[:80]} at {x['t'] - run.rec['started']:+.0f} s "
                         f"({x['phase']}, {x['outcome']})" for x in hits[:5]) + (" ..." if len(hits) > 5 else "")
        said += (f"{'; ' if said else ''}{lost} more not kept, whose outcome is not known to be a refusal" if lost
                 else "")
        why = (f"{len(hits) + lost} request(s) to the lab's API during the run could have changed the cluster or the "
               f"workload ({said}), so the readings cannot be attributed to the experiment alone")
        if outcome != "inconclusive":
            return "inconclusive", f"Inconclusive: {why}. Readings: " + text.removeprefix("Measured: "), items
        return outcome, text + f" Also, {why}.", items

    @staticmethod
    def add_recovery(run, text, items):
        rec = run.rec["recovery"]
        if rec is None:
            return text, items
        items = items + [item("recovery verified", rec["verified"], "", f"within {rec['bound_s']} s"),
                         item("recovery took", rec["took_s"] if rec["verified"] else None, "s")]
        if not rec["verified"]:
            failing = "; ".join(f"{c['name']} (observed {c['observed']})" for c in rec["checks"] if not c["ok"])
            text += f" Recovery was NOT verified within {rec['bound_s']} s: {failing}."
        else:
            text += f" Recovery verified from readings {rec['took_s']:.0f} s after the restore."
        return text, items

    @staticmethod
    def add_delivery(run, text, items):
        """What the reconciliation measured: delivery to the lab's consumers. Whether a message not
        delivered was stored is not measured, so it is never said."""
        rep = run.rec["reconcile"]
        if not rep:
            return text, items
        if "skipped" in rep:
            return text + f" Loss not assessed: {rep['skipped']}.", items
        w = rep.get("window") or {}
        span = "of the run window" if w.get("from") == "mark" else "of the workload epoch started by the run"
        ev = loss_evidence(rep)  # C41: the same predicates as the page and the reassessment
        drained, gap, unident, why = ev["drained"], ev["gap"], ev["unident"], ev["why"]
        missing, settled = ev["missing"], ev["settled"]
        if not settled and not unident:  # established, but the window has no count of what is missing
            unident = ev["reasons"]["missing"]
        amb_got = first_of(w, "ambiguous_delivered", "ambiguous_stored")
        amb_not = first_of(w, "ambiguous_not_delivered", "ambiguous_not_stored")
        # C38: the window's anomaly counts are lower bounds while any delivery of the epoch was not
        # checked (or that is not known): any unchecked one may be one of the window's messages
        lb, unchecked = report_coverage(rep)
        if drained and settled:
            missing_item = item(f"acknowledged, not delivered by the end of a complete drain ({span})", missing)
        elif drained:
            missing_item = item(f"acknowledged, not observed delivered by the end of a complete drain ({span})",
                                missing, "", f"whether they were delivered is not known: {unident}")
        else:
            missing_item = item(f"acknowledged, not observed delivered; drain incomplete ({span})", missing)
        items = items + [item("reconciliation drain complete", drained, "", why),
                         item("every delivery identified", ev["identity_t"], "", gap),
                         missing_item,
                         item("sends never answered", w.get("unanswered")),
                         item("ambiguous sends delivered / not observed delivered", f"{amb_got} / {amb_not}", "",
                              "whether a send that was not delivered was stored is not measured"),
                         item("rejected sends delivered anyway", w.get("rejected_delivered")),
                         anomaly_item("out-of-order messages (first delivery)", w.get("reordered"),
                                      f"messages {span} first delivered after a later message of their conversation",
                                      lb, unchecked),
                         anomaly_item("messages delivered more than once", w.get("dup_messages"), span, lb, unchecked),
                         anomaly_item("messages delivered again after a later message",
                                      w.get("dup_reordered_messages"), span, lb, unchecked),
                         anomaly_item("messages processed more than once", w.get("dup_processed_messages"), span,
                                      lb, unchecked)]
        if not drained:
            return text + (f" Loss not assessed: the drain did not complete ({why}); by then {missing} acknowledged "
                           f"messages {span} were not observed delivered."), items
        amb = (f"of the sends that failed ambiguously, {amb_got} were delivered and {amb_not} were not observed "
               "delivered (whether those were stored is not measured).")
        if not settled:
            return text + (f" Loss not established: after a complete drain, {missing} acknowledged messages {span} "
                           f"were not observed delivered, but {unident}; {amb}"), items
        return text + (f" After a complete drain, {missing} acknowledged messages {span} were not delivered; "
                       f"{amb}"), items

    @staticmethod
    def fault_labels(run) -> list:
        """Labels of the ops helper's faults this run injected or restored."""
        out = set()
        for a in run.rec["actions"]:
            req = a.get("request") or {}
            body = req.get("body") or {}
            if req.get("path") in ("/fault", "/restore") and body.get("what") and body.get("n") is not None:
                out.add(fault_label(body["what"], body["n"]))
            # /op actions that the helper tracks as faults (a ZooKeeper outage) name them in the reply
            for f in (a.get("response") or {}).get("faults") or []:
                if isinstance(f, dict) and f.get("label"):
                    out.add(f["label"])
        return sorted(out)

    def finish(self, run: Run):
        with self._lock:
            run.rec["ended"] = self.clock.time()
            if run.rec["phases"] and run.rec["phases"][-1]["ended"] is None:
                self._close_phase(run, run.rec["ended"], self.clock.mono())
            run.rec.update(phase=None, deadline=None)
            run.deadline_mono = None
        try:
            got = self.lab.records_window(run.rec["started"], run.rec["ended"], RECORDS_PER_RUN)
        except Exception as e:  # noqa: BLE001
            got = {"error": str(e)[:200]}
        self._set(run, records=got)
        labels = self.fault_labels(run)
        if labels:  # every command the helper ran for them, the watchdog's included, read fresh
            try:
                fc = self.lab.fault_commands(labels, run.rec["started"])
            except Exception as e:  # noqa: BLE001
                fc = {"labels": labels, "read_at": None, "error": str(e)[:200], "active": None, "ended": None}
            self._set(run, fault_commands=norm_fault_commands(fc))
        self.persist(run)
        with self._lock:
            rec = json.loads(json.dumps(self._record(run), default=str))
            self.recent[run.id] = rec
            while len(self.recent) > 20:
                self.recent.popitem(last=False)
            self.history.insert(0, summary(rec))
            del self.history[HISTORY_CAP:]
            self.current = None
        self.store.prune()

    def persist(self, run: Run):
        with self._lock:
            rec = json.loads(json.dumps(self._record(run), default=str))
        rec["persist_error"] = ""  # what lands on disk was saved
        err = self.store.save(rec)
        with self._lock:
            run.rec["persist_error"] = err

    def _record(self, run: Run) -> dict:
        """The full evidence record. Call with the lock held."""
        lim = [{"what": "series", "how": "the lab's own clients count every send, ack, error and delivery; kept "
                                         "per second, taken in the lab's delivery order (incarnation, seq), never "
                                         "by wall time", "dropped": run.dropped["series"],
                "without_cursor": run.dropped["series without a cursor"],
                "cursor_resets": run.dropped["series cursor resets"]},
               {"what": "readings", "how": "the observer's sources, sampled once a second by the run: changes "
                                           "faster than that are not seen", "dropped": run.dropped["readings"]},
               {"what": "publish latency", "how": "every acknowledged send is offered; a uniform sample of "
                                                  f"at most {LAT_KEEP} per window is kept",
                "windows": {k: {"n": v.n, "kept": len(v.items)} for k, v in run.lat.items()}},
               {"what": "acks per ledger", "how": "every acknowledged send's ledger id, per partition, from "
                                                  "the producer callbacks", "dropped": run.dropped["ack ledgers"]},
               {"what": "events", "how": "the lab's event log keeps its last 400 events",
                "dropped": run.events_dropped},
               {"what": "broker probes", "how": "ownedNamespaces asked of the target broker itself every 3 s",
                "dropped": run.dropped["probes"]},
               {"what": "message records", "how": f"records with a finding timed inside the run window, at most "
                                                  f"{RECORDS_PER_RUN}, showing only those findings; the store itself "
                                                  "is bounded (see dropped)"},
               {"what": "acks per second", "how": "per partition and ledger, the first and last ack of each second "
                                                  "and the longest time between consecutive acks inside it (at most "
                                                  "3600 seconds per ledger)", "dropped": run.dropped["ack seconds"]},
               {"what": "stale ack times", "how": "the time of each ack on an older ledger after a newer one, at most "
                                                  "1000 per partition", "dropped": run.dropped["stale ack times"]},
               {"what": "stale ack times in grace", "how": "the time of each ack on an older ledger within "
                                                           f"{STALE_GRACE:.0f} s of a newer ledger's first ack, at "
                                                           "most 1000 per partition",
                "dropped": run.dropped["stale grace ack times"]},
               {"what": "interventions", "how": "every request to the lab's API that can change the cluster or the "
                                                "workload while the run was active, kept from before it is carried "
                                                "out (outcome pending until answered), at most 100: past that the "
                                                "oldest refused one makes room, else the new one is dropped",
                "dropped": run.dropped["interventions"],
                "dropped_refused": run.dropped["interventions refused"]},
               {"what": "fault commands", "how": "the ops helper's fault list and history with every command, read "
                                                 "once when the run ended; the helper keeps a bounded history"}]
        return {**run.rec, "marks": dict(run.marks), "marks_mono": dict(run.mono),
                "readings": list(run.samples), "series": list(run.series),
                "events": list(run.events), "probes": list(run.probes),
                "acks": {str(p): {str(lid): v for lid, v in per.items()} for p, per in run.acks.items()},
                "stale_acks": {str(p): n for p, n in run.stale_acks.items()},
                "stale_ack_times": {str(p): list(ts) for p, ts in run.stale_times.items()},
                # acks on an older ledger within STALE_GRACE of the newer one's first ack (kept apart,
                # never counted as stale): per partition, how many and when
                "stale_acks_in_grace": {str(p): {"n": n, "times": list(run.grace_times.get(p, []))}
                                        for p, n in run.grace_acks.items()},
                "ack_seconds": {str(p): {str(lid): {str(sec): fl for sec, fl in secs.items()} for lid, secs in per.items()}
                                for p, per in run.ack_secs.items()},
                "ack_seconds_partition": {str(p): {str(sec): fl for sec, fl in secs.items()}
                                          for p, secs in run.part_secs.items()},
                "capture": lim, "dropped": dict(run.dropped)}
