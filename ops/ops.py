"""Run a fixed set of docker operations for the lab UI's buttons.

It holds the Docker socket (root on the Docker host), so it accepts nothing but these, with
every name built from validated parts:

  stop, kill, pause, unpause or start one broker, bookie or ZooKeeper member by number
  (starting bookie 4 brings up the spare);
  a ZooKeeper outage: stop 1 to 3 members for 5 to 20 seconds, then start them again;
  scale brokers to a count.

Faults for the fault bench, each on one target and always on a timer (5 to 300 s), after
which a watchdog reverts it:

  stop (docker stop), kill (SIGKILL), pause (docker pause: the cgroup freezer): reverted by
  start or unpause;
  delay (optionally with jitter), loss, isolate (100% loss): tc netem on the target's eth0.
  netem acts on packets the target sends; loss is a configured drop probability, not a
  measured fraction;
  partition: iptables rules in the target's network namespace between the target and chosen
  peers (ZooKeeper, bookies, the other brokers, the proxy, the client apps) that match every
  packet from or to those peers' addresses, resolved when it starts, with DROP or REJECT.
  Descriptions and messages state what was configured or requested and what was read back,
  never an outcome on the traffic or on either end.

A ZooKeeper outage is one stop fault per member, tracked like any other.

A fault, or a stop, kill, pause, unpause or start by number, may name the container it means
(expect_id: its full id). ops inspects the target first and refuses with 409, doing nothing,
if the container there now has another id or is gone; the action then goes by that id. Each
fault gets an immutable instance id ("<incarnation>:<n>") when it is injected: in the reply,
in the fault list, in its history entry and in the state file, so a restarted ops reports the
same instance. Its container id is shown with it (container_id). A restore may name the
instance it means (instance): ops then reverts the fault on that target only if it is that
instance; if that instance already ended it says so (200, restored: false, ended_how from its
history entry) and does nothing; any other case is a 409, nothing done.

Every error reply to a POST says whether the request changed anything (mutated): false when no
command that can change a container ran and no fault it listed is still listed (validation
refusals, the expected-container 409, a barrier or a busy ops; the read-only inspections it ran
do not count); true when such a command ran to completion with exit 0 (it may have been undone
since: the error says); null when ops cannot say (one ran and failed or timed out, or a fault it
listed stays listed for the watchdog to revert).

Every fault is written to the state volume before anything is done to its target: what it
is, the target's container id and start time, its phase and its cleanup status. After a
restart the faults are read back and the watchdog carries on with them; one caught halfway
through injection is reverted at once. Each saved fault and history record is validated first,
every nested field its consumers read included, and a fault's kind must agree with what it
records (delay, loss, isolate: netem only; partition: its partition only; stop, kill, pause:
neither): a malformed one is not carried on with, the file is kept beside the new one, and
every fault not carried on with is listed as an unresolved cleanup obligation (store.unresolved).
Obligations are saved in the state file apart from the faults, survive restarts, and leave
that list only by a read-back of their container showing it running (process faults), free of
netem and partition rules (network faults), or both (kind unknown), or by POST
/unresolved/ack {id, note?}; either way they are kept in store.unresolved_resolved. The
service, watchdog and HTTP start regardless. A fault leaves the list only when a read-back shows
it gone: the container running again (process faults), or the qdisc or rules absent from
its network namespace, or Docker reporting that namespace gone (network faults). A revert
that fails keeps the fault listed with its error, and the watchdog keeps retrying it.

Network faults are applied from a throwaway helper container that shares the target's network
namespace (joined by container id), read back (tc qdisc show, iptables -S) and refused unless
exactly what was asked is in place. Each helper is named and labelled by ops; one whose command
times out is removed and read back gone, and the audit lists any left. While a fault is active
it is read back again every CHECK_EVERY seconds; every read-back, with the times it started and
completed and its outcome, stays with the fault and its history entry (bounded), with the gaps
between them. Read-backs run in their own threads, one at a time per target, never holding the
target's lock, so a revert never waits for one; a read-back that runs past CHECK_BOUND, or whose
fault starts being reverted, is abandoned and recorded as unknown. A fault whose time is up but
whose revert cannot start yet says so (restore: overdue, and what holds its target). Whether a
stopped container's namespace can still hold a fault is decided by one predicate (netns) for
restores, read-backs and the audit: unknown is never taken for gone.

Every command ops runs is recorded with its exit code, output, duration and any environment
override, and numbered in one journal (GET /journal), written to its own file as it starts and
again as it ends (running, then done, timeout or failed_to_start), each time with a new
revision number from the same counter, so a reader polling by revision sees the result.
Numbers are reserved on disk before use and never given twice, across restarts. A fault keeps
its own commands (injection, every periodic read-back, the revert) and so does its history
entry. Every record is bounded, and what is dropped to bound it is counted.

On start it loads the faults, starts the watchdog, the read-backs and the HTTP service, then
clears leftovers of a previous run that the state does not account for, one container at a
time under that container's lock: unpauses paused lab containers and removes netem and
partition rules from every running one, reading each back. One it cannot clear becomes a
tracked fault. It does not start stopped containers it has no record of: a stopped one may be
meant to be (a spare bookie, a scaled-down broker). Until that check is done, new faults and
operations are refused (a barrier); restores and reads are not.

A barrier (POST /barrier) refuses new faults and operations while it is held, so that a restore
and the read-back of the actual state that follows (GET /audit) are not raced by a new fault.
It has an id and belongs to this ops process (INCARNATION); renewing it proves it was held
without a break, and an expired one, or one from before a restart, cannot be renewed.
Sealing it ({"seal": token}) checks, by this process's monotonic clock, that it is still held
(so held without a break since it was taken) and then holds it with no end for the rest of this
process's life. `crashlab down` renews its barrier before each step and seals it for the
shutdown, then stops ops itself before anything else, and checks from Docker that the ops
container that sealed it exited and was neither restarted nor recreated: nothing compares wall
clocks, so a step of either clock never makes a lapsed barrier look held. The audit also says
when an operation that changes containers overlapped it.

Timers and the age of read-backs are measured on the monotonic clock; wall-clock times are kept
for display and to correlate with other records. After a restart a fault's remaining time is
taken from its wall-clock end, never longer than its timer, and a fault whose recorded start
is in the future (the clock went back) is reverted at once.

One request runs at a time. Reverts run apart from requests, one at a time per target, so a long
request does not hold up another fault's cleanup. Request bodies are decoded strictly: no NaN,
Infinity, overflowing number or duplicate key, and every number is checked for type and range
before it is used, and arrays and objects nest at most MAX_DEPTH deep; anything else is a 400
with the error. A request's line, headers and body must all arrive within REQUEST_DEADLINE_S
of its connection being accepted (an absolute deadline; no single read waits longer than
REQUEST_IDLE_S either), else 408 (the connection is closed, and an incomplete request is never
dispatched: the read raises on expiry rather than ending the stream). It listens only on the compose
network; nothing publishes its port.
"""
import collections
import contextlib
import io
import ipaddress
import itertools
import json
import math
import os
import re
import secrets
import shlex
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PROJECT = os.environ.get("OPS_PROJECT", "pulsar-crashlab")
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", "/project/docker-compose.yml"]
COUNT = {"broker": 4, "bookie": 4, "zookeeper": 3}  # highest number of each
VERBS = ("stop", "kill", "pause", "unpause", "start")
LOCK = threading.Lock()  # one request at a time
STATE = threading.RLock()  # FAULTS, HISTORY and the state file
HELPER_IMAGE = os.environ.get("OPS_TC_IMAGE", f"{PROJECT}-ops")  # this image: it has tc and iptables
STATE_FILE = os.path.join(os.environ.get("OPS_STATE_DIR", "/state"), "faults.json")
FAULT_KINDS = ("stop", "kill", "pause", "delay", "loss", "isolate", "partition")
PROCESS = ("stop", "kill", "pause")
EXPECT = {"stop": "exited", "kill": "exited", "pause": "paused"}  # the target's state while the fault holds
MIN_SECS, MAX_SECS = 5, 300
FAULTS: dict[str, dict] = {}  # container name -> the active fault
HISTORY_MAX = 200
HISTORY: collections.deque = collections.deque(maxlen=HISTORY_MAX)  # ended faults, oldest first
JOURNAL_MAX = 1000
JOURNAL: collections.deque = collections.deque(maxlen=JOURNAL_MAX)  # every command ops ran, oldest first
JLOCK = threading.Lock()  # JOURNAL, COUNTS["journal_*"], JSTORE and the journal file
# journal_seq: the last number given (a command's seq, or a later rev of it), never given again
# *_saturated: the count beside it reached COUNT_MAX and stopped there (bump)
COUNTS = {"history_dropped": 0, "journal_dropped": 0, "journal_seq": 0, "journal_dropped_through_rev": 0,
          "history_dropped_saturated": False, "journal_dropped_saturated": False}
RESERVE = 1000  # journal numbers reserved on disk at a time, ahead of use
JSTORE = {"reserved": 0, "lines": 0, "error": None, "error_at": None, "failures": 0, "load_error": None,
          "loaded_from": None, "kept_aside": None, "keep_pending": None}
GEN = {"n": 0}  # bumped whenever the fault list changes, so a read-back can tell it raced a change
ACTIVITY = {"gen": 0, "busy": 0}  # operations that change containers: bumped as each starts and ends
INCARNATION = secrets.token_hex(8)  # this ops process; a barrier or read-back from another is not ours
# unresolved: faults an earlier run recorded that this one could not carry on with, open until
# resolved by a read-back or acknowledged; unresolved_resolved: those closed (see obligations)
STORE = {"path": STATE_FILE, "loaded_at": None, "load_error": None, "saved_at": None, "save_error": None,
         "unresolved": [], "unresolved_resolved": [], "unresolved_resolved_dropped": 0,
         "unresolved_resolved_dropped_saturated": False, "kept_aside": []}
STARTUP = {"at": None, "done_at": None, "recovered": [], "notes": [], "errors": [], "commands": [],
           "commands_dropped": 0, "previous": None}
HOLDS: dict[str, dict] = {}  # barrier token -> {reason, since, until, until_m}: refuse new faults and ops
MAX_HOLD = 900
CTX = threading.local()  # .by: what ran a command (a request, the watchdog, a read-back, startup)
MAX_ERRORS = 50  # kept per fault, the rest counted
MAX_CHECKS = 100  # periodic read-back outcomes kept per fault, the rest counted
TARGETS = {**COUNT, "proxy": 1}
PEER_GROUPS = {"zookeeper": "zookeeper", "bookies": "bookie", "brokers": "broker", "proxy": "proxy",
               "clients": "lab"}  # peer group -> the container name part
PULSAR_SERVICES = ("zookeeper", "bookie", "broker", "proxy")
PULSAR_NAME = re.compile(rf"{re.escape(PROJECT)}-({'|'.join(PULSAR_SERVICES)})-\d+")
ACTIONS = ("DROP", "REJECT")
CHAIN = "LAB-PARTITION"  # every partition rule lives in this chain, so cleanup removes exactly them
REVERT_TRIES = 3
CHECK_EVERY = 10  # seconds between read-backs of an active fault
MAX_COMMANDS = 300  # kept per fault: how it started and the latest tries
REMOVE_CHAIN = (f"while iptables -D INPUT -j {CHAIN} 2>/dev/null; do :; done; "
                f"while iptables -D OUTPUT -j {CHAIN} 2>/dev/null; do :; done; "
                f"iptables -F {CHAIN} 2>/dev/null; iptables -X {CHAIN} 2>/dev/null; true")


class Conflict(Exception):
    """The request names something that is no longer so (an expected container id): 409, and
    nothing was done."""


class OpsError(RuntimeError):
    """A failure that carries more for the response (per-fault results)."""

    def __init__(self, msg: str, **extra):
        super().__init__(msg)
        self.extra = extra


class Unreadable(RuntimeError):
    """Docker could not say what state a container is in."""


def trim(s: str, n: int = 2000) -> str:
    return s if len(s) <= n else f"{s[:n // 2]} ... {s[-n // 2:]}"


def mono() -> float:
    """The clock for timers, deadlines and ages within this process."""
    return time.monotonic()


def clock() -> tuple[float, float]:
    """(wall, monotonic) now: the wall time for display and correlation, the monotonic one for
    durations and ages."""
    return time.time(), mono()


def timed(started: tuple[float, float], **rest) -> dict:
    """A read-back's times: when it started and when it completed (at), on both clocks, and how
    long it took on the monotonic one. at is its completion: what it saw was seen at some moment
    between started_at and at."""
    now, now_m = clock()
    return {"started_at": started[0], "started_m": started[1], "at": now, "at_m": now_m,
            "dur_s": round(now_m - started[1], 3), **rest}


def command_line(args: list[str], env: dict | None) -> str:
    """The command as a shell would take it, environment overrides first. Pure."""
    return " ".join([*(f"{k}={shlex.quote(str(v))}" for k, v in (env or {}).items()), shlex.join(args)])


def journal_path() -> str:
    """The journal's own file, next to the state file: every command's start and result."""
    return os.path.join(os.path.dirname(STATE_FILE), "journal.jsonl")


JOURNAL_SAVED_OUT = 500  # characters of output per journal entry on disk


def jappend(events: list[dict]) -> None:
    """Append events to the journal file and fsync them. Raises OSError, TypeError or ValueError.
    The caller holds JLOCK."""
    path = journal_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    data = "".join(json.dumps(e) + "\n" for e in events)
    with open(path, "a") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    JSTORE["lines"] += len(events)
    JSTORE["error"] = None


def jfail(e: Exception, what: str) -> str:
    """Keep a journal write failure, explicitly, and return it. The caller holds JLOCK."""
    msg = f"could not write {what} to {journal_path()}: {type(e).__name__}: {e}"[:300]
    JSTORE.update(error=msg, error_at=time.time(), failures=JSTORE["failures"] + 1)
    return msg


def next_number() -> int:
    """The next journal number (a seq, or a rev), never given before, by this run or an earlier
    one: numbers are reserved on disk in blocks before they are used, and a start carries on
    after the last reserved. Raises RuntimeError when none is left that is durably reserved.
    The caller holds JLOCK."""
    n = COUNTS["journal_seq"] + 1
    if n > COUNT_MAX:  # unique numbers: never held at the bound (bump), refused
        msg = (f"journal numbering exhausted: {COUNTS['journal_seq']} is the largest number a saved journal may "
               f"hold (COUNT_MAX), and numbers are never given twice")
        JSTORE.update(error=msg, error_at=time.time(), failures=JSTORE["failures"] + 1)
        raise RuntimeError(f"no journal number is left, so the command was not run: {msg}")
    if JSTORE["reserved"] - n < RESERVE // 2:
        through = min(COUNT_MAX, max(n, JSTORE["reserved"]) + RESERVE)
        try:
            jappend([{"ev": "reserve", "through": through}])
            JSTORE["reserved"] = through
        except (OSError, TypeError, ValueError) as e:
            msg = jfail(e, "a block of journal numbers")
            if n > JSTORE["reserved"]:
                raise RuntimeError(f"no journal number is durably reserved, so the command was not run: {msg}") from None
    COUNTS["journal_seq"] = n
    return n


def on_disk(entry: dict) -> dict:
    return entry | {"out": trim(entry.get("out") or "", JOURNAL_SAVED_OUT)}


def jwrite(entry: dict) -> None:
    """Write the entry as it is now (its start, or its result) to the journal file; a failure is
    kept on the entry (persist_error) and in JSTORE. The caller holds JLOCK."""
    try:
        jappend([{"ev": "entry", "entry": on_disk(entry | {"persist_error": None})}])
        entry["persist_error"] = None
    except (OSError, TypeError, ValueError) as e:
        entry["persist_error"] = jfail(e, f"command #{entry.get('seq')} ({entry.get('state')})")
    if JSTORE["lines"] > 4 * JOURNAL_MAX:
        compact()


def compact() -> None:
    """Rewrite the journal file as what the journal holds now, atomically. Never while an
    earlier run's journal file that was not fully read could not be kept aside (JSTORE
    keep_pending): it is retried first, and until it is kept the file is only appended to. The
    caller holds JLOCK."""
    path, tmp = journal_path(), journal_path() + ".tmp"
    pend = JSTORE.get("keep_pending")
    if pend is not None:
        if os.path.exists(path):
            res = preserve(path, pend["tag"], False)
            if not res["ok"]:
                pend["error"] = res["error"]
                jfail(OSError(res["error"]), "the compacted journal (the earlier run's journal file, not fully "
                                             "read, could not be kept aside, so it is not rewritten)")
                return
            JSTORE["kept_aside"] = res["aside"]
        JSTORE["keep_pending"] = None
    events = [{"ev": "reserve", "through": JSTORE["reserved"]},
              {"ev": "dropped", "n": COUNTS["journal_dropped"], "through_rev": COUNTS["journal_dropped_through_rev"],
               "saturated": COUNTS["journal_dropped_saturated"]},
              *({"ev": "entry", "entry": on_disk(e)} for e in JOURNAL)]
    try:
        with open(tmp, "w") as fh:
            fh.write("".join(json.dumps(e) + "\n" for e in events))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        JSTORE["lines"] = len(events)
    except (OSError, TypeError, ValueError) as e:
        jfail(e, "the compacted journal")


def journal(entry: dict) -> None:
    """Number the entry (seq, and rev from the same counter), keep it in the journal, counting
    what the bound drops, and write it to the journal file before the command runs. Raises
    RuntimeError, and the command is not run, when no number can be durably reserved."""
    with JLOCK:
        entry["seq"] = entry["rev"] = next_number()
        if len(JOURNAL) == JOURNAL_MAX:
            bump(COUNTS, "journal_dropped")
            COUNTS["journal_dropped_through_rev"] = max(COUNTS["journal_dropped_through_rev"], JOURNAL[0]["rev"])
        JOURNAL.append(entry)
        jwrite(entry)


def finish(entry: dict, **result) -> None:
    """Record how a command ended: a new rev, so a reader past its start sees it again, and the
    result written to the journal file."""
    with JLOCK:
        entry.update(result)
        try:
            entry["rev"] = next_number()
        except RuntimeError as e:
            entry["persist_error"] = str(e)[:300]
            return
        jwrite(entry)


def call(log: list | None, args: list[str], stdin: str | None = None, timeout: int = 60, env: dict | None = None):
    """Run one command; record it, its exit code, its trimmed output and how long it took in log
    and in the journal. state: running, then done (rc), timeout or failed_to_start (error); rc
    stays null unless it is done."""
    entry = {"cmd": list(args), "line": command_line(args, env), "env": dict(env) if env else None,
             "rc": None, "state": "running", "error": None, "out": "", "t": round(time.time(), 3), "dur_s": None,
             "by": getattr(CTX, "by", None) or "unknown"}
    if stdin:
        entry["stdin"] = stdin
    journal(entry)
    if log is not None:
        log.append(entry)
    t0 = mono()
    changes = changes_containers(args)
    try:
        cap = getattr(CTX, "cap", None)  # a read-back bounds every command it runs
        timeout = min(timeout, cap) if cap else timeout
        r = subprocess.run(args, input=stdin, capture_output=True, text=True, timeout=timeout,
                           env={**os.environ, **env} if env else None)
    except subprocess.TimeoutExpired:
        why = f"timed out after {timeout}s"
        finish(entry, state="timeout", error=why, out=why, dur_s=round(mono() - t0, 3))
        note_command(changes, ok=False)  # it ran; what it did is not known
        raise
    except OSError as e:
        why = f"could not run: {e}"[:300]
        finish(entry, state="failed_to_start", error=why, out=why, dur_s=round(mono() - t0, 3))
        raise RuntimeError(f"could not run {args[0]}: {e}") from None
    finish(entry, state="done", rc=r.returncode, out=trim((r.stdout + r.stderr).strip()),
           dur_s=round(mono() - t0, 3))
    note_command(changes, ok=r.returncode == 0)
    return r


# ---- what a request changed (contract C22) -----------------------------------

def changes_containers(args: list[str]) -> bool:
    """Whether a command ops runs can change a lab container (its state, its qdisc, its rules)
    or the set of lab containers. Only these count as read-only: docker inspect, image inspect,
    ps, version, exec (ops execs only ls), compose ... config, a helper that runs `tc qdisc
    show` or `iptables -S`, and removing one of ops' own helper containers. Anything else
    counts as a change. Pure."""
    a = list(args)
    if a[:1] != ["docker"] or len(a) < 2:
        return True
    if a[1] in ("inspect", "ps", "version", "exec") or a[1:3] == ["image", "inspect"]:
        return False
    if a[1] == "rm":
        names = [x for x in a[2:] if not x.startswith("-")]
        return not names or not all(n.startswith(f"{PROJECT}-ops-helper-") for n in names)
    if a[:len(COMPOSE)] == COMPOSE:
        rest = a[len(COMPOSE):]
        return not ("config" in rest and "up" not in rest)
    if a[1] == "run" and "--entrypoint" in a and HELPER_IMAGE in a:
        i = a.index("--entrypoint")
        if i + 2 >= len(a) or a[i + 2] != HELPER_IMAGE:
            return True
        entry, tail = a[i + 1], a[i + 3:]
        return not ((entry == "tc" and tail[:2] == ["qdisc", "show"]) or (entry == "iptables" and tail == ["-S"]))
    return True


def note_command(changes: bool, ok: bool) -> None:
    """Count a command that can change containers against the request running it (CTX.mut)."""
    m = getattr(CTX, "mut", None)
    if m is not None and changes:
        m["started"] += 1
        m["ok"] += 1 if ok else 0


def track_request() -> dict:
    """Start counting what this request thread changes: commands that can change containers
    (started, and those that completed with exit 0) and the faults it listed (begun)."""
    CTX.mut = {"started": 0, "ok": 0, "begun": []}
    return CTX.mut


def mutation_mark(m: dict | None) -> dict:
    """The counts so far, to judge later only what ran after them (see mutated)."""
    return {"started": m["started"], "ok": m["ok"], "begun": list(m["begun"])} if m else {}


def mutated(m: dict | None, since: dict | None = None) -> bool | None:
    """Contract C22, for an error reply: False when the request changed nothing (no command
    that can change a container ran, and no fault it listed is still listed); True when a
    command that can change one ran to completion with exit 0 (it may since have been undone:
    the error says); None when it cannot say (such a command ran but failed or timed out, or a
    fault it listed stays listed for the watchdog to revert). since: a mutation_mark, to judge
    only what ran after it."""
    if m is None:
        return None
    since = since or {}
    started, ok = m["started"] - since.get("started", 0), m["ok"] - since.get("ok", 0)
    begun = m["begun"][len(since.get("begun", [])):]
    with STATE:
        listed = any((FAULTS.get(name) or {}).get("instance") == inst for name, inst in begun)
    if ok:
        return True
    return None if started or listed else False


def run(args: list[str], log: list | None = None, env: dict | None = None) -> None:
    r = call(log, args, timeout=300, env=env)
    if r.returncode:
        raise RuntimeError((r.stderr or r.stdout).strip()[-400:] or f"exit {r.returncode}")


MAX_BODY = 64 * 1024  # bytes: every request ops takes is far smaller


def refuse_constant(name: str):
    raise ValueError(f"{name} is not a number this service accepts")


def finite_float(text: str) -> float:
    v = float(text)
    if not math.isfinite(v):  # 1e999 is valid JSON, and Python reads it as infinity
        raise ValueError(f"number {text[:40]} is out of range")
    return v


def unique_keys(pairs: list) -> dict:
    dup = sorted(k for k, n in collections.Counter(k for k, _ in pairs).items() if n > 1)
    if dup:
        raise ValueError(f"duplicate keys {dup[:5]}")
    return dict(pairs)


MAX_DEPTH = 32  # arrays and objects nested in a request body: every request ops takes nests 2 deep


def json_depth(raw: bytes | str, limit: int) -> None:
    """Refuse (ValueError) JSON whose arrays and objects nest deeper than limit, before it is
    decoded: the decoder recurses once per level, and a deep enough body would exhaust Python's
    recursion limit. Counts brackets outside strings; the decoder judges everything else. Pure."""
    text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
    depth, in_str, esc = 0, False, False
    for ch in text:
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
        elif ch == '"':
            in_str = True
        elif ch in "[{":
            depth += 1
            if depth > limit:
                raise ValueError(f"JSON nested more than {limit} deep")
        elif ch in "]}":
            depth -= 1


def loads_strict(raw: bytes | str, max_depth: int | None = None):
    """JSON as this service accepts it: no NaN or Infinity, no number that overflows to infinity,
    no integer longer than Python reads (ValueError), no duplicate key, and with max_depth no
    nesting deeper than that. Raises ValueError, never RecursionError."""
    if max_depth is not None:
        json_depth(raw, max_depth)
    try:
        return json.loads(raw, parse_constant=refuse_constant, parse_float=finite_float, object_pairs_hook=unique_keys)
    except RecursionError:  # nested too deep for the decoder (only without max_depth, or a lower recursion limit)
        raise ValueError("JSON nested too deeply to decode") from None


def integer(body: dict, key: str, lo: int, hi: int, default=None, what: str = "") -> int:
    """body[key] as an int from lo to hi, checked before any conversion: an int, or a float with
    no fractional part (1e3 is 1000), never a bool, a string or a value outside the range.
    Raises ValueError."""
    v = body.get(key, default)
    rng = f"{key} is an integer from {lo} to {hi}" + (f" for {what}" if what else "")
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise ValueError(f"{rng}, not {type(v).__name__} {str(v)[:40]}")
    if not lo <= v <= hi:  # compared before int(): a huge or non-finite number never reaches it
        raise ValueError(f"{rng}, not " + (f"a {v.bit_length()}-bit integer" if isinstance(v, int) and v.bit_length() > 64
                                           else str(v)[:40]))
    if isinstance(v, float) and not v.is_integer():
        raise ValueError(f"{rng}, not {v}")
    return int(v)


def number(body: dict, what: str) -> int:
    return integer(body, "n", 1, COUNT[what], 0, what)


def label_of(what: str, n) -> str:
    return {"zookeeper": f"zk{n}", "lab": "clients"}.get(what, f"{what}-{n}")


CONTAINER_ID = re.compile(r"[0-9a-f]{64}")


def expected_id(body: dict) -> str | None:
    """The optional expect_id of a request: the full id (64 hex digits) of the container the
    caller means. Validated here; compared with Docker's answer by check_expected."""
    v = body.get("expect_id")
    if v is None:
        return None
    if not isinstance(v, str) or not CONTAINER_ID.fullmatch(v):
        raise ValueError("expect_id is a full container id: 64 lowercase hex digits")
    return v


def check_expected(expect: str | None, st: dict) -> None:
    """Refuse (Conflict, 409) when the container inspected now is not the one the caller
    expected: it was recreated, or is gone. Called before anything is done to it."""
    if expect is not None and st["id"] != expect:
        found = st["id"][:12] if st["state"] != "missing" and st["id"] else "missing"
        raise Conflict(f"container changed: expected {expect[:12]}, found {found}")


def target(body: dict) -> tuple[str, str]:
    """(container name, label) for a lab target, built only from validated parts."""
    what = body.get("what")
    if not isinstance(what, str) or what not in TARGETS:
        raise ValueError("what is broker, bookie, zookeeper or proxy")
    n = integer(body, "n", 1, TARGETS[what], 1, what)
    return f"{PROJECT}-{what}-{n}", label_of(what, n)


def peer_groups(peers) -> list[str]:
    """Validate the peers of a partition into a list of peer groups."""
    if not isinstance(peers, list) or not peers or not all(isinstance(p, str) for p in peers):
        raise ValueError(f"peers is a list of {', '.join(PEER_GROUPS)}, or [\"all\"]")
    if "all" in peers:
        if peers != ["all"]:
            raise ValueError('"all" stands alone in peers')
        return list(PEER_GROUPS)
    bad = [p for p in peers if p not in PEER_GROUPS]
    if bad:
        raise ValueError(f"unknown peers {bad}; peers are {', '.join(PEER_GROUPS)}, or [\"all\"]")
    return [g for g in PEER_GROUPS if g in peers]


def fault_plan(body: dict) -> dict:
    """Validate a fault request into what to run. Pure: no Docker."""
    name, label = target(body)
    kind = body.get("kind")
    if not isinstance(kind, str) or kind not in FAULT_KINDS:
        raise ValueError(f"kind is one of {', '.join(FAULT_KINDS)}")
    secs = integer(body, "seconds", MIN_SECS, MAX_SECS, 0)
    netem, partition, what, params = None, None, "", {}
    if kind == "delay":
        ms = integer(body, "delay_ms", 1, 5000, 0)
        jitter = 0 if body.get("jitter_ms") is None else integer(body, "jitter_ms", 0, ms, what="this delay_ms")
        netem, params = ["delay", f"{ms}ms", *([f"{jitter}ms"] if jitter else [])], {"delay_ms": ms}
        what = f"netem delay {ms} ms configured on the packets it sends (eth0)"
        if jitter:
            params["jitter_ms"] = jitter
            what += f", jitter ± {jitter} ms configured (netem draws a delay per packet, which can reorder them)"
    elif kind == "loss":
        pct = integer(body, "loss_pct", 1, 99, 0, "loss (100 is isolate)")
        netem, params = ["loss", f"{pct}%"], {"loss_pct": pct}
        what = (f"drop probability {pct}% configured (netem loss) on the packets it sends (eth0): each packet "
                "independently; how many are actually dropped is not measured")
    elif kind == "isolate":
        netem, what = ["loss", "100%"], "drop probability 100% configured (netem loss) on the packets it sends (eth0)"
    elif kind == "partition":
        action = body.get("action")
        if not isinstance(action, str) or action not in ACTIONS:
            raise ValueError("action is DROP or REJECT")
        partition = {"groups": peer_groups(body.get("peers")), "action": action}
        params = {"peers": partition["groups"], "action": action}
        what = "partition (peers resolved when it starts)"
    else:
        what = {"stop": "docker stop requested (SIGTERM, then SIGKILL after 10 s)", "kill": "docker kill requested (SIGKILL)",
                "pause": "docker pause requested (the cgroup freezer suspends its processes; no signal is sent)"}[kind]
    return {"name": name, "label": label, "kind": kind, "seconds": secs, "netem": netem,
            "partition": partition, "what": what, "params": params, "expect_id": expected_id(body)}


def peer_names(groups: list[str], target_name: str, names: list[str]) -> list[str]:
    """The lab containers in the given peer groups, without the target. Pure."""
    parts = "|".join(PEER_GROUPS[g] for g in groups)
    pat = re.compile(rf"^{re.escape(PROJECT)}-({parts})-\d+$")
    return sorted(n for n in set(names) if pat.match(n) and n != target_name)


def peer_label(name: str) -> str:
    what, n = name.removeprefix(f"{PROJECT}-").rsplit("-", 1)
    return label_of(what, n)


def container_ips(c: dict) -> list[str]:
    """The IPv4 addresses of one container from `docker inspect` output; [] unless it is running.
    Raises ValueError on an address that is not IPv4. Pure."""
    if (c.get("State") or {}).get("Status") != "running":
        return []
    nets = (c.get("NetworkSettings") or {}).get("Networks") or {}
    return sorted({str(ipaddress.IPv4Address(n["IPAddress"])) for n in nets.values() if n.get("IPAddress")})


def peer_addrs(inspect: list[dict]) -> dict[str, dict]:
    """name -> {state, ips} from `docker inspect` output: IPv4 addresses of running ones. Pure."""
    return {c["Name"].lstrip("/"): {"state": c.get("State", {}).get("Status", ""), "ips": container_ips(c)}
            for c in inspect}


def partition_rules(ips: list[str], action: str) -> tuple[list[str], list[str]]:
    """(jumps, chain rules) as `iptables -S` prints them. Pure.

    REJECT answers TCP with a reset; the reset it generates for one side would itself hit the
    rule for the other direction and be dropped, so the chain first lets TCP resets through."""
    jumps = [f"-A INPUT -j {CHAIN}", f"-A OUTPUT -j {CHAIN}"]
    rules = [f"-A {CHAIN} -p tcp -m tcp --tcp-flags RST RST -j RETURN"] if action == "REJECT" else []
    for ip in ips:
        ip = str(ipaddress.IPv4Address(ip))
        for flag in ("-s", "-d"):
            if action == "REJECT":
                rules += [f"-A {CHAIN} {flag} {ip}/32 -p tcp -j REJECT --reject-with tcp-reset",
                          f"-A {CHAIN} {flag} {ip}/32 -j REJECT --reject-with icmp-port-unreachable"]
            else:
                rules.append(f"-A {CHAIN} {flag} {ip}/32 -j DROP")
    return jumps, rules


def restore_input(jumps: list[str], rules: list[str]) -> str:
    """iptables-restore --noflush input: the chain, its rules, then jumps to it at the top. Pure."""
    first = [j.replace("-A INPUT", "-I INPUT 1").replace("-A OUTPUT", "-I OUTPUT 1") for j in jumps]
    return "\n".join(["*filter", f":{CHAIN} - [0:0]", *rules, *first, "COMMIT", ""])


def chain_rules(shown: str) -> tuple[set[str], dict[str, list[str]]]:
    """(chains declared, chain -> its rules in order) from `iptables -S`, whitespace normalised. Pure."""
    declared, rules = set(), {}
    for line in shown.splitlines():
        tok = line.split()
        if tok[:1] == ["-N"] and len(tok) > 1:
            declared.add(tok[1])
        elif tok[:1] == ["-A"] and len(tok) > 1:
            rules.setdefault(tok[1], []).append(" ".join(tok))
    return declared, rules


def partition_mismatch(jumps: list[str], rules: list[str], shown: str) -> list[str]:
    """Why the rules `iptables -S` shows do not implement the cut. Pure.

    The chain must hold exactly the rules asked, in order (an extra RETURN or ACCEPT ahead of a
    DROP would let packets through), and the jump to it must be the first rule of INPUT and of
    OUTPUT, so no earlier rule accepts packets before they reach it."""
    declared, have = chain_rules(shown)
    want = [" ".join(r.split()) for r in rules]
    bad = [] if CHAIN in declared else [f"chain {CHAIN} not declared"]
    got = have.get(CHAIN, [])
    if got != want:
        extra = [r for r in got if r not in want]
        missing = [r for r in want if r not in got]
        bad.append(f"chain {CHAIN} does not hold exactly the {len(want)} rules asked, in order"
                   + (f"; missing {missing[:4]}" if missing else "") + (f"; not asked {extra[:4]}" if extra else "")
                   + ("; out of order" if not missing and not extra else ""))
    for jump in jumps:
        parent = jump.split()[1]
        first = (have.get(parent) or [None])[0]
        if first != " ".join(jump.split()):
            bad.append(f"the first rule of {parent} is {first or 'none'}, not `{jump}`: "
                       "a rule ahead of the jump could let packets past the cut")
    return bad


def chain_present(shown: str) -> bool:
    return any(line.split()[:2] == ["-N", CHAIN] or f"-j {CHAIN}" in line for line in shown.splitlines() if line)


TIME = re.compile(r"^(\d+(?:\.\d+)?)(us|ms|s)$")
PCT = re.compile(r"^(\d+(?:\.\d+)?)%$")
NETEM_LIMIT = 1000  # tc's default queue limit; ops never asks for another


def to_ms(tok: str) -> float | None:
    m = TIME.match(tok)
    return None if not m else float(m[1]) * {"us": 0.001, "ms": 1, "s": 1000}[m[2]]


def to_pct(tok: str) -> float | None:
    m = PCT.match(tok)
    return None if not m else float(m[1])


def parse_netem(shown: str) -> dict | None:
    """The netem qdisc at the root of `tc qdisc show dev eth0`: {delay_ms, jitter_ms, loss_pct,
    other}, absent settings 0; None if the root qdisc is not netem. Pure.

    other lists everything on the device that ops does not ask for and so does not accept: a
    correlation, any other netem setting, a queue limit other than the default, another qdisc.
    tc prints e.g. `qdisc netem 800b: root refcnt 9 limit 1000 delay 1.5s  30ms loss 20% seed 1`."""
    lines = [ln.split() for ln in shown.splitlines() if ln.strip()]
    root = next((t for t in lines if t[:2] == ["qdisc", "netem"] and "root" in t), None)
    if root is None:
        return None
    out = {"delay_ms": 0.0, "jitter_ms": 0.0, "loss_pct": 0.0, "other": []}
    out["other"] += [f"another qdisc: {' '.join(t[:5])}" for t in lines if t is not root and t[:1] == ["qdisc"]]
    tok, i = root + [""] * 4, root.index("root") + 1
    while i < len(root):
        t = tok[i]
        if t in ("refcnt", "seed") and tok[i + 1].isdigit():
            i += 2
        elif t == "limit" and tok[i + 1].isdigit():
            if int(tok[i + 1]) != NETEM_LIMIT:
                out["other"].append(f"limit {tok[i + 1]}")
            i += 2
        elif t == "delay":
            out["delay_ms"], i = to_ms(tok[i + 1]), i + 2
            if to_ms(tok[i]) is not None:
                out["jitter_ms"], i = to_ms(tok[i]), i + 1
            if to_pct(tok[i]) is not None:
                out["other"].append(f"delay correlation {tok[i]}")
                i += 1
        elif t == "loss":
            i += 1 + (tok[i + 1] == "random")
            out["loss_pct"], i = to_pct(tok[i]), i + 1
            if to_pct(tok[i]) is not None:
                out["other"].append(f"loss correlation {tok[i]}")
                i += 1
        else:
            out["other"].append(t)
            i += 1
    return out


def netem_wanted(netem: list[str]) -> dict:
    """What the read-back must show for these netem arguments. Pure."""
    return parse_netem("qdisc netem 0: root " + " ".join(netem))


def netem_mismatch(wanted: dict, shown: str) -> list[str]:
    """Every requested netem setting the read-back does not show exactly. Pure."""
    got = parse_netem(shown)
    if got is None:
        return [f"no netem at the root of eth0 (read back: {shown.strip()[:200] or 'nothing'})"]
    bad = [f"{k} {got[k]} (asked {wanted[k]})" for k in ("delay_ms", "jitter_ms", "loss_pct")
           if got[k] is None or abs(got[k] - wanted[k]) > 0.01]
    return bad + [f"unexpected netem settings {got['other']}"] * bool(got["other"])


def partition_what(label: str, cut: dict[str, list[str]], skipped: dict[str, str], action: str) -> str:
    how = ("DROP rules installed matching packets from or to them (a matched packet is discarded, nothing is sent "
           "back)" if action == "DROP" else
           "REJECT rules installed matching packets from or to them (a matched TCP packet is answered with a TCP "
           "reset, any other with ICMP port unreachable; whether either end receives or acts on that is not observed)")
    addrs = ", ".join(f"{k} {' '.join(v)}" for k, v in cut.items())
    s = (f"partition rules between {label} and {', '.join(cut)}: {how}. Rules in {label}'s network namespace "
         f"(INPUT and OUTPUT), on the peers' addresses as resolved at start ({addrs}); no rule is installed for "
         "traffic among the peers themselves")
    if skipped:
        s += ". No rules for these, not running at start: " + ", ".join(f"{k} ({v})" for k, v in skipped.items())
    return s


def overdue(f: dict, now_m: float) -> float | None:
    """Seconds a fault has outlived its timer, on the monotonic clock; None while it has time
    left. Pure."""
    return round(now_m - f["deadline_m"], 1) if now_m >= f["deadline_m"] else None


def left_s(f: dict, now_m: float) -> int:
    """Whole seconds until the fault's timer ends, on the monotonic clock, rounded up: 0 exactly
    when overdue() is not None (the timer is due), never 0 while time is left and never
    negative; how long ago a due timer ended is overdue_s, never read from left. An upper bound
    on the time left (up to 1 s over): a reader that ages it by its own elapsed time cannot tell
    which side of the deadline the timer is on; deadline_in_s (deadline_in) is exact. Pure."""
    return max(0, math.ceil(f["deadline_m"] - now_m))


def deadline_in(f: dict, now_m: float) -> float:
    """Seconds from now_m to the fault's timer end, on the monotonic clock, unrounded (C50):
    > 0 exactly while overdue() is None (time is left), <= 0 once due (negative past it). Unlike
    left (rounded up, for display) a reader may subtract its own elapsed time from it. Pure."""
    return f["deadline_m"] - now_m


def next_try_in(f: dict, now_m: float) -> float | None:
    """Seconds from now_m to the next revert try this process scheduled after a failed revert,
    on the monotonic clock, unrounded (C50): > 0 while the backoff lasts (restore state
    retry_wait), <= 0 once due. None when this process has no retry scheduled (none failed, or
    ops restarted since: the saved wall-clock next_try then says only what an earlier process
    planned, and the fault is reverted as soon as it is due). Pure."""
    m = f.get("next_try_m")
    return m - now_m if isinstance(m, (int, float)) and m > 0 else None


def check_gaps(f: dict, end: float | None = None, end_m: float | None = None) -> list[dict]:
    """Where the fault's kept read-backs do not cover it: older read-backs dropped; two in a row
    more than STALE_AFTER apart on the monotonic clock; two not timed on one clock (ops
    restarted between them, so how far apart they were is not known); and, given its end, from
    the last read-back to the end. Each {from, to (wall clock, display only), s (null when not
    measured), why}. Pure."""
    checks, gaps = f.get("checks") or [], []
    if f.get("checks_dropped"):
        gaps.append({"from": f.get("since"), "to": checks[0].get("at") if checks else end, "s": None,
                     "why": f"{f['checks_dropped']} older read-backs not kept"})
    for a, b in zip(checks, checks[1:]):
        if b.get("since_prev_s") is None:
            gaps.append({"from": a.get("at"), "to": b.get("at"), "s": None,
                         "why": "not timed on one clock: ops restarted between these read-backs"})
        elif b["since_prev_s"] > STALE_AFTER:
            gaps.append({"from": a.get("at"), "to": b.get("at"), "s": b["since_prev_s"],
                         "why": f"no read-back for {b['since_prev_s']}s, more than {STALE_AFTER}s"})
    if checks and end is not None:
        last = checks[-1]
        s = None if end_m is None or last.get("at_m") is None else round(end_m - last["at_m"], 1)
        if s is None:
            gaps.append({"from": last.get("at"), "to": end, "s": None,
                         "why": "not timed on one clock: ops restarted between the last read-back and the end"})
        elif s > STALE_AFTER:
            gaps.append({"from": last.get("at"), "to": end, "s": s,
                         "why": f"no read-back for the last {s}s before it ended, more than {STALE_AFTER}s"})
    return gaps


def history_entry(f: dict, how: str, now: float, now_m: float, note: str = "") -> dict:
    """What is kept of an ended fault: everything it recorded, every kept read-back (bounded,
    each with its time and outcome) and where they do not cover it. Pure."""
    return {"label": f["label"], "instance": f.get("instance"), "container_id": (f.get("target") or {}).get("id"),
            "kind": f["kind"], "params": f["params"], "what": f["what"],
            "seconds": f["seconds"], "since": f.get("since"), "until": f.get("until"), "ended_at": now,
            "ended": how, "overdue_s": overdue(f, now_m) if how == "expired" else None,
            "note": note, "errors": list(f.get("errors", [])), "errors_dropped": f.get("errors_dropped", 0),
            "commands": list(f.get("commands", [])), "commands_dropped": f.get("commands_dropped", 0),
            "target": f.get("target"), "group": f.get("group"), "verified": f.get("verified"),
            "verified_at": f.get("verified_at"), "check": wall_only(f.get("check")),
            "checks": [wall_only(c) for c in f.get("checks") or []], "checks_dropped": f.get("checks_dropped", 0),
            "check_gaps": check_gaps(f, now, now_m), "removed": f.get("removed", False), "replacement": f.get("replacement"),
            "restore_readback": wall_only(f.get("restore_readback"))} | {k: True for k in HISTORY_SATURATED if f.get(k)}


def keep_commands(f: dict) -> None:
    """Bound a fault's command record, counting what is dropped: the first 100 (how it started)
    and the latest are kept."""
    cmds = f["commands"]
    if len(cmds) > MAX_COMMANDS:
        n = len(cmds) - MAX_COMMANDS
        del cmds[100:100 + n]
        bump(f, "commands_dropped", n)


def add_error(f: dict, msg: str) -> None:
    """Keep an error on a fault, bounded, counting what is dropped."""
    errs = f.setdefault("errors", [])
    errs.append(msg[:300])
    if len(errs) > MAX_ERRORS:
        n = len(errs) - MAX_ERRORS
        del errs[:n]
        bump(f, "errors_dropped", n)


def wall_only(d: dict | None) -> dict | None:
    """d without its monotonic-clock fields (named *_m): they mean nothing outside this process."""
    return None if d is None else {k: v for k, v in d.items() if not k.endswith("_m")}


# ---- container state -------------------------------------------------------

INSPECT_FMT = "{{.Id}} {{.State.Status}} {{.State.StartedAt}} {{.State.Pid}} {{.NetworkSettings.SandboxKey}}"


def parse_inspect(rc: int, out: str, err: str) -> dict:
    """Docker's view of one container from `docker inspect -f INSPECT_FMT`: state (running,
    paused, exited, ..., or missing), id, started, pid, and sandbox (its network namespace, ''
    when it has none). Raises Unreadable when Docker gave no answer either way. Pure."""
    if rc:
        if "no such" in err.lower():
            return {"state": "missing", "id": None, "started": None, "pid": 0, "sandbox": ""}
        raise Unreadable(f"docker inspect failed (exit {rc}): {(err or out).strip()[-200:]}")
    tok = out.split()
    if len(tok) < 4 or not tok[3].isdigit():
        raise Unreadable(f"docker inspect gave an unexpected answer: {out.strip()[:200]!r}")
    return {"state": tok[1], "id": tok[0], "started": tok[2], "pid": int(tok[3]),
            "sandbox": tok[4] if len(tok) > 4 else ""}


def inspect(ref: str, log: list | None = None) -> dict:
    r = call(log, ["docker", "inspect", "-f", INSPECT_FMT, ref], timeout=20)
    return parse_inspect(r.returncode, r.stdout, r.stderr)


def netns(st: dict) -> str:
    """Whether a container's network namespace, and so a netem qdisc or partition rules in it,
    can still exist, by Docker's answer: 'present' (running or paused: read it), 'gone' (no
    such container, or Docker reports no process and no network sandbox), or 'unknown' (not
    running, but Docker still reports a process or a sandbox: it may hold the rules, and it
    cannot be read). Restores, read-backs and the audit all decide by this. Pure."""
    if st["state"] in ("running", "paused"):
        return "present"
    if st["state"] == "missing" or (st["pid"] == 0 and not st["sandbox"]):
        return "gone"
    return "unknown"


NETNS_UNKNOWN = "Docker still reports a process or network sandbox for it, which could not be examined"


def identity(st: dict) -> dict:
    return {"id": st["id"], "started": st["started"]}


HELPER_LABEL = "crashlab.ops-helper"  # = PROJECT on every helper container ops runs
RUN_LABEL = "crashlab.ops-run"  # = the INCARNATION that ran it
HELPERS: dict[str, dict] = {}  # helper container name -> {done_m, stuck}: those this process ran lately
HELPER_SETTLE = 30  # seconds after its command returned that a helper may still be listed while Docker removes it


def helper(log: list | None, ref: str, entry: str, *args: str, stdin: str | None = None):
    """Run entry from the helper image inside the network namespace of container ref, as a
    container named and labelled by ops, so it can be found again. One whose command times out
    is removed and read back gone; one that cannot be is kept as stuck (a leftover the audit
    reports): while it exists it holds that network namespace, and any fault in it."""
    name = f"{PROJECT}-ops-helper-{secrets.token_hex(6)}"
    with STATE:
        HELPERS[name] = {"done_m": None, "stuck": False}
    try:
        return call(log, ["docker", "run", "--rm", "--name", name, "--label", f"{HELPER_LABEL}={PROJECT}",
                          "--label", f"{RUN_LABEL}={INCARNATION}", *(["-i"] if stdin else []),
                          "--network", f"container:{ref}", "--cap-add", "NET_ADMIN", "--entrypoint", entry,
                          HELPER_IMAGE, *args], stdin=stdin)
    except subprocess.TimeoutExpired as e:
        gone, why = remove_helper(name, log)
        with STATE:
            HELPERS[name]["stuck"] = not gone
        raise RuntimeError(f"helper {name} ({entry}) timed out after {e.timeout}s; {why}") from None
    finally:
        with STATE:
            HELPERS[name]["done_m"] = mono()
            for n in [n for n, h in HELPERS.items() if not h["stuck"] and h["done_m"] is not None
                      and mono() - h["done_m"] > 10 * HELPER_SETTLE]:
                del HELPERS[n]


def remove_helper(name: str, log: list | None) -> tuple[bool, str]:
    """Remove a helper container and read back that it is gone: (gone, what was seen)."""
    try:
        r = call(log, ["docker", "rm", "-f", name], timeout=30)
        st = inspect(name, log)
    except (RuntimeError, Unreadable, subprocess.TimeoutExpired) as e:
        return False, f"whether its container is gone was not read: {e}"[:300]
    if st["state"] == "missing":
        return True, "its container was removed (read back: no such container)"
    return False, (f"its container is NOT removed (docker rm exit {r.returncode}; read back: {st['state']}): "
                   "it keeps the target's network namespace, and any fault in it")


def list_helpers(log: list | None) -> list[dict]:
    """Every helper container of this project that Docker lists, of any ops run: [{name, state, run}]."""
    r = call(log, ["docker", "ps", "-a", "--filter", f"label={HELPER_LABEL}={PROJECT}", "--format",
                   f'{{{{.Names}}}} {{{{.State}}}} {{{{.Label "{RUN_LABEL}"}}}}'], timeout=20)
    if r.returncode:
        raise RuntimeError(f"could not list helper containers (exit {r.returncode}): {r.stderr.strip()[-200:]}")
    out = []
    for line in r.stdout.splitlines():
        tok = line.split()
        if tok:
            out.append({"name": tok[0], "state": tok[1] if len(tok) > 1 else None, "run": tok[2] if len(tok) > 2 else None})
    return out


def helper_accounted(h: dict, now_m: float) -> bool:
    """A listed helper this process is running, or whose command returned within HELPER_SETTLE
    seconds (Docker may still be removing it). Any other is a leftover. The caller holds STATE."""
    mine = HELPERS.get(h["name"])
    return bool(mine) and h["run"] == INCARNATION and not mine["stuck"] and (
        mine["done_m"] is None or now_m - mine["done_m"] <= HELPER_SETTLE)


def tc(ref: str, *args: str, log: list | None = None) -> str:
    r = helper(log, ref, "tc", *args)
    if r.returncode:
        raise RuntimeError((r.stderr or r.stdout).strip()[-300:] or f"tc exit {r.returncode}")
    return r.stdout


def iptables_show(ref: str, log: list | None = None) -> str:
    r = helper(log, ref, "iptables", "-S")
    if r.returncode:
        raise RuntimeError((r.stderr or r.stdout).strip()[-300:] or f"iptables exit {r.returncode}")
    return r.stdout


def ref_of(f: dict) -> str:
    """The container a fault acts on: by id, so a recreated namesake is never touched by mistake.
    Only a fault saved by an older ops without a recorded id falls back to the name."""
    return (f.get("target") or {}).get("id") or f["name"]


# ---- the state file ----------------------------------------------------------

def persistable(f: dict) -> dict:
    """A fault as saved: without its monotonic-clock fields, which mean nothing to a later run."""
    return wall_only(f) | {"check": wall_only(f.get("check")), "restore_readback": wall_only(f.get("restore_readback")),
                           "checks": [wall_only(c) for c in f.get("checks") or []]}


def save() -> None:
    """Write the faults, history, the open and resolved cleanup obligations and this start's
    record to the state volume. Raises if it could
    not. The journal has its own file (journal_path), written as each command starts and ends."""
    with STATE:
        try:
            with JLOCK:
                counts = dict(COUNTS)
            data = json.dumps({"version": STATE_VERSION, "faults": {n: persistable(f) for n, f in FAULTS.items()},
                               "history": list(HISTORY), "startup": STARTUP, **counts,
                               **{k: STORE[k] for k in ("unresolved", "unresolved_resolved",
                                                        "unresolved_resolved_dropped",
                                                        "unresolved_resolved_dropped_saturated")}}, allow_nan=False)
            preserved_first()  # never over an original that is not kept aside
            os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
            tmp = f"{STATE_FILE}.tmp"
            with open(tmp, "w") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, STATE_FILE)
            STORE.update(saved_at=time.time(), save_error=None)
        except (OSError, TypeError, ValueError, RuntimeError) as e:
            STORE["save_error"] = f"{type(e).__name__}: {e}"[:300]
            raise RuntimeError(f"could not write the fault state to {STATE_FILE}: {e}") from None


def try_save() -> None:
    """Save after the fact (a revert already done): a failure is kept in STORE and shown."""
    try:
        save()
    except RuntimeError as e:
        print(e, flush=True)


@contextlib.contextmanager
def mutating():
    """Around anything that changes containers (a request, a revert, the startup cleanup), so a
    read-back that overlaps it can tell."""
    with STATE:
        ACTIVITY["gen"] += 1
        ACTIVITY["busy"] += 1
    try:
        yield
    finally:
        with STATE:
            ACTIVITY["busy"] -= 1
            ACTIVITY["gen"] += 1


def changed() -> None:
    """The fault list changed (the caller holds STATE)."""
    GEN["n"] += 1


STATE_VERSION = 4  # the state file this ops writes; it reads versions 0 (none recorded) to this
FAULT_PHASES = ("injecting", "active", "reverting", "failed")
NETEM_KINDS = ("delay", "loss", "isolate")  # the kinds put in place by a netem qdisc


NUM_BOUND = 2 ** 62  # the largest magnitude of an integer read from the state file as a number
# A fault's failed revert rounds (fails): ops counts them up to FAILS_MAX and then holds there
# (at one round per 30 s, about a year), marking it fails_saturated (bump); a saved count above
# it is not one ops wrote.
FAILS_MAX = 1_000_000
RETRY_WAIT_MAX = 30  # seconds between failed revert rounds, at most


def retry_wait(fails) -> int:
    """Seconds before the next revert round after `fails` failed ones: 2**fails, at most
    RETRY_WAIT_MAX. The cap is applied before the power is computed (2**fails for a large count
    would be enormous), and anything that is not a count waits the most. Total, pure."""
    if isinstance(fails, bool) or not isinstance(fails, int) or fails < 0 or fails >= 5:
        return RETRY_WAIT_MAX
    return min(RETRY_WAIT_MAX, 2 ** fails)


def _num(v) -> bool:
    """A number read from a file: a finite float, or an int of magnitude at most NUM_BOUND,
    checked without converting it to a float (math.isfinite(10**400) raises OverflowError, and
    JSON reads integers of any length). Total: never raises. Pure."""
    if isinstance(v, bool):
        return False
    if isinstance(v, int):
        return -NUM_BOUND <= v <= NUM_BOUND
    return isinstance(v, float) and math.isfinite(v)


def _opt(v, ok) -> bool:
    return v is None or ok(v)


# The largest count ops reads from a file (_count, count_of). Every count ops saves is kept
# within it when it is updated (bump), so a record ops writes is always one it reads back: a
# count that would pass it stays at it and is marked <name>_saturated (true: "at least this
# many"); a number that must be unique (journal numbering) is refused instead (next_number).
COUNT_MAX = 2 ** 62
HISTORY_SATURATED = ("checks_dropped_saturated", "commands_dropped_saturated", "errors_dropped_saturated")
FAULT_SATURATED = (*HISTORY_SATURATED, "fails_saturated")


def _count(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= COUNT_MAX


def _flag(v) -> bool:
    return v is None or isinstance(v, bool)


def bump(d: dict, key: str, n: int = 1, cap: int = COUNT_MAX) -> int:
    """Add n to the count d[key] (absent or null is 0), held at cap: when the sum would pass
    it, d[key] is cap and d[key + "_saturated"] is true (the true count is at least cap, not
    known how much more). Returns the new count. Changes d in place."""
    v = (d.get(key) or 0) + n
    if v > cap:
        v, d[f"{key}_saturated"] = cap, True
    d[key] = v
    return v


def _str(v) -> bool:
    return isinstance(v, str)


def _strs(v) -> bool:
    return isinstance(v, list) and all(isinstance(x, str) for x in v)


# Wall-clock times read from the state file are kept only within these bounds (1970-01-01 to
# 2100-01-01 UTC): each one is formatted for display (wall_text) and read by the page as a
# date, so one outside them is a malformed record, never an error later.
WALL_MIN, WALL_MAX = 0, 4102444800


def _wall(v) -> bool:
    """A wall-clock time (seconds since the epoch) within WALL_MIN to WALL_MAX. Pure."""
    return _num(v) and WALL_MIN <= v < WALL_MAX


def wall_text(t) -> str:
    """A wall-clock time as an ISO UTC second, for display. Total: whatever t is, it never
    raises; one that cannot be formatted says so. Pure."""
    try:
        if not _num(t):
            raise TypeError
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
    except (TypeError, ValueError, OverflowError, OSError):
        return f"an unreadable time ({str(t)[:40]})"


def strip_mono(v):
    """v without any field named *_m at any depth: monotonic-clock readings, which mean nothing
    outside the process that took them. Applied to everything read from the state file, so no
    freshness, deadline or age is ever computed from another process's clock. Pure (a copy)."""
    if isinstance(v, dict):
        return {k: strip_mono(x) for k, x in v.items() if not (isinstance(k, str) and k.endswith("_m"))}
    if isinstance(v, list):
        return [strip_mono(x) for x in v]
    return v


def _command_problem(c) -> str:
    """Why one saved command record (as call() writes it) cannot be shown ('' when it can): the
    fields the views and the page's command list read, each of its type. Pure."""
    if not isinstance(c, dict):
        return "is not an object"
    if not _opt(c.get("cmd"), _strs):
        return "cmd (its argv) is not null or a list of strings"
    if not _opt(c.get("env"), lambda e: isinstance(e, dict) and all(isinstance(k, str) and isinstance(x, str)
                                                                    for k, x in e.items())):
        return "env is not null or an object of strings"
    if not _opt(c.get("rc"), lambda r: isinstance(r, int) and not isinstance(r, bool)):
        return "rc is not null or an integer"
    if not all(_opt(c.get(k), _str) for k in ("line", "state", "error", "out", "by", "stdin", "persist_error")):
        return "line, state, error, out, by, stdin or persist_error is not null or a string"
    if not (_opt(c.get("t"), _wall) and _opt(c.get("dur_s"), _num)):
        return "t is not null or a wall-clock time, or dur_s not null or a number"
    if not all(_opt(c.get(k), _count) for k in ("seq", "rev")):
        return "seq or rev is not null or a count"
    return ""


def _commands_problem(v, what: str = "commands") -> str:
    """A saved list of command records ('' when every one can be shown). Pure."""
    if not isinstance(v, list):
        return f"{what} is not a list"
    for i, c in enumerate(v):
        why = _command_problem(c)
        if why:
            return f"{what}[{i}] {why}"
    return ""


def _check_problem(c) -> str:
    """Why one kept read-back (an entry of checks, or a fault's latest check) cannot be shown,
    gapped or carried on ('' when it can): it has the completion time check_gaps and the views
    read, and every other field it carries has the type they read it as. Pure."""
    if not isinstance(c, dict):
        return "is not an object"
    if not _wall(c.get("at")):
        return "has no completion time (at) that is a wall-clock time"
    if not (_opt(c.get("started_at"), _wall) and all(_opt(c.get(k), _num) for k in ("since_prev_s", "dur_s"))):
        return "started_at is not null or a wall-clock time, or since_prev_s or dur_s not null or a number"
    if c.get("ok") not in (True, False, None):
        return "ok is not true, false or null"
    if not all(_opt(c.get(k), _str) for k in ("detail", "error", "by")):
        return "detail, error or by is not null or a string"
    if not (_opt(c.get("abandoned"), lambda b: isinstance(b, bool)) and _opt(c.get("n_commands"), _count)):
        return "abandoned or n_commands is not of its type"
    return "" if c.get("commands") is None else _commands_problem(c["commands"])


def _checks_problem(v) -> str:
    if v is None:
        return ""
    if not isinstance(v, list):
        return "checks is not a list"
    for i, c in enumerate(v):
        why = _check_problem(c)
        if why:
            return f"read-back checks[{i}] {why}"
    return ""


def _gaps_problem(v) -> str:
    """A history entry's check_gaps, as runs and the page read them. Pure."""
    if v is None:
        return ""
    if not isinstance(v, list) or not all(isinstance(g, dict) for g in v):
        return "check_gaps is not a list of objects"
    for g in v:
        if not (_opt(g.get("from"), _wall) and _opt(g.get("to"), _wall) and _opt(g.get("s"), _num)
                and isinstance(g.get("why"), str)):
            return "a check gap's from or to is not null or a wall-clock time, its s not null or a number, " \
                   "or its why not a string"
    return ""


SAVED_ID = re.compile(r"\w{1,128}")  # never an option (no leading -): it goes into docker's argv
LAB_LABEL = re.compile(r"zk\d+|(broker|bookie|proxy)-\d+")  # peer_label of a lab Pulsar container name
PEER_NAME = re.compile(rf"{re.escape(PROJECT)}-({'|'.join(PEER_GROUPS.values())})-\d+")


def _ipv4(v) -> bool:
    try:
        return isinstance(v, str) and str(ipaddress.IPv4Address(v)) == v
    except ValueError:
        return False


def _partition_ok(p) -> bool:
    """A saved partition: an object; its peers (names, label -> container name) lab container
    names, each with its cut addresses (cut, label -> list), as undo and peers_moved read them."""
    if not isinstance(p, dict):
        return False
    names = p.get("names")
    if names is None:
        return True
    cut = p.get("cut")
    return (isinstance(names, dict) and isinstance(cut, dict)
            and all(isinstance(n, str) and PEER_NAME.fullmatch(n) and isinstance(cut.get(peer_label(n)), list)
                    for n in names.values()))


def _partition_fault_ok(p) -> bool:
    """A partition fault's partition, as its read-back (read_partition: action, ips), its view
    (action, groups, cut, skipped) and its revert (names, cut: peers_moved) read it. Pure."""
    return (_partition_ok(p) and p.get("action") in ACTIONS
            and isinstance(p.get("ips"), list) and bool(p["ips"]) and all(_ipv4(ip) for ip in p["ips"])
            and _opt(p.get("groups"), _strs)
            and _opt(p.get("cut"), lambda c: isinstance(c, dict) and all(isinstance(k, str) and _strs(v)
                                                                            for k, v in c.items()))
            and _opt(p.get("skipped"), lambda s: isinstance(s, dict) and all(isinstance(v, str) for v in s.values())))


def _netem_fault_ok(kind: str, netem) -> bool:
    """A netem fault's settings, as its read-back reads them (netem_wanted): a delay, or a loss
    (isolate: 100%), that parses to exactly that and nothing else. Pure."""
    if not _strs(netem) or not netem:
        return False
    try:
        w = netem_wanted(netem)
    except (IndexError, ValueError, TypeError):
        return False
    if not w or w["other"] or not all(_num(w[k]) for k in ("delay_ms", "jitter_ms", "loss_pct")):
        return False
    if kind == "delay":
        return w["delay_ms"] > 0 and w["loss_pct"] == 0
    return w["loss_pct"] > 0 and w["delay_ms"] == 0 and w["jitter_ms"] == 0 and (kind != "isolate" or w["loss_pct"] == 100)


def kind_problem(f: dict) -> str:
    """Why a fault's kind and its mechanisms disagree ('' when they agree): delay, loss and
    isolate are a netem qdisc and nothing else; a partition is partition rules and nothing
    else; stop, kill and pause are neither; a leftover is netem, partition rules or both. Every
    revert, read-back and view decides what to remove or read by these. Pure."""
    kind, netem, part = f.get("kind"), f.get("netem"), f.get("partition")
    if kind in PROCESS:
        return "" if netem is None and part is None else f"a {kind} fault records netem or partition rules"
    if kind in NETEM_KINDS:
        if part is not None:
            return f"a {kind} fault records partition rules"
        return "" if _netem_fault_ok(kind, netem) else f"a {kind} fault without the netem settings of a {kind}"
    if kind == "partition":
        if netem is not None:
            return "a partition fault records netem"
        return "" if _partition_fault_ok(part) else \
            "a partition fault without its action and peer addresses (ips, cut) as a partition records them"
    if kind == "leftover":
        if not netem and not part:
            return "a leftover records neither netem nor partition rules"
        return "" if _opt(netem, _strs) and _opt(part, _partition_ok) else "a leftover's netem or partition is malformed"
    return "kind is not a fault kind"


def fault_problem(name, f) -> str:
    """Why a fault record read from the state file cannot be carried on with ('' when it can):
    the shape recover, the watchdog, the read-backs, revert and the views rely on, and its kind
    consistent with what it records (kind_problem). Pure."""
    if not isinstance(name, str) or not PULSAR_NAME.fullmatch(name):
        return "its key is not one of the lab's Pulsar container names"
    if not isinstance(f, dict):
        return f"the record is {type(f).__name__}, not an object"
    checks = [
        (f.get("name") == name, "name does not match its key"),
        (f.get("label") == peer_label(name), f"label is not {peer_label(name)}, the label of its container {name}"),
        (f.get("kind") in (*FAULT_KINDS, "leftover"), "kind is not a fault kind"),
        (_count(f.get("seconds")) and f["seconds"] <= MAX_SECS, f"seconds is not a count of at most {MAX_SECS}"),
        (isinstance(f.get("params"), dict), "params is not an object"),
        (isinstance(f.get("what"), str), "what is not a string"),
        (isinstance(f.get("commands"), list), "commands is not a list"),
        (_opt(f.get("netem"), _strs), "netem is not null or a list of strings"),
        (_opt(f.get("partition"), _partition_ok),
         "partition is not null or an object whose names are lab container names, each with its cut addresses"),
        (_opt(f.get("target"), lambda t: isinstance(t, dict)
              and _opt(t.get("id"), lambda i: isinstance(i, str) and SAVED_ID.fullmatch(i) is not None)
              and _opt(t.get("started"), _str)),
         "target is not null or an object with a container id and start time"),
        (f.get("phase", "active") in FAULT_PHASES, "phase is not a fault phase"),
        (_opt(f.get("since"), _wall) and _opt(f.get("until"), _wall), "since or until is not a wall-clock time"),
        (_opt(f.get("instance"), _str), "instance is not null or a string"),
        (_opt(f.get("errors"), _strs), "errors is not a list of strings"),
        (f.get("restore_readback") is None or not _check_problem(f["restore_readback"]),
         "restore_readback is not null or a read-back with its time"),
        (all(_opt(f.get(k), _count) for k in ("checks_dropped", "commands_dropped", "errors_dropped", "fails")),
         "a dropped count or fails is not a count"),
        (_opt(f.get("fails"), lambda n: _count(n) and n <= FAILS_MAX), f"fails is more than {FAILS_MAX}, more than ops counts"),
        (all(_flag(f.get(k)) for k in FAULT_SATURATED), "a *_saturated mark is not null or a boolean"),
        (all(_opt(f.get(k), _wall) for k in ("verified_at", "next_try", "recovered_at")),
         "verified_at, next_try or recovered_at is not a wall-clock time"),
        (all(_opt(f.get(k), _str) for k in ("group", "error", "verified")), "group, error or verified is not null or a string"),
        (_opt(f.get("removed"), lambda b: isinstance(b, bool)) and _opt(f.get("replacement"), lambda r: isinstance(r, dict)),
         "removed is not null or a boolean, or replacement not null or an object"),
    ]
    bad = next((why for ok, why in checks if not ok), "")
    latest = "" if f.get("check") is None else _check_problem(f["check"])
    return bad or kind_problem(f) or (latest and f"its latest check {latest}") or _checks_problem(f.get("checks")) \
        or _commands_problem(f["commands"])


def normalize_fault(f: dict) -> dict:
    """A fault record fault_problem accepts, as every consumer reads it: absent lists empty, a
    null count absent (read as 0, as for a fault that never dropped any), the target's start
    time present (null when not recorded). Changes f in place and returns it."""
    for k in ("errors", "checks"):
        if f.get(k) is None:
            f[k] = []
    for k in ("checks_dropped", "commands_dropped", "errors_dropped", "fails", *FAULT_SATURATED):
        if k in f and f[k] is None:
            del f[k]
    if isinstance(f.get("target"), dict):
        f["target"].setdefault("started", None)
    return f


def history_problem(h) -> str:
    """Why a history record read from the state file cannot be kept ('' when it can): the shape
    the views, restore-by-instance and the lab's readers rely on. Pure."""
    if not isinstance(h, dict):
        return f"the record is {type(h).__name__}, not an object"
    checks = [
        (isinstance(h.get("label"), str) and LAB_LABEL.fullmatch(h["label"]) is not None,
         "label is not the label of a lab Pulsar container"),
        (h.get("kind") in (*FAULT_KINDS, "leftover"), "kind is not a fault kind"),
        (_opt(h.get("ended"), _str), "ended is not null or a string"),
        (_opt(h.get("instance"), _str), "instance is not null or a string"),
        (h.get("commands") is None or not _commands_problem(h["commands"]),
         "commands is not null or a list of command records"),
        (_opt(h.get("errors"), _strs), "errors is not a list of strings"),
        (all(_opt(h.get(k), _wall) for k in ("since", "until", "ended_at", "verified_at")),
         "since, until, ended_at or verified_at is not null or a wall-clock time"),
        (_opt(h.get("overdue_s"), _num), "overdue_s is not null or a number"),
        (_opt(h.get("seconds"), lambda v: _count(v) and v <= MAX_SECS), f"seconds is not a count of at most {MAX_SECS}"),
        (_opt(h.get("params"), lambda p: isinstance(p, dict)), "params is not an object"),
        (all(_opt(h.get(k), _str) for k in ("what", "note", "verified", "group", "container_id")),
         "what, note, verified, group or container_id is not null or a string"),
        (all(_opt(h.get(k), _count) for k in ("checks_dropped", "commands_dropped", "errors_dropped")),
         "a dropped count is not a count"),
        (all(_flag(h.get(k)) for k in HISTORY_SATURATED), "a *_saturated mark is not null or a boolean"),
        (all(_opt(h.get(k), lambda d: isinstance(d, dict)) for k in ("target", "replacement")),
         "target or replacement is not null or an object"),
        (h.get("restore_readback") is None or not _check_problem(h["restore_readback"]),
         "restore_readback is not null or a read-back with its time"),
        (_opt(h.get("removed"), lambda b: isinstance(b, bool)), "removed is not null or a boolean"),
    ]
    bad = next((why for ok, why in checks if not ok), "")
    latest = "" if h.get("check") is None else _check_problem(h["check"])
    return bad or (latest and f"its latest check {latest}") or _checks_problem(h.get("checks")) or \
        _gaps_problem(h.get("check_gaps"))


def normalize_history(h: dict) -> dict:
    """A history record history_problem accepts, as the views read it: commands absent is
    null (not recorded by the ops that saved it: its count is unknown, never 0). In place."""
    h.setdefault("commands", None)
    return h


def _fsync_dir(path: str) -> None:
    """fsync the directory holding path, so a file created, linked or unlinked there is durable."""
    fd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _exclusive(path: str, tag: str) -> tuple[str, int]:
    """(name, fd) of a new file beside path, created exclusively (O_EXCL): never one that
    exists, so no earlier copy is ever overwritten. The name carries the wall second (for
    people) and a random suffix; a clash is retried with another suffix. Raises OSError."""
    for _ in range(20):
        aside = f"{path}.{tag}-{int(time.time())}-{secrets.token_hex(4)}"
        try:
            return aside, os.open(aside, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            continue
    raise FileExistsError(f"no unused name for a {tag} copy of {path} after 20 tries")


def preserve(path: str, tag: str, move: bool) -> dict:
    """Keep the file an earlier run left, as it was, beside it under a new, unique name:
    moved (it is not read at all) or copied (what could be read is carried on with, and the
    file is then rewritten). Structured: {"ok", "path", "tag", "how" (moved|copied), "aside"
    (its name, or null), "error" (null on success), "text" (says which)}. ok is true only when
    the kept file is durable: a copy is written to an exclusively created file (O_EXCL),
    fsynced, read back equal to the original's bytes, and its directory entry fsynced; a move is
    a hard link under the new name (exclusive as well: a link never replaces a file), its
    directory fsynced, and only then the original's name unlinked (a file that cannot be linked
    is copied as above instead). Until ok, the original must not be replaced (PRESERVE, save).
    Never raises."""
    how = "moved" if move else "copied"
    res = {"ok": False, "path": path, "tag": tag, "how": how, "aside": None, "error": None, "text": ""}
    aside = None
    try:
        linked = False
        if move:
            for _ in range(20):
                name = f"{path}.{tag}-{int(time.time())}-{secrets.token_hex(4)}"
                try:
                    os.link(path, name)
                    aside, linked = name, True
                    break
                except FileExistsError:
                    continue
                except OSError:
                    break  # no hard links here: copied instead
        if not linked:
            with open(path, "rb") as src:
                original = src.read()
            aside, fd = _exclusive(path, tag)
            try:
                with os.fdopen(fd, "wb") as dst:
                    dst.write(original)
                    dst.flush()
                    os.fsync(dst.fileno())
                with open(aside, "rb") as back:
                    if back.read() != original:
                        raise OSError(f"{aside} does not read back as the original")
            except BaseException:
                with contextlib.suppress(OSError):  # a partial copy is not the original
                    os.unlink(aside)
                aside = None
                raise
        _fsync_dir(aside)
    except Exception as e:  # noqa: BLE001 - kept in the result: the caller must not replace the file
        err = f"{type(e).__name__}: {str(e)[:200]}"
        res.update(error=err, text=f"could not keep it aside ({how}): {err}; the original is left in place and "
                                   "is not replaced until a copy of it is kept")
        return res
    res.update(ok=True, aside=aside, text=f"{how} to {aside} (fsynced, read back)" if not move else f"{how} to {aside}")
    if move:
        try:
            os.unlink(path)
            _fsync_dir(path)
        except OSError as e:  # kept all the same: the original is still there too, and may be replaced
            res["text"] += f" (kept there; the original's name could not be removed: {type(e).__name__}: {e})"[:300]
    return res


# The state file an earlier run left, while it could not be kept aside: save() refuses to
# replace it (it would destroy the only record of what loading did not carry on with) and
# retries keeping it aside before each save. {"tag", "move", "error"} or None.
PRESERVE: dict = {"pending": None}


def keep_aside(path: str, tag: str, move: bool) -> str:
    """preserve(), and for the state file, a failure blocks every save until a later try keeps
    it aside (PRESERVE). Says where, or why not."""
    res = preserve(path, tag, move)
    if path == STATE_FILE:
        if res["ok"]:
            STORE["kept_aside"].append({k: res[k] for k in ("tag", "how", "aside")})
        else:
            STARTUP["errors"].append(f"the state file {path} was NOT kept aside ({res['error']}): nothing is saved "
                                     "until it is (retried before each save)"[:300])
            if PRESERVE["pending"] is None:
                PRESERVE["pending"] = {"tag": tag, "move": move, "error": res["error"]}
    return res["text"]


def preserved_first() -> None:
    """Before the state file is replaced: if an earlier copy aside failed, try once more; raises
    RuntimeError while the original still is not kept (save then writes nothing). The caller
    holds STATE."""
    pend = PRESERVE["pending"]
    if pend is None:
        return
    if not os.path.exists(STATE_FILE):  # nothing left to keep: whatever removed it, nothing is overwritten
        PRESERVE["pending"] = None
        return
    res = preserve(STATE_FILE, pend["tag"], pend["move"])
    if not res["ok"]:
        pend["error"] = res["error"]
        raise RuntimeError(f"not saved: the state file an earlier run left could not be kept aside ({res['error']}), "
                           "so it is not replaced; faults and obligations are kept in memory only")
    PRESERVE["pending"] = None
    STORE["kept_aside"].append({k: res[k] for k in ("tag", "how", "aside")})
    STARTUP["notes"].append(f"the state file an earlier run left was kept aside on a later try: {res['text']}"[:300])


def load() -> None:
    """load_state, then the journal: the journal is read whatever happened to the state (an
    error in one record, or anywhere in load_state, never stops it)."""
    got: dict = {}
    try:
        load_state(got)
    finally:
        load_journal(got.get("data") or {})


def checked(problem, *args) -> str:
    """problem(*args) ('' when the record can be carried on with), total: whatever a record
    holds, an exception while validating it makes that one record malformed (saying why), never
    stops the others from loading. Pure when problem is."""
    try:
        return problem(*args)
    except Exception as e:  # noqa: BLE001 - one record is isolated from every other
        return f"could not be validated ({type(e).__name__}: {str(e)[:120]})"


def load_state(got: dict) -> None:
    """read_state, and whatever stops it part way (an error no record check caught) never
    leads to a save that drops what the file recorded: unloaded keeps the file (copied aside)
    and opens an obligation for every fault it recorded that was not installed, before
    anything saves over it."""
    try:
        read_state(got)
    except Exception as e:  # noqa: BLE001 - kept and shown, never a save without the faults
        unloaded(got, e)


def unloaded(got: dict, e: Exception) -> None:
    """Loading stopped part way: the state file is copied aside as it was (when still there),
    the error is shown, and each fault it listed that is not installed (FAULTS) is an unresolved
    obligation; the obligations it saved are carried on when they can still be read, else one
    obligation says they could not be. Each step is isolated, so this never raises."""
    err = f"{type(e).__name__}: {str(e)[:200]}"
    STARTUP["errors"].append(f"loading the earlier run's state failed: {err}"[:300])
    kept = keep_aside(STATE_FILE, "unloaded", False) if os.path.exists(STATE_FILE) else "already kept aside"
    STORE["load_error"] = (f"loading stopped part way ({kept}): {err}"
                           + (f"; before that: {STORE['load_error']}" if STORE.get("load_error") else ""))[:600]
    why = f"loading the state file stopped before it was carried on with: {err}"
    new = []
    if got.get("read") and not got.get("carried"):  # the saved obligations were not (all) taken in
        try:
            opened, resolved, dropped, _ = carry_obligations(got["raw"])
            take_obligations(opened, resolved, dropped)
        except Exception:  # noqa: BLE001 - not known which containers they named: one obligation says so
            take_obligations([], [], {"n": 0})
            new.append(unresolved_entry(None, "the unresolved cleanup an earlier run saved could not be read ("
                                              f"{err}): which containers it named is not known"))
    listed = got.get("listed")
    with STATE:
        if isinstance(listed, dict):
            for name, f in listed.items():
                if isinstance(name, str) and name in FAULTS:
                    continue  # installed: recovered and saved as a fault
                try:
                    new.append(unresolved_entry(name, why, f))
                except Exception:  # noqa: BLE001 - its record cannot even be summarized
                    new.append(unresolved_entry(name if isinstance(name, str) else None, why))
        elif got.get("read"):
            new.append(unresolved_entry(None, why + "; which faults it recorded is not known"))
        for u in new:
            add_unresolved(u)


def read_state(got: dict) -> None:
    """Read the faults, history, open and resolved cleanup obligations and journal an earlier
    run left. A file that cannot be read, is of an unsupported version or not shaped as this
    ops writes it is moved aside, never overwritten, and the error stays shown (STORE
    load_error); the obligations it saved are still carried on when they can be read. Each
    fault, history record and obligation is validated before anything is installed: a
    malformed one is not installed, the file is copied aside, the error says which, and each
    fault not carried on with is a new unresolved cleanup obligation (STORE unresolved), beside
    those saved. The service, watchdog and HTTP stay available. Every field named *_m (a
    monotonic-clock reading) is dropped from what is read (strip_mono): a kept read-back is
    then "not read back since ops started" until this process reads the fault back. Sets
    got["data"] to the file's contents once its counts are validated, for load_journal; and,
    for unloaded, got["read"] and got["raw"] once the file is decoded, got["listed"] (the
    faults it recorded) and got["carried"] once its obligations are taken in."""
    STORE.update(loaded_at=time.time(), load_error=None, unresolved=[], unresolved_resolved=[],
                 unresolved_resolved_dropped=0, unresolved_resolved_dropped_saturated=False, kept_aside=[])
    PRESERVE["pending"] = None
    data, new, obl_problems = None, [], []
    try:
        with open(STATE_FILE) as fh:
            data = loads_strict(fh.read())
        got["read"], got["raw"] = True, data
        if isinstance(data, dict) and isinstance(data.get("faults"), dict):
            got["listed"] = data["faults"]  # for unloaded, should anything below stop part way
        if not isinstance(data, dict):
            raise ValueError(f"the file holds {type(data).__name__}, not an object")
        version = count_of(data.get("version"), "version")
        if version > STATE_VERSION:
            raise ValueError(f"version {version} is newer than this ops reads ({STATE_VERSION})")
        faults, history = data["faults"], data["history"]
        if not isinstance(faults, dict) or not isinstance(history, list):
            raise ValueError("faults is not an object or history not a list")
        for k in ("history_dropped", "journal_seq", "journal_dropped", "version"):
            data[k] = count_of(data.get(k), k)
        for k in ("history_dropped_saturated", "journal_dropped_saturated", "unresolved_resolved_dropped_saturated"):
            if not _flag(data.get(k)):
                raise ValueError(f"{k} is not null or a boolean")
        got["data"] = data
    except FileNotFoundError:
        STARTUP["notes"].append(f"no state file at {STATE_FILE}: no fault recorded by an earlier run")
    except Exception as e:  # noqa: BLE001 - any failure to read it: the file is kept aside, its faults stay obligations
        listed = data.get("faults") if isinstance(data, dict) else None
        got.pop("data", None)
        if isinstance(data, dict):  # whatever obligations it saved stay open
            opened, resolved, dropped, obl_problems = carry_obligations(data)
            take_obligations(opened, resolved, dropped)
        got["carried"] = True
        data = None
        STORE["load_error"] = f"{type(e).__name__}: {e}"[:300] + f" ({keep_aside(STATE_FILE, 'unreadable', True)})"
        why = f"the state file was not read: {STORE['load_error']}"
        new = ([unresolved_entry(n, why, f) for n, f in listed.items()] if isinstance(listed, dict) and listed
               else [unresolved_entry(None, why + "; which faults it recorded is not known")])
    if data is not None:
        opened, resolved, dropped, obl_problems = carry_obligations(data)
        take_obligations(opened, resolved, dropped)
        got["carried"] = True
        good, bad = {}, []
        for name, f in faults.items():
            why = checked(lambda: fault_problem(name, strip_mono(f)))
            if not why:
                try:
                    good[name] = normalize_fault(strip_mono(f))
                except Exception as e:  # noqa: BLE001 - isolated: this one record is malformed
                    why = f"could not be normalized ({type(e).__name__}: {str(e)[:120]})"
            if why:
                bad.append((name, f, why))
        hist = []
        hist_bad = []
        for i, h in enumerate(history[-HISTORY_MAX:]):
            why = checked(lambda: history_problem(strip_mono(h)))
            if not why:
                try:
                    hist.append(normalize_history(strip_mono(h)))
                    continue
                except Exception as e:  # noqa: BLE001 - isolated, as above
                    why = f"could not be normalized ({type(e).__name__}: {str(e)[:120]})"
            hist_bad.append((i, why))
        try:
            prev = strip_mono(data.get("startup"))
            if isinstance(prev, dict) and (_commands_problem(prev.get("commands", []))
                                           or not all(_opt(prev.get(k), _wall) for k in ("at", "done_at"))):
                prev = None  # its views need command records and wall-clock times; the copy kept aside has it as it was
        except Exception:  # noqa: BLE001 - the earlier start's record is shown only; the copy kept aside has it
            prev = None
        if bad or hist_bad or obl_problems:
            parts = ([f"fault {str(n)[:60]}: {why}" for n, _, why in bad] + [f"history [{i}]: {why}" for i, why in hist_bad]
                     + obl_problems)
            obl = f" and {len(obl_problems)} saved unresolved cleanup record(s)" if obl_problems else ""
            STORE["load_error"] = (f"{len(bad)} fault and {len(hist_bad)} history record(s){obl} malformed, not loaded "
                                   f"({keep_aside(STATE_FILE, 'malformed', False)}): {'; '.join(parts[:4])}")[:600]
            new = [unresolved_entry(n, f"its record in the state file is malformed: {why}", f) for n, f, why in bad]
        with STATE:
            FAULTS.update(good)
            changed()
            HISTORY.extend(hist)
            COUNTS.update(history_dropped=data["history_dropped"],
                          history_dropped_saturated=bool(data.get("history_dropped_saturated")))
            bump(COUNTS, "history_dropped", max(0, len(history) - HISTORY_MAX))  # past the bound
            STARTUP["previous"] = {k: v for k, v in prev.items() if k != "previous"} if isinstance(prev, dict) else None
    elif obl_problems and STORE["load_error"]:
        STORE["load_error"] = (STORE["load_error"] + "; saved unresolved cleanup: " + "; ".join(obl_problems[:3]))[:600]
    with STATE:
        for u in list(STORE["unresolved"]):  # carried on from an earlier run: still open
            STARTUP["errors"].append(f"unresolved cleanup: {u['label'] or u['name'] or 'unknown faults'}: "
                                     f"{u['problem']} (open since {wall_text(u.get('since'))})"[:300])
        for u in new:
            add_unresolved(u)


def count_of(v, what: str) -> int:
    """A count read from a file: a non-negative int (absent is 0). Raises ValueError, never
    OverflowError. Pure."""
    if v is None:
        return 0
    if not _count(v):
        raise ValueError(f"{what} is not a count: {str(v)[:40]}")
    return v


def entry_state(e: dict) -> str:
    """The state of a journal entry saved by an ops that did not record one. Pure."""
    out = e.get("out") or ""
    if e.get("rc") is not None:
        return "done"
    return "timeout" if out.startswith("timed out") else "failed_to_start" if out.startswith("could not run") \
        else "interrupted"


def read_journal_file(path: str) -> tuple[dict, int, dict, list[str]]:
    """(seq -> latest entry, highest number reserved or seen, dropped counts, problems) from the
    journal file. A line that does not parse (one torn by a crash mid-write) is skipped and said."""
    entries, top, dropped, bad = {}, 0, {"n": 0, "through_rev": 0, "saturated": False}, []
    with open(path) as fh:
        for i, line in enumerate(fh, 1):
            try:
                ev = loads_strict(line)
                if ev["ev"] == "reserve":
                    top = max(top, count_of(ev["through"], "through"))
                elif ev["ev"] == "dropped":
                    if not _flag(ev.get("saturated")):
                        raise TypeError("saturated is not null or a boolean")
                    dropped = {"n": count_of(ev["n"], "n"), "through_rev": count_of(ev["through_rev"], "through_rev"),
                               "saturated": bool(ev.get("saturated"))}
                elif ev["ev"] == "entry":
                    e = ev["entry"]
                    if not isinstance(e, dict):
                        raise TypeError("entry is not an object")
                    e = strip_mono(e)
                    why = _command_problem(e)
                    if why:  # the views and the page read it as a command record
                        raise ValueError(f"entry {why}")
                    seq = count_of(e["seq"], "seq")
                    entries[seq] = e | {"seq": seq, "rev": count_of(e.get("rev"), "rev") or seq}
                    top = max(top, seq, entries[seq]["rev"])
            except (ValueError, KeyError, TypeError) as err:
                bad.append(f"line {i}: {type(err).__name__}: {err}"[:200])
    return entries, top, dropped, bad


def journal_keep(path: str, tag: str, move: bool = False) -> str:
    """Keep an earlier run's journal file that was not fully read, beside it (preserve); when
    that fails it is never rewritten by compact() until a later try keeps it (JSTORE
    keep_pending). Says where, or why not. The caller holds JLOCK."""
    res = preserve(path, tag, move)
    if res["ok"]:
        JSTORE["kept_aside"] = res["aside"]
    else:
        JSTORE["keep_pending"] = {"tag": tag, "error": res["error"]}
    return res["text"]


def load_journal(data: dict) -> None:
    """Read the journal an earlier run left: its own file, or (written by an older ops) the state
    file's copy. Numbering carries on after the highest number reserved or seen, so none is
    given twice. A command an earlier run started and never recorded the end of is
    interrupted: its outcome is unknown."""
    path = journal_path()
    with JLOCK:
        top = data.get("journal_seq") or 0  # validated by load(), or {} when there was no state file
        dropped = {"n": data.get("journal_dropped") or 0, "through_rev": 0,
                   "saturated": bool(data.get("journal_dropped_saturated"))}
        try:
            entries, top2, dropped2, bad = read_journal_file(path)
            JSTORE["loaded_from"], top = path, max(top, top2)
            dropped = dropped2 if dropped2["n"] >= dropped["n"] else dropped
            if bad:  # each could have reserved at most RESERVE + 1 more numbers than any line read
                top = min(COUNT_MAX, top + (RESERVE + 1) * len(bad))  # past it: numbering refuses
                kept = journal_keep(path, "malformed")  # before compact() rewrites it without those lines
                JSTORE["load_error"] = f"{len(bad)} line(s) of {path} not read ({kept}): {'; '.join(bad[:3])}"[:300]
        except FileNotFoundError:
            old = data.get("journal") or []
            entries = {}
            for e in old if isinstance(old, list) else []:
                try:
                    e = strip_mono(e)
                    if _command_problem(e):
                        continue  # not a command record the views can show: left out
                    seq = count_of(e["seq"], "seq")
                    entries[seq] = e | {"seq": seq, "rev": count_of(e.get("rev"), "rev") or seq}
                except (ValueError, KeyError, TypeError):
                    continue  # not an entry this ops can number: left out
            JSTORE["loaded_from"] = f"{STATE_FILE} (journal written by an older ops)" if entries else None
            if (data.get("version") or 0) >= 3:  # this ops wrote one: it is lost, with the numbers it reserved
                top = min(COUNT_MAX, top + RESERVE * 1000)
                JSTORE["load_error"] = f"{path} missing though the state file was written with one; numbering " \
                                       f"carries on from {top + 1}"
        except OSError as e:
            entries = {}
            kept_as = journal_keep(path, "unreadable", move=True)
            # the numbers it reserved are not known: carry on far past what an earlier run could have used
            top = min(COUNT_MAX, top + RESERVE * 1000)
            JSTORE["load_error"] = (f"{path} not read ({kept_as}): {type(e).__name__}: {e}; numbering carries on "
                                    f"from {top + 1}")[:300]
        kept = [entries[k] for k in sorted(entries)]
        excess, kept = kept[:-JOURNAL_MAX] if len(kept) > JOURNAL_MAX else [], kept[-JOURNAL_MAX:]
        bump(dropped, "n", len(excess))
        dropped["through_rev"] = max([dropped["through_rev"], *(e["rev"] for e in excess)])
        COUNTS.update(journal_seq=max(COUNTS["journal_seq"], top), journal_dropped=dropped["n"],
                      journal_dropped_saturated=bool(dropped.get("saturated") or dropped.get("n_saturated")),
                      journal_dropped_through_rev=dropped["through_rev"])
        JSTORE["reserved"] = max(JSTORE["reserved"], top)
        JOURNAL.extend(kept)
        for e in kept:
            e.setdefault("rev", e["seq"])
            e.setdefault("error", None)
            if "state" not in e:  # written by an older ops: derived from what it kept
                e["state"] = entry_state(e)
            elif e["state"] == "running":
                e["state"] = "interrupted"
            else:
                continue
            if e["state"] != "interrupted":
                continue
            e["error"] = "ops restarted before its result was recorded: outcome unknown"
            try:
                e["rev"] = next_number()
            except RuntimeError as err:
                e["persist_error"] = str(err)[:300]
                continue
            jwrite(e)
        compact()


def remaining(f: dict, now: float) -> tuple[float, str]:
    """(seconds left, note) for a fault read back from the state file, from its wall-clock times:
    never more than its timer, and none when its recorded start is in the future (the clock
    went back, so how long it has run is unknown). Pure."""
    since, until, secs = f.get("since"), f.get("until"), f.get("seconds") or 0
    if since is None or until is None:
        return 0.0, "no recorded start or end: reverting it now"
    if since > now + 1:
        return 0.0, (f"its recorded start is {round(since - now)}s in the future (the clock went back), "
                     "so how long it has run is unknown: reverting it now")
    return max(0.0, min(until - now, secs)), ""


def recover(now: float, now_m: float) -> None:
    """Carry on with faults an earlier run left: one that was not simply active (caught
    injecting or reverting, or after a failed revert) is reverted at once; the rest keep what
    is left of their timers, and the checker reads them back. Each revert reads back the
    target's state."""
    with STATE:
        for name, f in list(FAULTS.items()):
            try:
                phase = f.get("phase", "active")
                left, note = remaining(f, now)
                if phase != "active":  # caught injecting, reverting, or after a failed revert: revert now
                    left, note = 0.0, f"ops restarted while the fault was {phase}: reverting it"
                if note:
                    add_error(f, note)
                f["deadline_m"], f["next_try_m"], f["recovered_at"] = now_m + left, 0, now
                STARTUP["recovered"].append({"label": f["label"], "kind": f["kind"], "phase": phase,
                                             "until": f.get("until"), "left_s": round(left, 1), "note": note})
            except Exception as e:  # noqa: BLE001 - load() validates; never let one record stop the start
                del FAULTS[name]
                add_unresolved(unresolved_entry(name, f"could not be carried on with: {type(e).__name__}: {e}", f))
        changed()


# ---- unresolved cleanup obligations ----------------------------------------------
#
# A fault an earlier run recorded that this one does not carry on with (its record malformed,
# the file unreadable, or it failed to recover) is an unresolved cleanup obligation. It is
# saved in the state file apart from the faults (STORE unresolved), so it survives any number
# of restarts, and it leaves that list only by a verified resolution (a read-back of the
# container recorded with it, by its id, showing what the obligation needs: see
# obligation_readback; one with no recorded id is never resolved by a read-back) or an
# explicit acknowledgement (POST /unresolved/ack). Either way it moves to STORE
# unresolved_resolved (bounded, the oldest dropped and counted) with how, when and what was
# seen, and is saved there too.

OBLIGATIONS_KEPT = 200  # resolved obligations kept; older ones are dropped and counted
OBLIGATION_EVERY = 30  # seconds between read-backs of the containers open obligations name
OBLIGATION_ID = re.compile(r"[0-9A-Za-z][0-9A-Za-z_-]{0,99}")


def obligation_needs(kind: str | None) -> str:
    """What a read-back of the container must show to resolve an obligation of this kind. Pure."""
    if kind in PROCESS:
        return "running"
    if kind in (*NETEM_KINDS, "partition", "leftover"):
        return "no netem and no partition rules in its network namespace, or no namespace (Docker reports none)"
    return "running, with no netem and no partition rules (what the fault was is not known)"


def unresolved_entry(name, why: str, f=None) -> dict:
    """A fault an earlier run recorded that this one does not carry on with: nothing reverts it
    or reads it back as a fault. kind is the recorded kind only when the record's kind agrees
    with what it records (kind_problem), else null: unknown, so its resolution needs both the
    container running and no netem or partition rules."""
    name = name if isinstance(name, str) and PULSAR_NAME.fullmatch(name) else None
    kind = f.get("kind") if isinstance(f, dict) and f.get("kind") in (*FAULT_KINDS, "leftover") \
        and not checked(kind_problem, f) else None
    tid = (f.get("target") or {}).get("id") if isinstance(f, dict) and isinstance(f.get("target"), dict) else None
    tid = tid if isinstance(tid, str) and SAVED_ID.fullmatch(tid) else None
    label = peer_label(name) if name else None
    if not name:
        needs = "until it is acknowledged (POST /unresolved/ack): it names no container"
    elif tid is None:
        needs = ("until it is acknowledged (POST /unresolved/ack): no container id was recorded with it, so no "
                 f"read-back can establish which container it named (one named {label} now may be another)")
    else:
        needs = (f"until a read-back of container {tid[:12]} (recorded as {label}) shows {obligation_needs(kind)}, "
                 "or it is acknowledged (POST /unresolved/ack)")
    return {"id": f"u-{secrets.token_hex(6)}", "name": name, "label": label, "kind": kind,
            "container_id": tid, "problem": why[:300],
            "since": time.time(), "recorded_by": INCARNATION, "last_check": None,
            "cleanup": ("not tracked as a fault: nothing reverts it; the leftover check clears a pause, netem or partition "
                        "rules on a running container, but a stopped or killed container is not started. Listed and "
                        f"saved {needs}")}


def obligation_problem(u, resolved: bool = False) -> str:
    """Why a saved obligation (open, or resolved) cannot be carried on as saved ('' when it can):
    the shape the views, the read-backs and the wrapper read. Pure."""
    if not isinstance(u, dict):
        return f"the record is {type(u).__name__}, not an object"
    checks = [
        (isinstance(u.get("id"), str) and OBLIGATION_ID.fullmatch(u["id"]) is not None, "id is not an obligation id"),
        (_opt(u.get("name"), lambda n: isinstance(n, str) and PULSAR_NAME.fullmatch(n) is not None),
         "name is not null or a lab Pulsar container name"),
        (u.get("label") == (peer_label(u["name"]) if isinstance(u.get("name"), str) and PULSAR_NAME.fullmatch(u["name"])
                            else None), "label does not match its name"),
        (u.get("kind") in (*FAULT_KINDS, "leftover", None), "kind is not null or a fault kind"),
        (all(isinstance(u.get(k), str) for k in ("problem", "cleanup")), "problem or cleanup is not a string"),
        (_opt(u.get("container_id"), lambda i: isinstance(i, str) and SAVED_ID.fullmatch(i) is not None),
         "container_id is not null or a container id"),
        (_opt(u.get("recorded_by"), _str), "recorded_by is not a string"),
        (_wall(u.get("since")), "since is not a wall-clock time"),
        (_opt(u.get("last_check"), lambda c: isinstance(c, dict) and _wall(c.get("at")) and isinstance(c.get("detail"), str)
              and c.get("ok") in (False, None) and _opt(c.get("by"), _str)),
         "last_check is not null or a read-back with its time and detail"),
    ]
    if resolved:
        checks += [
            (_wall(u.get("resolved_at")), "resolved_at is not a wall-clock time"),
            (u.get("resolved_how") in ("read back", "acknowledged"), "resolved_how is not read back or acknowledged"),
            (isinstance(u.get("resolution"), str) and _opt(u.get("note"), _str) and _opt(u.get("resolved_by"), _str),
             "resolution, note or resolved_by is not of its type"),
            (u.get("commands") is None or not _commands_problem(u["commands"]),
             "commands is not null or a list of command records"),
        ]
    return next((why for ok, why in checks if not ok), "")


def carry_obligations(data: dict) -> tuple[list, list, dict, list[str]]:
    """The obligations an earlier run saved: (open, resolved, resolved dropped as {n,
    n_saturated} (take it in with take_obligations), problems). A
    malformed open one is never dropped: it stays open, as an obligation saying so (with its
    container when that can be read); a malformed resolved one is dropped and counted. Pure
    but for the new obligations' ids and times."""
    raw, done = data.get("unresolved"), data.get("unresolved_resolved")
    opened, resolved, problems = [], [], []
    sat = data.get("unresolved_resolved_dropped_saturated")
    try:
        dropped = {"n": count_of(data.get("unresolved_resolved_dropped"), "unresolved_resolved_dropped"),
                   "n_saturated": sat is True}
    except ValueError as e:
        dropped, problems = {"n": 0}, [f"unresolved_resolved_dropped: {e}"]
    if not _flag(sat):
        problems.append("unresolved_resolved_dropped_saturated is not null or a boolean")
    if raw is not None and not isinstance(raw, list):
        problems.append("unresolved is not a list")
        opened.append(unresolved_entry(None, "the unresolved cleanup list an earlier run saved is malformed "
                                             f"({type(raw).__name__}): which containers it named is not known"))
        raw = []
    for i, u in enumerate(raw or []):
        why = checked(lambda: obligation_problem(strip_mono(u)))
        u = strip_mono(u) if not why else u
        if why:
            problems.append(f"unresolved [{i}]: {why}")
            try:
                saved = f"; as saved: {str(u.get('problem'))[:150]}" if isinstance(u, dict) else ""
            except Exception:  # noqa: BLE001 - its problem cannot even be shown
                saved = ""
            opened.append(unresolved_entry(u.get("name") if isinstance(u, dict) else None,
                                           f"an unresolved cleanup an earlier run saved is malformed ({why}): kept "
                                           "unresolved" + saved))
        else:
            opened.append(u)
    if done is not None and not isinstance(done, list):
        problems.append("unresolved_resolved is not a list")
        done = []
    for i, u in enumerate(done or []):
        why = checked(lambda: obligation_problem(strip_mono(u), resolved=True))
        u = strip_mono(u) if not why else u
        if why:
            problems.append(f"unresolved_resolved [{i}]: {why}")
            bump(dropped, "n")
        else:
            resolved.append(u)
    return opened, resolved, dropped, problems


def take_obligations(opened: list, resolved: list, dropped: dict) -> None:
    """Install what carry_obligations read as this run's obligations (STORE)."""
    STORE.update(unresolved=opened, unresolved_resolved=resolved, unresolved_resolved_dropped=dropped["n"],
                 unresolved_resolved_dropped_saturated=bool(dropped.get("n_saturated")))


def add_unresolved(u: dict) -> None:
    """Open an obligation and say so in this start's errors. The caller holds STATE and saves."""
    STORE["unresolved"].append(u)
    STARTUP["errors"].append(f"unresolved cleanup: {u['label'] or u['name'] or 'unknown faults'}: {u['problem']}"[:300])


def keep_resolved(rec: dict) -> None:
    """Keep a resolved obligation, bounded. The caller holds STATE."""
    STORE["unresolved_resolved"].append(rec)
    n = len(STORE["unresolved_resolved"]) - OBLIGATIONS_KEPT
    if n > 0:
        del STORE["unresolved_resolved"][:n]
        bump(STORE, "unresolved_resolved_dropped", n)


def obligation_container(u: dict) -> str | None:
    """The container id an obligation's read-back reads: the one recorded with it (a name alone
    never identifies the container: the one named so now may be a replacement). None when it
    names no container or none was recorded. Pure."""
    cid = u.get("container_id")
    return cid if u.get("name") and isinstance(cid, str) and SAVED_ID.fullmatch(cid) else None


NO_OBLIGATION_ID = ("no container id was recorded with it, so no read-back can establish which container it named "
                    "(one named {label} now may be another): only an acknowledgement closes it")


def obligation_readback(u: dict) -> tuple[bool | None, str, list]:
    """Read back the container an open obligation names, by the container id recorded with it:
    (resolved: true when that container shows what obligation_needs says, false when it does
    not, null when it could not be read or none is identified; what was seen, naming only the
    reads that ran; the commands run). Docker's answer must be for exactly the recorded id;
    the container under the name now is read too, and when it is another one the detail says
    so (what it shows is never used). The recorded container gone resolves a network kind (its
    namespace went with it), never a process kind (nothing to start). Read only."""
    log, kind, label, cid = [], u.get("kind"), u["label"], obligation_container(u)
    need_run, need_net = kind not in (*NETEM_KINDS, "partition", "leftover"), kind not in PROCESS
    if cid is None:
        return None, NO_OBLIGATION_ID.format(label=label), log
    try:
        st = inspect(cid, log)
        if st["state"] != "missing" and st["id"] != cid:
            return None, (f"docker inspect {cid[:12]} answered for container {str(st['id'])[:12]}, not the one recorded "
                          "with it: which container it named is not established"), log
        now = inspect(u["name"], log)
        seen = [f"docker inspect {cid[:12]} (recorded as {label}): {st['state']}"]
        if now["state"] == "missing":
            seen.append(f"no container is named {label} now")
        elif now["id"] != cid:
            seen.append(f"the container named {label} now is another one ({str(now['id'])[:12]}, {now['state']}): "
                        "what it shows says nothing about this obligation")
        if st["state"] == "missing":
            return (False if need_run else True), "; ".join(seen) + (
                " (no such container: nothing to start; acknowledge it if that is expected)" if need_run else
                " (no such container: its network namespace went with it)"), log
        if need_run and st["state"] != "running":
            seen[0] += ", not running"
            return False, "; ".join(seen), log
        if need_net:
            ns = netns(st)
            if ns == "unknown":
                seen[0] += f", and {NETNS_UNKNOWN}"
                return None, "; ".join(seen), log
            if ns == "gone":
                seen.append("Docker reports no process and no network sandbox for it: no namespace to hold netem "
                            "or partition rules")
            else:
                r = helper(log, cid, "sh", "-c", "tc qdisc show dev eth0 && echo @@@ && iptables -S")
                if r.returncode or "@@@" not in r.stdout:
                    return None, f"read-back failed (exit {r.returncode}): {(r.stderr or r.stdout).strip()[-200:]}", log
                shown_tc, shown_ipt = r.stdout.split("@@@", 1)
                netem, part = parse_netem(shown_tc) is not None, chain_present(shown_ipt)
                seen += ["tc qdisc show: " + ("netem at the root of eth0" if netem else "no netem at the root of eth0"),
                         "iptables -S: " + (f"chain {CHAIN} present" if part else f"no {CHAIN} chain")]
                if netem or part:
                    return False, "; ".join(seen), log
        return True, "; ".join(seen), log
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        return None, f"not read back: {e}"[:300], log


def resolve_obligations(by: str) -> list[str]:
    """Read back the container of every open obligation that names one, by its recorded id;
    resolve each whose read-back shows what it needs, and keep the latest unresolving
    read-back on the others (last_check). One without a recorded id is not read: its last_check
    says why, once. Returns the ids resolved."""
    with STATE:
        todo = [dict(u) for u in STORE["unresolved"] if u.get("name")]
    out, touched = [], False
    for u in todo:
        ok, seen, log = obligation_readback(u)
        now = time.time()
        with STATE:
            cur = next((x for x in STORE["unresolved"] if x["id"] == u["id"]), None)
            if cur is None:
                continue  # acknowledged meanwhile
            if obligation_container(u) is None:
                if (cur.get("last_check") or {}).get("detail") != seen:
                    cur["last_check"], touched = {"at": now, "ok": None, "detail": seen, "by": by}, True
                continue
            touched = True
            if ok:
                STORE["unresolved"].remove(cur)
                keep_resolved(dict(cur, resolved_at=now, resolved_how="read back", resolved_by=by,
                                   resolution=seen, note=None, commands=log))
                out.append(cur["id"])
            else:
                cur["last_check"] = {"at": now, "ok": ok, "detail": seen, "by": by}
    if touched:
        try_save()
    return out


RESOLVING = {"busy": False, "last_m": None}


def obligations_tick(now_m: float) -> bool:
    """Start a read-back of the open obligations' containers, in its own thread, at most every
    OBLIGATION_EVERY seconds and once the startup leftover check is done. True if started."""
    with STATE:
        if RESOLVING["busy"] or STARTUP["done_at"] is None or not any(obligation_container(u) for u in STORE["unresolved"]):
            return False
        if RESOLVING["last_m"] is not None and now_m - RESOLVING["last_m"] < OBLIGATION_EVERY:
            return False
        RESOLVING["busy"] = True

    def run_it():
        CTX.by, CTX.cap = "unresolved cleanup read-back", CHECK_CMD_TIMEOUT
        try:
            resolve_obligations("periodic read-back")
        except Exception as e:  # noqa: BLE001 - shown in the log; the next tick tries again
            print(f"unresolved cleanup read-back failed: {type(e).__name__}: {e}", flush=True)
        finally:
            CTX.cap = None
            with STATE:
                RESOLVING.update(busy=False, last_m=mono())
    threading.Thread(target=run_it, daemon=True, name="unresolved read-back").start()
    return True


def acknowledge(body: dict, log: list) -> dict:
    """POST /unresolved/ack {id, note?}: close an open obligation by acknowledgement. It moves to
    the resolved list (kept, saved) with the note; nothing is done to any container. Refused
    (400) for an id that is not open; one already resolved says how, and changes nothing."""
    uid, note = body.get("id"), body.get("note")
    if not isinstance(uid, str) or not OBLIGATION_ID.fullmatch(uid):
        raise ValueError("id is the id of an unresolved cleanup, as in /faults store.unresolved")
    if note is not None and not isinstance(note, str):
        raise ValueError("note is a string")
    note = "".join(ch for ch in (note or "") if ch.isprintable())[:300] or None
    with STATE:
        cur = next((u for u in STORE["unresolved"] if u["id"] == uid), None)
        if cur is None:
            done = next((u for u in STORE["unresolved_resolved"] if u["id"] == uid), None)
            if done is None:
                raise ValueError(f"no unresolved cleanup {uid} is open")
            return {"acknowledged": False, "id": uid, "message": f"{uid} was already resolved ({done['resolved_how']}); "
                                                                 "nothing changed"}
        before = (list(STORE["unresolved"]), list(STORE["unresolved_resolved"]), STORE["unresolved_resolved_dropped"],
                  STORE["unresolved_resolved_dropped_saturated"])
        rec = dict(cur, resolved_at=time.time(), resolved_how="acknowledged", resolved_by=getattr(CTX, "by", None),
                   resolution="acknowledged: no read-back showed it resolved", note=note, commands=[])
        STORE["unresolved"].remove(cur)
        keep_resolved(rec)
        try:
            save()
        except RuntimeError:
            (STORE["unresolved"], STORE["unresolved_resolved"], STORE["unresolved_resolved_dropped"],
             STORE["unresolved_resolved_dropped_saturated"]) = before
            raise
    return {"acknowledged": True, "id": uid, "message": f"unresolved cleanup {uid} ({cur['label'] or 'no container named'}) "
                                                        "acknowledged; kept in store.unresolved_resolved", "resolved": rec}


def obligations_view(commands: bool) -> dict:
    """STORE's obligations as shown: copies, taken under STATE (the caller holds it)."""
    def res(r):
        cmds = r.get("commands")
        return dict(r) if commands else {k: v for k, v in r.items() if k != "commands"} | {
            "n_commands": len(cmds) if isinstance(cmds, list) else None}
    return {"unresolved": [dict(u, last_check=dict(u["last_check"]) if u.get("last_check") else None)
                           for u in STORE["unresolved"]],
            "unresolved_resolved": [res(r) for r in STORE["unresolved_resolved"]],
            "unresolved_resolved_dropped": STORE["unresolved_resolved_dropped"],
            "unresolved_resolved_dropped_saturated": STORE["unresolved_resolved_dropped_saturated"]}


# ---- inject ----------------------------------------------------------------

class TargetLock:
    """A lock that says who holds it (CTX.by) and since when, so a revert that waits for it can
    say what it waits for."""

    def __init__(self):
        self._lock, self.by, self.since_m = threading.Lock(), None, None

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        ok = self._lock.acquire(blocking, timeout)
        if ok:
            self.by, self.since_m = getattr(CTX, "by", None) or "unknown", mono()
        return ok

    def release(self) -> None:
        self.by = self.since_m = None
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc):
        self.release()


TARGET_LOCKS: dict[str, TargetLock] = {}


def target_lock(name: str) -> TargetLock:
    """Held while anything acts on one target: an injection, a revert, an operation, the
    startup cleanup. Read-backs do not take it (see check_tick)."""
    with STATE:
        return TARGET_LOCKS.setdefault(name, TargetLock())


def resolve_partition(f: dict, log: list) -> None:
    """Find the peers' current addresses and describe the cut."""
    p = f["partition"]
    r = call(log, ["docker", "ps", "-a", "--filter", f"label=com.docker.compose.project={PROJECT}",
                   "--format", "{{.Names}}"], timeout=20)
    if r.returncode:
        raise RuntimeError(f"could not list the lab's containers: {r.stderr.strip()[-200:]}")
    names = peer_names(p["groups"], f["name"], r.stdout.split())
    if not names:
        raise ValueError(f"no {', '.join(p['groups'])} containers to cut {f['label']} from")
    r = call(log, ["docker", "inspect", *names], timeout=20)
    if r.returncode:
        raise RuntimeError(f"could not inspect the peers: {r.stderr.strip()[-200:]}")
    addrs = peer_addrs(json.loads(r.stdout))
    found = {n: addrs.get(n, {"state": "missing", "ips": []}) for n in names}
    cut = {peer_label(n): a["ips"] for n, a in found.items() if a["ips"]}
    skipped = {peer_label(n): a["state"] for n, a in found.items() if not a["ips"]}
    if not cut:
        raise ValueError(f"none of the peers is running with an address: {skipped}")
    p.update(cut=cut, skipped=skipped, names={peer_label(n): n for n, a in found.items() if a["ips"]},
             ips=sorted({ip for v in cut.values() for ip in v}, key=ipaddress.IPv4Address))
    f["what"] = partition_what(f["label"], cut, skipped, p["action"])


def same_target(f: dict, st: dict) -> str:
    """Why st is not the container the fault was put on ('' if it is). Raises RuntimeError when
    the fault does not record that container's id and start time: whether st is it is unknown."""
    t = f.get("target") or {}
    if not t.get("id") or t.get("started") is None:
        raise RuntimeError(f"the container {f['label']}'s fault was put on is not recorded with its id and start time: "
                           "whether it is still the same container is not known")
    if st["id"] != t["id"]:
        return "a different container now (recreated)"
    return "restarted (a new network namespace)" if st["started"] != t["started"] else ""


def read_netem(f: dict, log: list) -> list[str]:
    return netem_mismatch(netem_wanted(f["netem"]), tc(ref_of(f), "qdisc", "show", "dev", "eth0", log=log))


def read_partition(f: dict, log: list) -> list[str]:
    jumps, rules = partition_rules(f["partition"]["ips"], f["partition"]["action"])
    return partition_mismatch(jumps, rules, iptables_show(ref_of(f), log))


def apply(f: dict, log: list) -> None:
    ref, label = ref_of(f), f["label"]
    if f["netem"]:
        tc(ref, "qdisc", "replace", "dev", "eth0", "root", "netem", *f["netem"], log=log)
        f["verify_started_m"] = clock()  # (wall, monotonic); *_m: never saved
        bad = read_netem(f, log)
        if bad:
            raise RuntimeError(f"netem on {label} is not what was asked: {'; '.join(bad)}")
        f["verified"] = f"tc qdisc show: netem at the root of eth0 with exactly {' '.join(f['netem'])}"
    elif f["partition"]:
        jumps, rules = partition_rules(f["partition"]["ips"], f["partition"]["action"])
        r = helper(log, ref, "iptables-restore", "--noflush", stdin=restore_input(jumps, rules))
        if r.returncode:
            raise RuntimeError(f"iptables-restore on {label}: {(r.stderr or r.stdout).strip()[-300:]}")
        f["verify_started_m"] = clock()  # (wall, monotonic); *_m: never saved
        bad = read_partition(f, log)
        if bad:
            raise RuntimeError(f"rules not as asked on {label} after applying: {'; '.join(bad)}")
        f["verified"] = (f"iptables -S shows chain {CHAIN} holding exactly the {len(rules)} rules asked, in order, "
                         "and the jump to it first in INPUT and in OUTPUT")
    else:
        stop_t = str(f.get("stop_timeout", 10))
        run(["docker", "stop", "-t", stop_t, ref] if f["kind"] == "stop" else ["docker", f["kind"], ref], log)
        expect_process(f, log)
    if f["netem"] or f["partition"]:
        moved = same_target(f, inspect(ref, log))
        if moved:
            raise RuntimeError(f"{label} {moved} while the fault was applied")
    f["verified_at"], f["verified_at_m"] = clock()


def expect_process(f: dict, log: list) -> None:
    f["verify_started_m"] = clock()  # (wall, monotonic); *_m: never saved
    st = inspect(ref_of(f), log)
    if st["state"] != EXPECT[f["kind"]]:
        raise RuntimeError(f"{f['label']} is {st['state']} after docker {f['kind']}, not {EXPECT[f['kind']]}")
    f["verified"] = f"docker inspect: container {st['state']}"


INSTANCES = itertools.count(1)  # this process's fault instances: "<INCARNATION>:<n>", never reused


def new_instance() -> str:
    with STATE:
        return f"{INCARNATION}:{next(INSTANCES)}"


def new_fault(f: dict, st: dict, log: list) -> dict:
    """Fill in what is recorded before anything is done to the target. instance: this fault's
    immutable identity, kept with it (and saved) until it ends and in its history entry; a
    fault from an older state file without one keeps none (its identity is unknown)."""
    f.update(instance=new_instance(), target=identity(st), commands=log, commands_dropped=0, errors=[], errors_dropped=0,
             phase="injecting", check=None, checks=[], checks_dropped=0, verified=None, verified_at=None)
    start_timer(f)
    return f


def start_timer(f: dict) -> None:
    now = time.time()
    f.update(since=now, until=now + f["seconds"], deadline_m=mono() + f["seconds"])


def begin(faults: list[dict]) -> None:
    """Record the faults durably, or refuse: nothing is done to a target whose intent is not on disk."""
    with STATE:
        for f in faults:
            FAULTS[f["name"]] = f
        m = getattr(CTX, "mut", None)
        if m is not None:  # the request listed these: see mutated
            m["begun"].extend((f["name"], f.get("instance")) for f in faults)
        changed()
        try:
            save()
        except RuntimeError:
            for f in faults:
                FAULTS.pop(f["name"], None)
            changed()
            raise


def activate(f: dict) -> None:
    """The fault is in place, read back: its injection read-back is its first check, from the
    start of that read-back (verify_started_m) to its completion (verified_at)."""
    with STATE:
        f["phase"] = "active"
        started = f.pop("verify_started_m", None) or (f["verified_at"], f["verified_at_m"])
        record_check(f, {"started_at": started[0], "started_m": started[1], "at": f["verified_at"],
                         "at_m": f["verified_at_m"], "dur_s": round(f["verified_at_m"] - started[1], 3),
                         "ok": True, "by": "injection", "abandoned": False, "detail": f["verified"], "error": None})
        try_save()


def failed_inject(f: dict, e: Exception) -> None:
    """Some of it may be in place: revert now; it stays listed until a revert proves it gone."""
    add_error(f, f"inject: {e}")
    try:
        note = revert(f["name"], "failed")
    except (RuntimeError, subprocess.TimeoutExpired) as e2:
        raise OpsError(f"{f['label']}: {f['kind']} failed ({e}) and so did undoing it; "
                       f"it stays listed and the watchdog keeps retrying: {e2}", instance=f.get("instance")) from None
    raise OpsError(f"{f['label']}: {f['kind']} failed and was undone: {e}"
                   + (f" ({note})" if note else ""), instance=f.get("instance")) from None


def refuse_if_faulted(name: str, label: str) -> None:
    if name in FAULTS:
        raise ValueError(f"{label} has an active fault ({FAULTS[name]['kind']}); restore it first")


def inject(body: dict, log: list) -> dict:
    f = fault_plan(body)
    name = f["name"]
    with target_lock(name):
        refuse_if_faulted(name, f["label"])
        st = inspect(name, log)
        check_expected(f.pop("expect_id"), st)  # before anything is done; from here on it acts by st's id
        if st["state"] != "running":
            raise ValueError(f"{f['label']} is {st['state']}; a fault needs it running "
                             "(reverting would otherwise start something that was meant to be down)")
        if f["partition"]:
            resolve_partition(f, log)
        begin([new_fault(f, st, log)])
        try:
            apply(f, log)
        except Exception as e:  # noqa: BLE001 - whatever went wrong, some of it may be in place
            failed_inject(f, e)
        activate(f)
    rb = f"; read back: {f['verified']}" if f.get("verified") else ""
    return {"message": f"{f['label']}: {f['what']}, for {f['seconds']}s{rb}", "fault": fault_view(f, mono())}


# ---- revert ------------------------------------------------------------------

def net_mechanisms(f: dict) -> tuple[bool, bool, str]:
    """(remove netem, remove partition rules, why both) for a fault's revert: what its kind puts
    in place (kind_problem). A descriptor whose kind and records disagree is never trusted for
    which to remove: both are removed and read back, and why says so. Pure."""
    has_n, has_p = bool(f.get("netem")), bool(f.get("partition"))
    if not kind_problem(f) and f["kind"] not in PROCESS:
        return has_n, has_p, ""
    return True, True, f"its record is inconsistent ({kind_problem(f) or 'a process fault'}): both netem and partition rules checked"


def undo_network(f: dict, log: list) -> str:
    """Remove netem or partition rules (by net_mechanisms; both when the record is inconsistent)
    from the target's network namespace and read back that they are gone; the read-back kept
    names exactly the reads that ran. A namespace Docker reports gone takes them with it."""
    label, ref = f["label"], ref_of(f)
    do_n, do_p, why = net_mechanisms(f)
    thing = " and ".join(t for t, on in (("netem qdisc", do_n), ("partition rules", do_p)) if on)
    t0 = clock()
    st = inspect(ref, log)  # Unreadable: keep the fault, retry
    if st["state"] == "missing":
        readback(f, t0, "docker inspect: no such container")
        return removed(f, log, f"the {thing} went with it") + (f" ({why})" if why else "")
    ns = netns(st)
    if ns == "gone":
        readback(f, t0, f"docker inspect: {st['state']}, no process and no network sandbox")
        return (f"{label} is {st['state']}: Docker reports no network namespace for it (no process, "
                f"no sandbox), so no {thing} is left to remove; Docker creates a new one if it starts") + (f" ({why})" if why else "")
    if ns == "unknown":
        raise RuntimeError(f"{label} is {st['state']} and {NETNS_UNKNOWN}; retrying")
    if do_n:
        r = helper(log, ref, "tc", "qdisc", "del", "dev", "eth0", "root")
        if r.returncode and not any(s in r.stderr for s in ("No such file", "Cannot delete")):
            raise RuntimeError(r.stderr.strip()[-300:] or f"tc exit {r.returncode}")
    if do_p:
        helper(log, ref, "sh", "-c", REMOVE_CHAIN)
    t1, reads = clock(), []  # the read-back: from the first read that shows them gone to the last
    if do_n:
        shown = tc(ref, "qdisc", "show", "dev", "eth0", log=log)
        if parse_netem(shown) is not None:
            raise RuntimeError(f"netem still in place on {label}: {shown.strip()[:200]}")
        reads.append("tc qdisc show: no netem qdisc")
    if do_p:
        shown = iptables_show(ref, log)
        if chain_present(shown):
            raise RuntimeError(f"partition rules still in place on {label}: "
                               f"{[s for s in shown.splitlines() if CHAIN in s][:4]}")
        reads.append("iptables -S: no partition rules")
    readback(f, t1, "; ".join(reads))
    notes = [f"read back on {label} ({st['state']}): no {thing}"] + ([why] if why else [])
    if (f.get("target") or {}).get("started") and st["started"] != f["target"]["started"]:
        notes.append(f"{label} restarted during the fault (its start time changed), so its network namespace is a "
                     f"new one; read back without the {thing}")
    if isinstance(f.get("partition"), dict) and f["partition"].get("names"):
        try:
            notes.append(peers_moved(f["partition"], log))
        except (RuntimeError, subprocess.TimeoutExpired) as e:
            notes.append(f"whether a peer's address changed during the cut is not known: {e}")
    return "; ".join(n for n in notes if n)


def removed(f: dict, log: list, gone: str) -> str:
    """The container the fault was put on is gone. Say so, and what now has its name, read only:
    a recreated namesake is never touched for a fault it did not have."""
    tid = ((f.get("target") or {}).get("id") or "")[:12]
    try:
        now = inspect(f["name"], log)
        rep = None if now["state"] == "missing" else {"id": now["id"], "state": now["state"], "started": now["started"],
                                                      "error": None}
    except Unreadable as e:
        rep = {"id": None, "state": None, "started": None, "error": str(e)[:300]}
    f["removed"], f["replacement"] = True, rep
    s = (f"the container {f['label']}'s fault was put on ({tid or 'id not recorded'}) no longer exists "
         f"(docker inspect: no such container): {gone}; ")
    if rep is None:
        return s + "no container has its name now"
    if rep["error"]:
        return s + f"whether another container has its name now was not read: {rep['error']}"
    return s + f"another container has its name now (id {rep['id'][:12]}, {rep['state']}): not touched"


def undo_process(f: dict, log: list) -> str:
    """Start or unpause the container the fault was put on (by id), then read back that it runs.
    If it is gone there is nothing to restore; a recreated namesake is left as it is."""
    label, notes, ref = f["label"], [], ref_of(f)
    t0 = clock()
    st = inspect(ref, log)
    if st["state"] == "missing":
        readback(f, t0, "docker inspect: no such container")
        return removed(f, log, "nothing to start or unpause")
    if st["state"] == "paused":
        r = call(log, ["docker", "unpause", ref])
        if r.returncode and "not paused" not in r.stderr:
            raise RuntimeError(f"docker unpause {label}: {r.stderr.strip()[-300:]}")
    elif st["state"] in ("exited", "created", "dead"):
        if f["kind"] == "pause":
            notes.append(f"{label} was {st['state']}, not paused; started to restore its state before the fault")
        run(["docker", "start", ref], log)
    elif st["state"] != "running":
        raise RuntimeError(f"{label} is {st['state']}; retrying until it settles")
    t1 = clock()
    after = inspect(ref, log)
    if after["state"] != "running":
        raise RuntimeError(f"{label} is {after['state']} after the revert, not running")
    readback(f, t1, "docker inspect: running")
    notes.append(f"read back: {label} running (started {after['started']})")
    return "; ".join(notes)


def readback(f: dict, started: tuple[float, float], detail: str) -> None:
    """Keep the read-back that showed the fault gone on the fault (restore_readback): from the
    start of the read that showed it to its completion."""
    f["restore_readback"] = timed(started, detail=detail)


def undo(f: dict, log: list) -> str:
    """Remove the fault and prove it gone; return what the read-back showed. A process fault
    whose record also names netem or partition rules (inconsistent: load refuses such a record)
    is started or unpaused and then has both removed and read back."""
    if f["kind"] not in PROCESS:
        return undo_network(f, log)
    note = undo_process(f, log)
    if f.get("netem") is None and f.get("partition") is None:
        return note
    after = f.get("restore_readback")
    net = undo_network(f, log)
    if after and f.get("restore_readback"):
        rb = f["restore_readback"]  # one read-back: from the start of the first read to the end of the last
        f["restore_readback"] = dict(rb, detail=f"{after['detail']}; {rb['detail']}", started_at=after["started_at"],
                                     started_m=after["started_m"], dur_s=round(rb["at_m"] - after["started_m"], 3))
    return f"{note}; {net}"


def peers_moved(p: dict, log: list) -> str:
    """Peers whose address changed since the cut started: the cut stopped covering them. Raises
    RuntimeError when their addresses could not be read back (whether they moved is unknown)."""
    names = list(p.get("names", {}).values())
    if not names:
        return ""
    r = call(log, ["docker", "inspect", *names], timeout=20)
    if r.returncode:
        raise RuntimeError(f"peer addresses not read back (docker inspect exit {r.returncode}): "
                           f"{(r.stderr or r.stdout).strip()[-200:]}")
    try:
        now = peer_addrs(json.loads(r.stdout or "[]"))
    except (ValueError, KeyError, TypeError, AttributeError) as e:
        raise RuntimeError(f"peer addresses not read back: {type(e).__name__}: {e}"[:300]) from None
    moved = [f"{peer_label(n)} now {' '.join(now[n]['ips']) or now[n]['state']}"
             for n in names if n in now and now[n]["ips"] != p["cut"][peer_label(n)]]
    return (f"address changed during the cut, so the rules (on its address at start) did not match its new one: "
            f"{', '.join(moved)}") if moved else ""


def revert(name: str, how: str, log: list | None = None) -> str:
    """Undo the fault on name, retrying. Raises if it could not; the fault then stays listed
    with its error. On success it moves to the history, ended `how`. The caller holds the
    target's lock."""
    f, mine = FAULTS[name], []
    with STATE:
        f["phase"] = "reverting"
        abandon(name, f"the fault's revert ({how}) began while it ran; the revert did not wait for it")
        try_save()
    try:
        for attempt in range(1, REVERT_TRIES + 1):
            try:
                note = undo(f, mine)
                break
            except (RuntimeError, subprocess.TimeoutExpired) as e:
                add_error(f, f"revert attempt {attempt}: {e}")
                if attempt == REVERT_TRIES:
                    with STATE:
                        f["error"] = f"could not revert after {REVERT_TRIES} tries: {e}"[:300]
                        bump(f, "fails", 1, FAILS_MAX)
                        wait = retry_wait(f["fails"])
                        f["next_try"], f["next_try_m"] = time.time() + wait, mono() + wait
                        f["phase"] = "failed"
                    raise RuntimeError(f"{f['label']}: {f['error']}") from None
                time.sleep(1)
    finally:
        with STATE:
            if mine is not f["commands"]:
                f["commands"].extend(mine)
            keep_commands(f)
            if log is not None and log is not f["commands"]:
                log.extend(mine)
            try_save()
    with STATE:
        del FAULTS[name]
        changed()
        if len(HISTORY) == HISTORY_MAX:
            bump(COUNTS, "history_dropped")
        HISTORY.append(history_entry(f, how, time.time(), mono(), note))
        try_save()
    return f"{f['label']}: {f['kind']} reverted" + (f" ({note})" if note else "")


def ended_instance(instance: str) -> dict | None:
    """The newest history entry of that fault instance, if the history still holds it."""
    with STATE:
        return next((h for h in reversed(HISTORY) if h.get("instance") == instance), None)


def restore_one(name: str, log: list, label: str, instance: str | None = None) -> tuple[str, str | None] | dict:
    """Revert the fault on name. With instance (contract C23), only if the fault there now is
    that instance, decided under the target's lock: if that instance already ended (its history
    entry says how), a dict saying so and that nothing was done; if another instance is there,
    or none and the history does not hold it, Conflict (409), nothing done. Reverted: (what the
    revert said, the instance reverted)."""
    if not target_lock(name).acquire(timeout=120):
        raise RuntimeError(f"{label}: its fault is still being reverted or read back after 120 s; try again")
    try:
        with STATE:
            active = (FAULTS.get(name) or {}).get("instance") if name in FAULTS else None
            present = name in FAULTS
        if instance is not None and not (present and active == instance):
            h = ended_instance(instance)
            if h is not None:
                other = (f"; the fault on {label} now is another instance ({active or 'id unknown'}), not touched"
                         if present else "")
                return {"restored": False, "instance": instance, "ended_how": h.get("ended"),
                        "ended_at": h.get("ended_at"), "active_instance": active if present else None,
                        "message": f"{label}: fault {instance} already ended ({h.get('ended')}); nothing done"
                                   + other}
            found = (active or "an instance with no id") if present else "none"
            raise Conflict(f"fault instance changed: expected {instance}, found {found}")
        if not present:
            raise ValueError(f"{label} has no fault")
        return revert(name, "restored", log), active
    finally:
        target_lock(name).release()


INSTANCE_ID = re.compile(r"[0-9A-Za-z][0-9A-Za-z:._-]{0,99}")


def instance_of(body: dict) -> str | None:
    """The optional instance of a restore (contract C23): the C15 id of the fault meant."""
    v = body.get("instance")
    if v is None:
        return None
    if not isinstance(v, str) or not INSTANCE_ID.fullmatch(v):
        raise ValueError("instance is a fault instance id (as in /faults), up to 100 letters, digits and :._-")
    return v


def restore(body: dict, log: list) -> dict:
    if body.get("all") not in (None, False, True):
        raise ValueError("all is true or false")
    if body.get("all"):
        if body.get("instance") is not None:
            raise ValueError("instance names one fault: give what and n with it, not all")
        results = []
        with STATE:
            labels = {n: (FAULTS[n]["label"], FAULTS[n].get("instance")) for n in sorted(FAULTS)}
        for name, (label, inst) in labels.items():
            mine, mark = [], mutation_mark(getattr(CTX, "mut", None))
            try:  # each fault by the instance listed when the restore began (C23)
                got = restore_one(name, mine, label, inst)
                if isinstance(got, dict):
                    results.append({"label": label, "instance": inst, "ok": True, "restored": False,
                                    "ended_how": got["ended_how"], "message": got["message"]})
                else:
                    results.append({"label": label, "instance": inst, "ok": True, "restored": True, "message": got[0]})
            except ValueError:
                results.append({"label": label, "instance": inst, "ok": True, "restored": False,
                                "ended_how": None, "message": f"{label}: already reverted"})
            except Conflict as e:
                gone = name not in FAULTS  # ended, and its history entry already dropped
                results.append({"label": label, "instance": inst, "ok": gone, "restored": False, "ended_how": None,
                                **({"message": f"{label}: already ended (not in the history)"} if gone else
                                   {"error": str(e), "mutated": False})})
            except (RuntimeError, subprocess.TimeoutExpired) as e:
                results.append({"label": label, "instance": inst, "ok": False, "error": str(e),
                                "mutated": mutated(getattr(CTX, "mut", None), mark)})
            results[-1]["commands"] = mine
            log.extend(mine)
        failed = [r for r in results if not r["ok"]]
        if failed:
            raise OpsError("; ".join(r["error"] for r in failed), results=results)
        return {"message": "; ".join(r["message"] for r in results) or "nothing to restore", "results": results}
    name, label = target(body)
    want = instance_of(body)
    if name not in FAULTS and want is None:
        raise ValueError(f"{label} has no fault")
    got = restore_one(name, log, label, want)
    if isinstance(got, dict):
        return got
    return {"message": got[0], "instance": got[1], "restored": True}


# ---- read-back of active faults ----------------------------------------------

def check(f: dict, started: tuple[float, float] | None = None) -> dict:
    """Read back whether an active fault still covers its target. ok: True, False, or None
    when it could not be read; started_at/started_m when the read began, at/at_m when it
    completed (wall clock, monotonic), dur_s; commands: what was run."""
    log, started = [], started or clock()

    def done(**rest) -> dict:
        return timed(started, by="periodic", abandoned=False, commands=log, **rest)
    try:
        st = inspect(ref_of(f), log)
        if f["kind"] in PROCESS:
            ok = st["state"] == EXPECT[f["kind"]]
            detail = f"container {st['state']}" + ("" if ok else f", not {EXPECT[f['kind']]}: the fault no longer holds")
        elif netns(st) == "gone":
            ok, detail = False, (f"container {st['state']}: Docker reports no such container" if st["state"] == "missing"
                                 else f"container {st['state']}: Docker reports no process and no network sandbox, "
                                      "so no namespace holds the fault")
        elif netns(st) == "unknown":
            return done(ok=None, detail=None,
                        error=f"container {st['state']}, and {NETNS_UNKNOWN}: whether the fault holds is not known")
        else:
            bad = read_netem(f, log) if f["netem"] else read_partition(f, log)
            moved = same_target(f, st)
            if f["partition"] and not bad and not moved:  # an unread peer address leaves it unknown (raises)
                bad = [m for m in [peers_moved(f["partition"], log)] if m]
            ok = not bad and not moved
            detail = "; ".join(([f"{f['label']} {moved}"] if moved else []) + bad) or "in place as asked"
        return done(ok=ok, detail=detail, error=None)
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        return done(ok=None, detail=None, error=str(e)[:300])


def record_check(f: dict, chk: dict) -> None:
    """Keep a read-back on its fault: its commands in the fault's record, its outcome in the
    fault's bounded list of read-backs (counting what is dropped). since_prev_s is measured
    between completions. The caller holds STATE."""
    cmds = chk.get("commands") or []
    if cmds and cmds is not f["commands"]:
        f["commands"].extend(cmds)
        keep_commands(f)
    if chk.get("by") == "periodic":
        f["check"] = chk
    checks = f.setdefault("checks", [])
    prev_m = checks[-1].get("at_m") if checks else None
    since = None if prev_m is None or chk.get("at_m") is None else round(chk["at_m"] - prev_m, 1)
    checks.append({k: v for k, v in chk.items() if k != "commands"} | {"n_commands": len(cmds), "since_prev_s": since})
    if len(f["checks"]) > MAX_CHECKS:
        n = len(f["checks"]) - MAX_CHECKS
        del f["checks"][:n]
        bump(f, "checks_dropped", n)


def due_checks(faults: dict, now_m: float) -> list[str]:
    """Active faults whose last read-back is CHECK_EVERY or more seconds old, on the monotonic
    clock; one never read back by this process is due. Pure."""
    def last(f):
        return (f.get("check") or {}).get("at_m") or f.get("verified_at_m") or float("-inf")
    return [n for n, f in faults.items() if f.get("phase") == "active" and f["deadline_m"] > now_m
            and now_m - last(f) >= CHECK_EVERY]


# A read-back runs in its own thread, one at a time per target, and never holds the target's
# lock: a revert never waits for one. Each command it runs is capped at CHECK_CMD_TIMEOUT
# seconds; one that has not completed within CHECK_BOUND seconds, or whose fault starts being
# reverted while it runs, is abandoned: recorded on the fault as unknown (ok null, abandoned
# true), and its own result, when it comes, is not used.
CHECK_BOUND = 30
CHECK_CMD_TIMEOUT = 20
CHECKING: dict[str, dict] = {}  # target name -> the read-back in flight: {fault, started, abandoned}


def abandon(name: str, why: str) -> None:
    """Abandon the read-back in flight on name, if any: record it on its fault as unknown, from
    its start to now. The caller holds STATE."""
    job = CHECKING.get(name)
    if not job or job["abandoned"]:
        return
    job["abandoned"] = True
    f = job["fault"]
    if FAULTS.get(name) is f:
        record_check(f, timed(job["started"], by="periodic", abandoned=True, ok=None, detail=None,
                              error=f"read-back abandoned after {round(mono() - job['started'][1], 1)}s: {why}"))


def check_one(name: str, job: dict | None = None) -> None:
    """Run one read-back of name's fault and record it, unless it was abandoned meanwhile or the
    fault is no longer the same active one. Without job it is started here (tests, a direct call)."""
    if job is None:
        with STATE:
            f = FAULTS.get(name)
            if not f or f.get("phase") != "active" or name in CHECKING:
                return
            job = CHECKING[name] = {"fault": f, "started": clock(), "abandoned": False}
    CTX.by, CTX.cap = f"read-back {name}", CHECK_CMD_TIMEOUT
    try:
        chk = check(job["fault"], job["started"])
    except Exception as e:  # noqa: BLE001 - recorded as unknown, never a dead thread with the slot held
        chk = timed(job["started"], by="periodic", abandoned=False, commands=[], ok=None, detail=None,
                    error=f"{type(e).__name__}: {e}"[:300])
    finally:
        CTX.cap = None
    with STATE:
        if CHECKING.get(name) is job:
            del CHECKING[name]
        f = FAULTS.get(name)
        if job["abandoned"] or f is not job["fault"] or f.get("phase") != "active":
            return  # already recorded as abandoned, or the fault is being reverted or gone
        record_check(f, chk)
        try_save()


def check_tick(now_m: float) -> list[str]:
    """Abandon read-backs past CHECK_BOUND, then start one for each due fault that has none in
    flight, each in its own thread. Returns the names started."""
    jobs = {}
    with STATE:
        late = [n for n, j in CHECKING.items() if not j["abandoned"] and now_m - j["started"][1] > CHECK_BOUND]
        for name in late:
            abandon(name, f"it had not completed within {CHECK_BOUND}s; its result, if it comes, is not used")
        for name in [n for n in due_checks(FAULTS, now_m) if n not in CHECKING]:
            jobs[name] = CHECKING[name] = {"fault": FAULTS[name], "started": clock(), "abandoned": False}
        if late:
            try_save()
    for name, job in jobs.items():
        threading.Thread(target=check_one, args=(name, job), daemon=True, name=f"read-back {name}").start()
    return list(jobs)


def checker():
    """Read back every active fault every CHECK_EVERY seconds, and the containers open cleanup
    obligations name every OBLIGATION_EVERY seconds."""
    while True:
        time.sleep(1)
        try:
            check_tick(mono())
            obligations_tick(mono())
        except Exception as e:  # noqa: BLE001 - the checker keeps running; the failure is shown in the log
            print(f"read-back tick failed: {type(e).__name__}: {e}", flush=True)


def due(faults: dict, now_m: float) -> list[str]:
    """Faults whose time is up and that are not waiting out a failed revert, on the monotonic
    clock. Pure."""
    return [n for n, f in faults.items() if f["deadline_m"] <= now_m and f.get("next_try_m", 0) <= now_m]


REVERTING: set = set()


def still_due(name: str, fault: dict | None, now_m: float) -> str:
    """Why the watchdog job for `fault` on name must not revert now ('' when it must): the fault
    there now is not the one the job was scheduled for (by object and by instance: a queued job
    never reverts a replacement), or its time is not up, or it is waiting out a failed revert's
    backoff. fault None: whatever fault is there now (a direct call). The caller holds STATE."""
    cur = FAULTS.get(name)
    if cur is None:
        return "no fault there now"
    if fault is not None and (cur is not fault or cur.get("instance") != fault.get("instance")):
        return (f"the fault there now (instance {cur.get('instance')}) is not the one this job was scheduled for "
                f"(instance {fault.get('instance')})")
    if not due({name: cur}, now_m):
        return "its time is not up, or it is waiting out a failed revert's backoff"
    return ""


def expire(name: str, fault: dict | None = None) -> None:
    """The watchdog's revert of one due fault, in its own thread. fault: the fault object the job
    was scheduled for (watchdog), bound to it: under the target's lock it reverts only if that
    same instance is still there and still due (deadline and backoff rechecked), so a job queued
    behind a manual restore never reverts the replacement injected since."""
    CTX.by = f"watchdog {name}"
    lock = target_lock(name)
    try:
        if not lock.acquire(blocking=False):
            return  # a request has it (fault view: restore.target_held_by); the next tick tries again
        try:
            with STATE:  # under the target's lock: nothing can replace or re-time the fault until revert
                why = still_due(name, fault, mono())
            if why:
                print(f"watchdog: not reverting {name}: {why}", flush=True)
            else:
                with mutating():
                    print(revert(name, "expired") + " (timer)", flush=True)
        finally:
            lock.release()
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        print(f"could not revert {name}: {e}", flush=True)
    finally:
        with STATE:
            REVERTING.discard(name)


def watchdog():
    """Revert every fault whose time is up, each in its own thread so one slow revert or a long
    request does not hold up another; retry one that failed, backing off up to 30 s."""
    while True:
        time.sleep(1)
        try:
            watchdog_tick(mono())
        except Exception as e:  # noqa: BLE001 - the watchdog keeps running; the failure is shown in the log
            print(f"watchdog tick failed: {type(e).__name__}: {e}", flush=True)


def watchdog_tick(now_m: float) -> list[tuple[str, dict]]:
    """Start a revert job for each due fault that has none: each job bound to the fault object
    it was scheduled for (see expire). Returns (name, fault) of the jobs started."""
    with STATE:
        jobs = [(n, FAULTS[n]) for n in due(FAULTS, now_m) if n not in REVERTING]
        REVERTING.update(n for n, _ in jobs)
    for name, fault in jobs:
        threading.Thread(target=expire, args=(name, fault), daemon=True, name=f"revert {name}").start()
    return jobs


# ---- startup -----------------------------------------------------------------

def leftover(name: str, ident: dict | None, kind: str, why: str, log: list, netem=False, partition=False) -> dict:
    """A leftover that could not be cleared, or not read, tracked as a fault the watchdog
    reverts (and reads back) like any other, on the container it was found on (by id)."""
    now = time.time()
    return {"name": name, "label": peer_label(name), "kind": kind, "seconds": 0, "params": {},
            "what": f"left by an earlier run, not cleared at startup: {why}"[:300],
            "netem": ["leftover"] if netem else None, "partition": {"leftover": True} if partition else None,
            "target": ident, "commands": list(log), "commands_dropped": 0, "errors": [why[:300]],
            "errors_dropped": 0, "phase": "failed", "since": now, "until": now, "deadline_m": mono(),
            "check": None, "checks": [], "checks_dropped": 0, "verified": None, "verified_at": None}


def clean_one(cid: str, name: str, state: str, log: list) -> dict | None:
    """Undo what an earlier run may have left on one container (by the id it was listed with),
    reading each step back. The fault to track if something is left or could not be read, else None."""
    ident, netem, partition = {"id": cid, "started": None}, None, None
    errors = []
    try:
        st = inspect(cid, log)
        if st["state"] == "missing":
            STARTUP["notes"].append(f"{name} was removed before its leftovers were checked")
            return None
        ident = identity(st)
        if state == "paused" or st["state"] == "paused":
            r = call(log, ["docker", "unpause", cid])
            after = inspect(cid, log)
            if after["state"] != "running":
                why = f"{name} left paused; unpause exit {r.returncode} {r.stderr.strip()[-200:]}; read back: {after['state']}"
                STARTUP["errors"].append(why)
                return leftover(name, ident, "pause", why, log)
            STARTUP["notes"].append(f"unpaused leftover {name} (read back: running)")
        netem = parse_netem(tc(cid, "qdisc", "show", "dev", "eth0", log=log)) is not None
        if netem:
            tc(cid, "qdisc", "del", "dev", "eth0", "root", log=log)
            netem = parse_netem(tc(cid, "qdisc", "show", "dev", "eth0", log=log)) is not None
            (errors if netem else STARTUP["notes"]).append(
                f"{'could not remove' if netem else 'removed'} leftover netem on {name} (read back)")
        partition = chain_present(iptables_show(cid, log))
        if partition:
            helper(log, cid, "sh", "-c", REMOVE_CHAIN)
            partition = chain_present(iptables_show(cid, log))
            (errors if partition else STARTUP["notes"]).append(
                f"{'could not remove' if partition else 'removed'} leftover partition rules on {name} (read back)")
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        errors.append(f"could not check or clear leftovers on {name}: {e}"[:300])
        netem, partition = netem is not False, partition is not False  # not read: not known clean
    STARTUP["errors"].extend(errors)
    if netem or partition:
        return leftover(name, ident, "leftover", "; ".join(errors), log, netem, partition)
    return None


LIVE_STATES = ("running", "paused", "restarting")  # a container clean_one reads: it has a network namespace


def clean_leftovers() -> None:
    """Undo what an earlier run left that the state file does not account for, one container
    at a time under its lock. Every command is kept in STARTUP and saved; what cannot be
    cleared or read becomes a tracked fault. Every container of the project is listed, stopped
    ones included (docker ps -a): one that is not running has no network namespace to clear,
    and nothing here starts it, but it is named in the startup notes, since an earlier run's
    stop or kill fault on it may be one this ops has no record of (lost with its state file,
    when no obligation names it). Whether it was stopped by a fault or on purpose is not known."""
    log: list = []
    r = call(log, ["docker", "ps", "-a", "--filter", f"label=com.docker.compose.project={PROJECT}",
                   "--format", "{{.ID}} {{.Names}} {{.State}}"], timeout=20)
    keep_startup(log)
    clean_helpers()
    if r.returncode:
        STARTUP["errors"].append(f"could not list the lab's containers, so leftovers were not checked: "
                                 f"{r.stderr.strip()[-200:]}")
        return
    for line in r.stdout.splitlines():
        tok = line.split()
        if len(tok) != 3 or not PULSAR_NAME.fullmatch(tok[1]):
            continue
        cid, name, state = tok
        with target_lock(name):
            if name in FAULTS:  # a recorded fault, or one injected since this start: not a leftover
                continue
            if state not in LIVE_STATES:
                STARTUP["notes"].append(
                    f"{name} is {state} (listed with docker ps -a): not checked for leftover netem or partition rules "
                    "(it has no running network namespace) and not started; if an earlier run's stop or kill fault on "
                    "it was lost, nothing here restarts it"[:300])
                continue
            mine: list = []
            with mutating():
                f = clean_one(cid, name, state, mine)
            with STATE:
                keep_startup(mine)
                if f:
                    FAULTS[name] = f
                    changed()
                try_save()


def clean_helpers() -> None:
    """Remove helper containers an earlier ops run left (one whose command timed out, say),
    reading each back gone: while one exists it holds a container's network namespace."""
    log: list = []
    try:
        left = [h for h in list_helpers(log) if h["run"] != INCARNATION]
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        left = []
        STARTUP["errors"].append(f"helper containers of earlier runs not checked: {e}"[:300])
    for h in left:
        with mutating():
            gone, why = remove_helper(h["name"], log)
        (STARTUP["notes"] if gone else STARTUP["errors"]).append(
            f"helper container {h['name']} ({h['state']}) left by an earlier run: {why}"[:300])
    keep_startup(log)


def keep_startup(log: list) -> None:
    with STATE:
        STARTUP["commands"].extend(log)
        keep_commands(STARTUP)


STARTUP_HOLD = "startup"


def start() -> None:
    """Load what an earlier run left and pick its faults' timers up again; until the leftover
    check is done, new faults and operations are refused."""
    CTX.by = "startup"
    STARTUP.update(at=time.time(), done_at=None, recovered=[], notes=[], errors=[], commands=[],
                   commands_dropped=0, previous=None)
    with STATE:
        HOLDS[STARTUP_HOLD] = {"id": STARTUP_HOLD, "reason": "ops is starting: checking the lab's containers for "
                                                           "leftovers of an earlier run",
                               "since": time.time(), "until": None, "until_m": None, "renewed": 0}
    try:
        load()
    except Exception as e:  # noqa: BLE001 - the watchdog and HTTP service must still start and show it
        STARTUP["errors"].append(f"loading the earlier run's state failed: {type(e).__name__}: {e}"[:300])
    try:  # whatever load installed is recovered, even after a failure in load
        recover(time.time(), mono())
    except Exception as e:  # noqa: BLE001 - as above
        STARTUP["errors"].append(f"recovering the earlier run's faults failed: {type(e).__name__}: {e}"[:300])
        with STATE:  # never a fault without its timer: the watchdog would fail on it
            for name in [n for n, f in FAULTS.items() if not isinstance(f, dict) or "deadline_m" not in f]:
                add_unresolved(unresolved_entry(name, f"not carried on with: {e}", FAULTS[name]))
                del FAULTS[name]
            changed()
    try_save()


def finish_startup() -> None:
    """The leftover check, run once the watchdog and the HTTP service are up."""
    CTX.by = "startup leftovers"
    try:
        clean_leftovers()
    except Exception as e:  # noqa: BLE001 - the hold must come off and the failure be shown
        STARTUP["errors"].append(f"leftover check failed: {type(e).__name__}: {e}"[:300])
    try:  # the leftover check may have cleared what an open obligation names: read it back
        for uid in resolve_obligations("startup read-back"):
            STARTUP["notes"].append(f"unresolved cleanup {uid} resolved: read back (see store.unresolved_resolved)")
    except Exception as e:  # noqa: BLE001 - as above
        STARTUP["errors"].append(f"read-back of unresolved cleanup failed: {type(e).__name__}: {e}"[:300])
    finally:
        with STATE:
            STARTUP["done_at"] = time.time()
            HOLDS.pop(STARTUP_HOLD, None)
            try_save()
        for s in STARTUP["notes"] + STARTUP["errors"]:
            print(f"startup: {s}", flush=True)


def startup() -> None:
    """Everything a start does, in order (the service runs finish_startup in a thread)."""
    start()
    finish_startup()


# ---- views -----------------------------------------------------------------

VIEW_KEYS = ("label", "instance", "kind", "what", "params", "netem", "seconds", "since", "until", "verified", "verified_at",
             "errors", "errors_dropped", "next_try", "fails", "phase", "target", "group", "commands_dropped",
             "recovered_at", "checks_dropped", *FAULT_SATURATED)
STALE_AFTER = 2 * CHECK_EVERY + 5  # a read-back older than this no longer says whether the fault holds


def effective(f: dict, now_m: float) -> dict:
    """Whether the latest read-back (the injection's, or a periodic one) shows the fault in place.
    ok: True or False; None when the fault is not active, was not read back by this process,
    the read-back failed, or it is older than STALE_AFTER seconds. Pure."""
    last = (f.get("checks") or [None])[-1]
    none = {"ok": None, "at": None, "age_s": None}
    if f.get("phase") != "active":
        return none | {"why": f"the fault is {f.get('phase')}, not active"}
    if not last or last.get("at_m") is None:
        return none | {"why": "not read back since ops started"}
    age = round(now_m - last["at_m"], 1)
    seen = {"at": last["at"], "age_s": age}
    if age > STALE_AFTER:
        return none | seen | {"why": f"last read back {age}s ago, more than {STALE_AFTER}s: not known now"}
    if last["ok"] is None:
        return none | seen | {"why": f"read-back failed: {last.get('error')}"}
    return seen | {"ok": last["ok"], "why": last.get("detail") or ""}


def check_view(chk: dict | None, now_m: float, commands: bool) -> dict | None:
    if not chk:
        return None
    age = None if chk.get("at_m") is None else round(now_m - chk["at_m"], 1)
    return {k: v for k, v in wall_only(chk).items() if commands or k != "commands"} | {"age_s": age}


def restore_view(f: dict, now_m: float) -> dict:
    """Where the fault's restore stands. state: not_due (time left on its timer), reverting,
    retry_wait (a revert failed; the next try is at next_try), or overdue (its time is up and no
    revert is under way: target_held_by says what holds its target, null when nothing does and
    the watchdog starts it within a second). overdue_s on the monotonic clock."""
    od = overdue(f, now_m)
    lk = TARGET_LOCKS.get(f.get("name"))
    by, since_m = (lk.by, lk.since_m) if lk is not None and lk.locked() else (None, None)
    if f.get("phase") == "reverting":
        state = "reverting"
    elif od is None:
        state = "not_due"
    elif f.get("next_try_m", 0) > now_m:
        state = "retry_wait"
    else:
        state = "overdue"
    return {"state": state, "overdue_s": od, "target_held_by": by,
            "target_held_s": None if by is None or since_m is None else round(now_m - since_m, 1)}


def checking_view(name: str | None, now_m: float) -> dict | None:
    """The read-back in flight on a target: when it started, for how long, whether abandoned."""
    job = CHECKING.get(name)
    return None if not job else {"started_at": job["started"][0], "age_s": round(now_m - job["started"][1], 1),
                                 "abandoned": job["abandoned"]}


def fault_view(f: dict, now_m: float, commands: bool = False) -> dict:
    p = f.get("partition") or {}
    return ({k: f.get(k) for k in VIEW_KEYS}
            | {"left": left_s(f, now_m), "overdue_s": overdue(f, now_m),
               "deadline_in_s": deadline_in(f, now_m), "next_try_in_s": next_try_in(f, now_m),
               "restore": restore_view(f, now_m), "checking": checking_view(f.get("name"), now_m),
               "error": f.get("error", ""), "check": check_view(f.get("check"), now_m, commands),
               "checks": [check_view(c, now_m, False) for c in f.get("checks") or []],
               "check_gaps": check_gaps(f),
               "effective": effective(f, now_m), "container_id": (f.get("target") or {}).get("id")}
            | ({"partition": {k: p.get(k) for k in ("action", "groups", "cut", "skipped")}} if p else {})
            | ({"commands": list(f["commands"])} if commands else {"n_commands": len(f["commands"])}))


def holds_view(now_m: float) -> list[dict]:
    """The barriers held now, without their tokens; expired ones are dropped. until is wall
    clock, display only; until_in_s (C50) is the monotonic seconds left on the hold, unrounded,
    > 0 (an expired one is dropped), null for one with no end (sealed, or ops' startup hold).
    The caller holds STATE."""
    for token in [t for t, h in HOLDS.items() if h["until_m"] is not None and h["until_m"] <= now_m]:
        del HOLDS[token]
    return [{k: h.get(k) for k in ("id", "reason", "since", "until", "renewed")}
            | {"sealed": h.get("sealed_at"), "until_in_s": None if h["until_m"] is None else h["until_m"] - now_m}
            for h in HOLDS.values()]


def startup_view(st: dict, commands: bool) -> dict:
    return {k: v for k, v in st.items() if k not in ("commands", "previous")} | (
        {"commands": list(st.get("commands") or [])} if commands else {"n_commands": len(st.get("commands") or [])})


def faults_view(commands: bool = False) -> dict:
    with STATE:  # read_at: when this snapshot was taken, under the lock that holds it still
        now, now_m = clock()
        faults, hist, holds = list(FAULTS.values()), list(HISTORY), holds_view(now_m)
        start = startup_view(STARTUP, commands)
        if STARTUP.get("previous"):
            start["previous"] = startup_view(STARTUP["previous"], commands)
        views = [fault_view(f, now_m, commands) for f in faults]
        store = dict(STORE) | obligations_view(commands)
    # every kept read-back stays (bounded per fault, MAX_CHECKS): without them an ended fault's
    # verified interval could only be drawn from its injection to its last read-back. n_commands
    # and n_checks are null when the ops that saved the entry did not record them
    hist = [h if commands else {k: v for k, v in h.items() if k != "commands"}
            | {"n_commands": len(h["commands"]) if isinstance(h.get("commands"), list) else None,
               "n_checks": len(h["checks"]) if isinstance(h.get("checks"), list) else None} for h in hist]
    with JLOCK:
        jseq, jdropped, jsat, jstore = (COUNTS["journal_seq"], COUNTS["journal_dropped"],
                                        COUNTS["journal_dropped_saturated"], journal_store())
    return {"faults": views, "history": hist, "history_dropped": COUNTS["history_dropped"],
            "history_dropped_saturated": COUNTS["history_dropped_saturated"], "store": store,
            "startup": start, "barrier": holds, "check_every": CHECK_EVERY, "stale_after": STALE_AFTER,
            "read_at": now, "journal_seq": jseq, "journal_dropped": jdropped, "journal_dropped_saturated": jsat,
            "journal_store": jstore,
            "incarnation": INCARNATION,
            "kinds": FAULT_KINDS, "max_seconds": MAX_SECS, "peers": list(PEER_GROUPS), "actions": ACTIONS}


def journal_view(after: int = 0, limit: int = 200) -> dict:
    """Journal entries whose rev is after `after`, in rev order, at most limit. A command's rev
    moves on when it ends, so a reader that saw it running gets it again with its result. Also:
    how many the bound dropped and the highest rev among them (a reader whose cursor is below
    it missed entries), the first seq still kept, and the journal file's state."""
    with JLOCK:
        entries = sorted((e for e in JOURNAL if e.get("rev", 0) > after), key=lambda e: e["rev"])[:limit]
        first = JOURNAL[0].get("seq") if JOURNAL else None
        return {"entries": [dict(e) for e in entries], "first_kept": first, "last": COUNTS["journal_seq"],
                "dropped": COUNTS["journal_dropped"], "dropped_saturated": COUNTS["journal_dropped_saturated"],
                "dropped_through_rev": COUNTS["journal_dropped_through_rev"],
                "incarnation": INCARNATION, "store": journal_store(), "read_at": time.time()}


def journal_store() -> dict:
    """The journal file's state: path, latest write error (null after a later write succeeds),
    how many writes failed in all, what start read it from and any load error. The caller
    holds JLOCK."""
    return {"path": journal_path(), "error": JSTORE["error"], "error_at": JSTORE["error_at"],
            "failures": JSTORE["failures"], "load_error": JSTORE["load_error"], "loaded_from": JSTORE["loaded_from"],
            "kept_aside": JSTORE["kept_aside"],
            "keep_error": (JSTORE["keep_pending"] or {}).get("error")}


# ---- the barrier ---------------------------------------------------------------

def blocked() -> str:
    """Why new faults and operations are refused now ('' if they are not)."""
    with STATE:
        holds = holds_view(mono())
    return "; ".join(h["reason"] for h in holds)


class BarrierLost(OpsError):
    """The barrier named is not held: it expired, was released, or ops restarted since."""


def hold_seconds(body: dict) -> int:
    return integer(body, "hold", 1, MAX_HOLD, 0, "a barrier, in seconds")


def barrier(body: dict) -> dict:
    """Hold, renew, seal or release a barrier. Held, it refuses new faults and operations for up
    to `hold` seconds, or until it is released with its token. It is taken only between requests,
    so no operation is under way once it is held. Restores, reverts and reads go on. Sealed
    (seal), it is held with no end until this process exits (or it is released).

    Each barrier has a public id and belongs to this ops process (incarnation). Renewing it
    with its token extends it and proves it held without a break since it was taken: an
    expired one cannot be renewed, and a restarted ops knows no token, so both are refused
    (BarrierLost) rather than taken again."""
    if "release" in body:
        with STATE:
            if not isinstance(body["release"], str) or body["release"] == STARTUP_HOLD or body["release"] not in HOLDS:
                raise ValueError("no barrier with that token")
            del HOLDS[body["release"]]
        return {"message": "barrier released", "barrier": faults_view()["barrier"], "incarnation": INCARNATION}
    if "renew" in body:
        return renew(body["renew"], hold_seconds(body))
    if "seal" in body:
        return seal(body["seal"])
    secs = hold_seconds(body)
    reason = re.sub(r"[^\w .,:;()/-]", "", str(body.get("reason") or "barrier"))[:100]
    if not LOCK.acquire(timeout=330):
        raise RuntimeError("an operation is still running after 330 s; barrier not held")
    try:
        token, bid = secrets.token_hex(16), secrets.token_hex(4)
        now = time.time()
        with STATE:
            HOLDS[token] = {"id": bid, "reason": f"held: {reason}", "since": now, "until": now + secs,
                            "until_m": mono() + secs, "renewed": 0}
            gen = GEN["n"]
    finally:
        LOCK.release()
    return {"message": f"new faults and operations refused for {secs}s or until released", "token": token,
            "id": bid, "incarnation": INCARNATION, "since": now, "until": now + secs, "hold_s": secs,
            "generation": gen}


def held(token, now_m: float) -> dict:
    """The barrier with this token, still held by this process's monotonic clock; else
    BarrierLost (and an expired one is dropped). A barrier's until_m only ever moves on while
    it is still held (renew), and a lapsed one is never held again, so one held now has been
    held without a break since it was taken. The caller holds STATE."""
    h = HOLDS.get(token) if isinstance(token, str) and token != STARTUP_HOLD else None
    if h is None or (h["until_m"] is not None and h["until_m"] <= now_m):
        if h is not None:
            del HOLDS[token]
        raise BarrierLost("barrier not held: it expired or was released, or ops restarted since it was taken "
                          f"(this ops: {INCARNATION}); new faults and operations may have been admitted since",
                          incarnation=INCARNATION)
    return h


def sealed_reply(h: dict) -> dict:
    return {"message": "barrier sealed: held without a break since it was taken (this ops process's monotonic "
                       "clock), and from the seal on with no end: new faults and operations are refused until this "
                       "ops process exits", "id": h["id"], "incarnation": INCARNATION, "sealed": True,
            "since": h["since"], "sealed_at": h["sealed_at"], "until": None, "renewed": h["renewed"],
            "generation": GEN["n"]}


def seal(token) -> dict:
    """Seal a barrier that is still held (held): from now on it has no end, so nothing this
    process admits after the seal can be a fault or an operation, whatever either clock does.
    Proves, by the monotonic clock alone, that it was held without a break from its taking to
    the seal. Sealing a sealed one says so again. Refuses (BarrierLost) one that is not held."""
    now_m = mono()
    with STATE:
        h = held(token, now_m)
        if h.get("sealed_at") is None:
            h.update(until=None, until_m=None, sealed_at=time.time())
        return sealed_reply(h)


def renew(token, secs: int) -> dict:
    """Extend a barrier that is still held, from now; refuse one that is not."""
    now, now_m = time.time(), mono()
    with STATE:
        h = held(token, now_m)
        if h.get("sealed_at") is not None:  # held with no end already: a renewal changes nothing
            return sealed_reply(h)
        h.update(until=now + secs, until_m=now_m + secs, renewed=h["renewed"] + 1)
        return {"message": f"barrier renewed for {secs}s", "id": h["id"], "incarnation": INCARNATION,
                "since": h["since"], "until": h["until"], "hold_s": secs, "renewed": h["renewed"], "generation": GEN["n"]}


# ---- read back the actual state --------------------------------------------------

def project_containers(log: list | None, all_: bool = True) -> list[str]:
    r = call(log, ["docker", "ps", *(["-a"] if all_ else []), "--filter",
                   f"label=com.docker.compose.project={PROJECT}", "--format", "{{.Names}}"], timeout=20)
    if r.returncode:
        raise RuntimeError(f"docker ps failed (exit {r.returncode}): {r.stderr.strip()[-200:]}")
    return sorted(n for n in r.stdout.split() if n)


def audit_one(name: str) -> dict:
    """What is actually in place on one container: state, a root netem qdisc, partition rules.
    netem and partition stay null where its network namespace was not examined."""
    log = []
    out = {"name": name, "label": peer_label(name), "state": None, "netem": None, "partition": None,
           "error": None, "commands": log}
    try:
        st = inspect(name, log)
        out["state"] = st["state"]
        ns = netns(st)
        if ns == "present":
            r = helper(log, st["id"], "sh", "-c", "tc qdisc show dev eth0 && echo @@@ && iptables -S")
            if r.returncode or "@@@" not in r.stdout:
                raise RuntimeError(f"read-back failed (exit {r.returncode}): {(r.stderr or r.stdout).strip()[-200:]}")
            shown_tc, shown_ipt = r.stdout.split("@@@", 1)
            out["netem"], out["partition"] = parse_netem(shown_tc) is not None, chain_present(shown_ipt)
        elif ns == "gone" and st["state"] != "missing":
            out["netem"] = out["partition"] = False  # no process, no sandbox: no namespace to hold either
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        out["error"] = str(e)[:300]
    return out


def audit_summary(rows: list[dict], faulted: set[str]) -> dict:
    """From per-container read-backs: what is left in place that no active fault accounts for,
    and what could not be read. A container that still exists and whose network namespace was
    not examined is unreadable, never clean. Pure."""
    left, unread = [], []
    for c in rows:
        if c["error"] or c["state"] is None:
            unread.append(f"{c['label']}: {c['error'] or 'state not read'}")
        elif c["state"] != "missing" and None in (c["netem"], c["partition"]):
            unread.append(f"{c['label']}: {c['state']} and {NETNS_UNKNOWN}")
        elif c["name"] not in faulted:
            things = [t for t, on in (("paused", c["state"] == "paused"), ("netem", c["netem"]),
                                      ("partition rules", c["partition"])) if on]
            if things:
                left.append(f"{c['label']}: {', '.join(things)}")
    return {"leftovers": left, "unreadable": unread,
            "stopped": [c["label"] for c in rows if c["state"] not in ("running", "paused", "missing", None)],
            "clean": not left and not unread}


def audit_view(commands: bool = False) -> dict:
    """Read back the actual state of every Pulsar container, and list every helper container
    ops ran. Read only; several seconds.

    consistent: the fault list did not change while it read, no operation that changes
    containers (a request, a revert) was under way at its start or ran during it, ops was not
    still checking for leftovers, and the helper list was read; clean needs it. active_faults
    are the faults listed throughout. A helper container no running command accounts for is a
    leftover: it holds a container's network namespace."""
    t0 = time.time()
    with STATE:
        before, gen0, act0 = set(FAULTS), GEN["n"], dict(ACTIVITY)
        starting = STARTUP["done_at"] is None
    names = [n for n in project_containers(None) if PULSAR_NAME.fullmatch(n)]
    rows = [audit_one(n) for n in names]
    try:
        helpers, helpers_error = list_helpers(None), None
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        helpers, helpers_error = None, str(e)[:300]
    with STATE:
        after, labels = set(FAULTS), {n: f["label"] for n, f in FAULTS.items()}
        gen1, act1, starting = GEN["n"], dict(ACTIVITY), starting or STARTUP["done_at"] is None
        holds = holds_view(mono())
        now_m = mono()
        for h in helpers or []:
            h["accounted"] = helper_accounted(h, now_m)
    why = (["the fault list changed while the containers were read"] if gen1 != gen0 else []) + (
        ["an operation that changes containers was under way when the read-back started"] if act0["busy"] else []) + (
        ["an operation that changes containers ran during the read-back"] if act1["gen"] != act0["gen"] else []) + (
        ["ops was still checking for leftovers of an earlier run"] if starting else [])
    if not commands:
        rows = [{k: v for k, v in r.items() if k != "commands"} for r in rows]
    summary = audit_summary(rows, before & after)
    if helpers is None:
        summary["unreadable"].append(f"helper containers: {helpers_error}")
    else:
        summary["leftovers"] += [f"helper container {h['name']} ({h['state']}, run {h['run'] or 'unknown'}): "
                                 "left by ops; it holds a container's network namespace"
                                 for h in helpers if not h["accounted"]]
    summary["clean"] = not summary["leftovers"] and not summary["unreadable"]
    return {"started_at": t0, "read_at": time.time(), "incarnation": INCARNATION, "containers": rows,
            "helpers": helpers, "helpers_error": helpers_error,
            "active_faults": sorted(labels[n] for n in before & after), "consistent": not why,
            "inconsistent": why, "barrier": holds, **summary, "clean": summary["clean"] and not why}


JARS: dict = {}  # (container id, started at) -> `ls /pulsar/lib`: fixed while it runs
DIGESTS: dict = {}  # image id -> repo digests


LOG_TAILS: dict = {}  # (container id, FinishedAt) -> (log summary, error): read once per ended run
LOG_TAIL_LINES = 200
_STACK = re.compile(r"^\s+(at |\.\.\. \d+ more)")
_EXC = re.compile(r"([A-Za-z_][\w$.]*(?:Exception|Error))(?=[:\s]|$)")
_RECORD = re.compile(r"^\d{4}-\d\d-\d\dT[\d:,.]+\S*\s+\[[^\]]*\]\s+(\w+)\s+\S+\s+-\s+(.*)$")


def log_summary(text: str) -> dict:
    """The end of a stopped container's log, summarised: the exception types its last lines name
    (simple names, most frequent first, at most 5) and its last 3 log records (level and message,
    stack frames left out). Pure."""
    lines = [ln for ln in text.splitlines() if ln.strip() and not _STACK.match(ln)]
    counts: dict = {}
    for ln in lines:
        for m in _EXC.finditer(ln):
            name = re.split(r"[.$]", m[1])[-1]
            counts[name] = counts.get(name, 0) + 1
    records = [f"{m[1]} {m[2].strip()[:200]}" for m in map(_RECORD.match, lines) if m]
    return {"exceptions": sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:5], "last": records[-3:]}


def versions_view() -> dict:
    """What each container of the project really runs: image reference, image id and digest,
    state and start time, its full id, its IPv4 addresses (ips: [] unless running; null with
    ips_error when Docker reported one that is not IPv4), when that inspect completed
    (inspected_at, wall clock: display and correlation only) and how long before this reply was
    built it completed (inspect_age_s, seconds on this process's monotonic clock: what a reader
    ages the identity by), and for Pulsar's image the jars installed in it (`ls /pulsar/lib` inside the
    running container). Read only. A read that fails is null with its error, never an empty
    value; a failed container list or inspect fails the whole view."""
    t0 = time.time()
    names = project_containers(None)
    insp, inspected_at, inspected_m = [], None, None
    if names:
        r = call(None, ["docker", "inspect", *names], timeout=20)
        inspected_at, inspected_m = clock()
        if r.returncode:
            raise RuntimeError(f"docker inspect failed (exit {r.returncode}): {r.stderr.strip()[-200:]}")
        insp = loads_strict(r.stdout)
        if not isinstance(insp, list) or not all(isinstance(c, dict) for c in insp):
            raise ValueError("docker inspect did not answer a list of containers")
    out = []
    for c in insp:
        name, image, st = c["Name"].lstrip("/"), c["Image"], c["State"]
        try:
            ips, ips_error = container_ips(c), None
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            ips, ips_error = None, f"addresses not read: {type(e).__name__}: {e}"[:200]
        row = {"name": name, "service": c["Config"]["Labels"].get("com.docker.compose.service"),
               "id": c["Id"], "ips": ips, "ips_error": ips_error, "inspected_at": inspected_at,
               "ref": c["Config"]["Image"], "image_id": image, "digests": None, "digests_error": None,
               "status": st.get("Status"), "started": st.get("StartedAt"), "lib": None, "lib_error": None,
               # how it last ended, as Docker records it (a container that never stopped has exit_code 0 and a
               # zero finish time), and for one not running the last lines of its log: why it stopped, in its words
               "exit_code": st.get("ExitCode"), "finished": st.get("FinishedAt"), "oom_killed": st.get("OOMKilled"),
               "log_tail": None, "log_tail_error": None}
        if st.get("Status") not in ("running", "paused"):
            lk = (c["Id"], st.get("FinishedAt"))
            if lk not in LOG_TAILS:
                lg = call(None, ["docker", "logs", "--tail", str(LOG_TAIL_LINES), c["Id"]], timeout=10)
                LOG_TAILS[lk] = (log_summary(lg.stdout + lg.stderr), None) if lg.returncode == 0 else \
                    (None, (lg.stderr or lg.stdout).strip()[-200:] or f"exit {lg.returncode}")
            row["log_tail"], row["log_tail_error"] = LOG_TAILS[lk]
        if image not in DIGESTS:
            d = call(None, ["docker", "image", "inspect", "-f", "{{json .RepoDigests}}", image], timeout=20)
            if d.returncode == 0:
                DIGESTS[image] = json.loads(d.stdout or "null")
            else:
                row["digests_error"] = (d.stderr or d.stdout).strip()[-200:] or f"exit {d.returncode}"
        row["digests"] = DIGESTS.get(image)
        key = (c["Id"], st.get("StartedAt"))
        pulsar = bool(PULSAR_NAME.fullmatch(name))
        if st.get("Status") == "running" and key not in JARS and pulsar:
            j = call(None, ["docker", "exec", c["Id"], "ls", "/pulsar/lib"], timeout=10)
            if j.returncode == 0:
                JARS[key] = j.stdout
            else:
                row["lib_error"] = (j.stderr or j.stdout).strip()[-200:] or f"exit {j.returncode}"
        elif key not in JARS and pulsar:
            row["lib_error"] = f"not read: the container is {st.get('Status')}"
        row["lib"] = JARS.get(key)
        out.append(row)
    for key in set(JARS) - {(c["Id"], c["State"].get("StartedAt")) for c in insp}:
        del JARS[key]  # only what the containers run now: the cache stays bounded
    for image in set(DIGESTS) - {c["Image"] for c in insp}:
        del DIGESTS[image]
    for lk in set(LOG_TAILS) - {(c["Id"], c["State"].get("FinishedAt")) for c in insp}:
        del LOG_TAILS[lk]
    e = call(None, ["docker", "version", "-f", "{{.Server.Version}}"], timeout=20)
    engine = e.stdout.strip() if e.returncode == 0 else ""
    now_m = mono()  # as the reply is built: the inspection's age on this process's monotonic clock
    for row in out:
        row["inspect_age_s"] = round(now_m - inspected_m, 3)
    return {"containers": out, "engine": engine or None,
            "engine_error": None if engine else ((e.stderr or e.stdout).strip()[-200:] or f"exit {e.returncode}"),
            "started_at": t0, "read_at": time.time()}


# ---- operations ----------------------------------------------------------------

def compose_image(config: dict, service: str) -> str | None:
    """The image `docker compose config --format json` resolves for a service. Pure."""
    return ((config.get("services") or {}).get(service) or {}).get("image")


def pulsar_image(log: list) -> dict:
    """The image every existing Pulsar container of the lab was created from: {ref, id}.
    Refuses when they disagree."""
    names = [n for n in project_containers(log)
             if PULSAR_NAME.fullmatch(n)]
    if not names:
        raise RuntimeError("no Pulsar container of the lab to take the image from")
    r = call(log, ["docker", "inspect", "-f", "{{.Config.Image}} {{.Image}}", *names], timeout=20)
    if r.returncode:
        raise RuntimeError(f"could not read the running image: {r.stderr.strip()[-200:]}")
    seen = {tuple(line.split()) for line in r.stdout.splitlines() if line.strip()}
    if len(seen) != 1:
        raise RuntimeError(f"the lab's Pulsar containers use different images {sorted(seen)}; refusing to add one")
    ref, image_id = seen.pop()
    return {"ref": ref, "id": image_id}


def compose_with_image(log: list, services: list[str]) -> dict:
    """The environment for a compose command that creates Pulsar containers, so they use the
    image the lab already runs: PULSAR_VERSION from that image's tag, then checked against what
    compose resolves. Refuses on any mismatch."""
    img = pulsar_image(log)
    m = re.fullmatch(r"apachepulsar/pulsar:([\w][\w.-]*)", img["ref"])
    env = {"PULSAR_VERSION": m[1]} if m else {}
    r = call(log, [*COMPOSE, "--profile", "spare", "config", "--format", "json"], timeout=60, env=env)
    if r.returncode:
        raise RuntimeError(f"docker compose config failed: {r.stderr.strip()[-300:]}")
    config = json.loads(r.stdout)
    wrong = {s: compose_image(config, s) for s in services if compose_image(config, s) != img["ref"]}
    if wrong:
        raise RuntimeError(f"compose would create {wrong}, but the lab runs {img['ref']}; refusing")
    return {"env": env, "image": img}


CREATED_FMT = "{{.Id}} {{.Name}} {{.Image}} {{.State.Status}}"


def read_created(names: list[str], img: dict, log: list, did: str) -> list[dict]:
    """Read back the containers a compose command created or kept: each one's id, name, image
    and state, one line per container. Raises RuntimeError saying what `did` (the compose
    command) did and what was and was not verified when they could not be read, or when one is
    from another image than the lab's or is not running."""
    if not names:
        return []
    r = call(log, ["docker", "inspect", "-f", CREATED_FMT, *names], timeout=20)
    if r.returncode:
        raise RuntimeError(f"{did}, but the containers were not read back, so their images, states and count are "
                           f"not verified: {r.stderr.strip()[-200:]}")
    got = []
    for line in r.stdout.splitlines():
        tok = line.split()
        if len(tok) != 4:
            raise RuntimeError(f"{did}, but a read-back line was not understood, so images, states and count are "
                               f"not verified: {line[:120]!r}")
        got.append({"id": tok[0], "name": tok[1].lstrip("/"), "image": tok[2], "state": tok[3]})
    if len(got) != len(names):
        raise RuntimeError(f"{did}, but {len(names)} containers were listed and {len(got)} read back, so their "
                           "images, states and count are not verified")
    wrong = [f"{c['name']} {c['image'][:19]}" for c in got if c["image"] != img["id"]]
    if wrong:
        raise RuntimeError(f"{did}, but read back from another image than the lab's ({img['id']}): {wrong}")
    down = [f"{c['name']} {c['state']}" for c in got if c["state"] != "running"]
    if down:
        raise RuntimeError(f"{did}, but read back not running: {', '.join(down)}")
    return got


def check_created(names: list[str], img: dict, log: list) -> None:
    """One created container, read back: from the lab's image, and running."""
    read_created(names, img, log, "created")


def outage(body: dict, log: list) -> dict:
    """Stop ZooKeeper members together, as one stop fault each: the watchdog starts them again
    on the timer and reads back that they run."""
    secs = integer(body, "seconds", 5, 20, 0, "an outage")
    ms = body.get("members")
    if not isinstance(ms, list) or not ms or len(ms) > COUNT["zookeeper"]:
        raise ValueError(f"members is a list of 1 to {COUNT['zookeeper']} member numbers")
    members = sorted({integer({"member": m}, "member", 1, COUNT["zookeeper"]) for m in ms})
    plans = [fault_plan({"what": "zookeeper", "n": m, "kind": "stop", "seconds": secs}) for m in members]
    locks = [target_lock(p["name"]) for p in plans]
    for lk in locks:
        lk.acquire()
    try:
        group = f"zookeeper outage {time.time():.0f}"
        for p in plans:
            refuse_if_faulted(p["name"], p["label"])
            st = inspect(p["name"], log)
            if st["state"] != "running":
                raise ValueError(f"{p['label']} is {st['state']}; an outage needs every chosen member running")
            p.pop("expect_id", None)
            new_fault(p, st, log)
            p.update(group=group, stop_timeout=2,
                     what="docker stop requested (SIGTERM, then SIGKILL after 2 s) in a ZooKeeper outage")
        begin(plans)
        try:
            run(["docker", "stop", "-t", "2", *[p["target"]["id"] for p in plans]], log)
            for p in plans:
                expect_process(p, log)
                p["verified_at"], p["verified_at_m"] = clock()
        except Exception as e:  # noqa: BLE001 - some members may be stopped
            errs = []
            for p in plans:
                try:
                    failed_inject(p, e)
                except RuntimeError as e2:
                    errs.append(str(e2))
            raise OpsError("; ".join(errs), instances=[p.get("instance") for p in plans]) from None
        for p in plans:
            start_timer(p)
            activate(p)
    finally:
        for p in plans:  # each keeps its own record from here on
            if isinstance(p.get("commands"), list):
                p["commands"] = list(p["commands"])
        for lk in locks:
            lk.release()
    labels = ", ".join(p["label"] for p in plans)
    return {"message": f"stopped ZooKeeper {labels} (docker stop -t 2, exit 0; read back exited); the "
                       f"watchdog is set to start them again after {secs}s and to read back whether they run "
                       "(see faults)",
            "faults": [fault_view(p, mono()) for p in plans]}


def op(body: dict, log: list) -> dict:
    what, verb = body.get("what"), body.get("op")
    if not isinstance(what, str) or what not in COUNT:
        raise ValueError("what is broker, bookie or zookeeper")
    if not isinstance(verb, str):
        raise ValueError("op is stop, kill, pause, unpause, start, outage (zookeeper) or scale (broker)")
    if verb in VERBS:
        n = number(body, what)
        name, expect = f"{PROJECT}-{what}-{n}", expected_id(body)
        with target_lock(name):
            refuse_if_faulted(name, label_of(what, n))
            if expect is not None:  # bound to that container: by its id, refused if it changed
                check_expected(expect, inspect(name, log))
                run(["docker", verb, expect], log)
                return {"message": f"docker {verb} {name} (container {expect[:12]}, as expected): exit 0; its state "
                                   "after it was not read back"}
            if verb == "start" and what == "bookie" and inspect(name, log)["state"] == "missing":
                c = compose_with_image(log, [f"bookie-{n}"])
                run([*COMPOSE, "--profile", "spare", "up", "-d", "--no-deps", f"bookie-{n}"], log, env=c["env"])
                check_created([name], c["image"], log)
                return {"message": f"bookie-{n} added: read back running, from {c['image']['ref']}"}
            run(["docker", verb, name], log)
        return {"message": f"docker {verb} {name}: exit 0; its state after it was not read back"}
    if verb == "outage" and what == "zookeeper":
        return outage(body, log)
    if verb == "scale" and what == "broker":
        count = integer(body, "count", 1, COUNT["broker"], 0)
        with STATE:
            busy = sorted(f["label"] for n, f in FAULTS.items() if n.startswith(f"{PROJECT}-broker-"))
        if busy:
            raise ValueError(f"brokers with an active fault ({', '.join(busy)}); restore them before scaling")
        c = compose_with_image(log, ["broker"])
        run([*COMPOSE, "up", "-d", "--no-deps", "--no-recreate", "--scale", f"broker={count}", "broker"], log,
            env=c["env"])
        did = f"docker compose scaled broker to {count} (exit 0)"
        try:
            listed = [n for n in project_containers(log) if re.fullmatch(rf"{re.escape(PROJECT)}-broker-\d+", n)]
        except (RuntimeError, subprocess.TimeoutExpired) as e:
            raise RuntimeError(f"{did}, but the brokers were not listed, so their count, images and states are "
                               f"not verified: {e}"[:400]) from None
        got = read_created(listed, c["image"], log, did)  # every listed broker, stopped ones included
        ids = sorted({b["id"] for b in got})
        if len(ids) != count:
            raise RuntimeError(f"{did}, but read back {len(ids)} distinct broker containers, not {count}: "
                               f"{', '.join(b['name'] for b in got) or 'none'}")
        return {"message": f"brokers scaled to {count}: read back {count} distinct broker containers "
                           f"({', '.join(sorted(b['name'] for b in got))}), each running, each from "
                           f"{c['image']['ref']}",
                "brokers": [{"name": b["name"], "id": b["id"], "state": b["state"]} for b in got]}
    raise ValueError("op is stop, kill, pause, unpause, start, outage (zookeeper) or scale (broker)")


def base_brokers() -> int:
    """The broker count the lab was brought up with (compose's BROKERS, default 2), from 1 to the
    highest broker number. Raises ValueError when OPS_BROKERS is not such a number."""
    raw = os.environ.get("OPS_BROKERS", "2")
    if not (raw.isascii() and raw.isdigit() and len(raw) <= 2 and 1 <= int(raw) <= COUNT["broker"]):
        raise ValueError(f"OPS_BROKERS is a number from 1 to {COUNT['broker']}, not {raw[:12]!r}")
    return int(raw)


def reset(body: dict, log: list) -> dict:
    """Bring the containers back to the lab's base topology, in three steps, each reported:
    1. restore every active fault (as POST /restore {all}); a failure there stops the reset;
    2. start or unpause each base container (zk1-3, bookie-1..3, broker-1..base) that Docker
       reports exited, created or paused, refusing none silently;
    3. scale brokers to the base count when Docker lists a different number of them.
    Then every base container's state is read back from Docker and reported; the reset is ok only
    when each reads back running. The spare bookie is left as it is (stopping it would take ledger
    copies offline) and its read-back state is reported. Data (ZooKeeper's, the bookies') is kept:
    deleting it is `./crashlab reset`, which also restarts this helper and the lab."""
    if body:
        raise ValueError("reset takes no options")
    base = base_brokers()
    steps = []
    with STATE:
        active = bool(FAULTS)
    if active:
        got = restore({"all": True}, log)  # raises OpsError (with per-fault results) when any failed
        steps.append({"step": "restore faults", "ok": True, "message": got["message"]})
    else:
        steps.append({"step": "restore faults", "ok": True, "message": "no active fault listed"})
    targets = [("zookeeper", n) for n in range(1, 4)] + [("bookie", n) for n in range(1, 4)] + \
              [("broker", n) for n in range(1, base + 1)]
    for what, n in targets:
        name, label = f"{PROJECT}-{what}-{n}", label_of(what, n)
        with target_lock(name):
            st = inspect(name, log)
            verb = {"paused": "unpause", "exited": "start", "created": "start"}.get(st["state"])
            if verb is None:
                continue
            refuse_if_faulted(name, label)
            r = call(log, ["docker", verb, name], timeout=60)
            steps.append({"step": f"{verb} {label}", "ok": r.returncode == 0,
                          "message": f"docker {verb} {name}: exit {r.returncode} (it was {st['state']})"
                                     + (f": {(r.stderr or r.stdout).strip()[-200:]}" if r.returncode else "")})
    brokers = [x for x in project_containers(log) if re.fullmatch(rf"{re.escape(PROJECT)}-broker-\d+", x)]
    if len(brokers) != base:
        got = op({"what": "broker", "op": "scale", "count": base}, log)
        steps.append({"step": f"scale brokers to {base}", "ok": True, "message": got["message"]})
    states = {}
    for what, n in targets + [("bookie", 4)]:
        try:
            states[label_of(what, n)] = inspect(f"{PROJECT}-{what}-{n}", log)["state"]
        except Unreadable as e:
            states[label_of(what, n)] = f"unreadable: {e}"[:200]
    want = [label_of(w, n) for w, n in targets]
    bad = [f"{lb} {states[lb]}" for lb in want if states[lb] != "running"]
    read = ", ".join(f"{lb} {states[lb]}" for lb in want)
    sp = states["bookie-4"]
    spare = f"spare bookie-4 left as it was: {'Docker lists no such container' if sp == 'missing' else 'read back ' + sp}"
    if bad or not all(x["ok"] for x in steps):
        raise OpsError(f"reset incomplete: read back not running: {', '.join(bad) or 'none'}; "
                       f"failed steps: {', '.join(x['step'] for x in steps if not x['ok']) or 'none'}",
                       steps=steps, states=states)
    return {"message": f"reset: {len(steps) - 1} container change(s) after restoring faults; read back running: "
                       f"{read}; {spare}. ZooKeeper's and the bookies' data was kept.",
            "steps": steps, "states": states}


MUTATING = {"/op": op, "/fault": inject, "/reset": reset}  # refused while a barrier is held


class RequestTimeout(Exception):
    """The request was not received in full within REQUEST_DEADLINE_S of the connection being
    accepted, or the connection went quiet for longer than REQUEST_IDLE_S: 408. Raised by the
    read itself (DeadlineReader), so an incomplete request never reaches do_GET or do_POST."""


REQUEST_DEADLINE_S = 15  # seconds from accepting a connection to having its whole request
REQUEST_IDLE_S = 15  # seconds any one read of the request may wait for bytes


class DeadlineReader(io.RawIOBase):
    """A socket's reads bounded by an absolute deadline on ops' monotonic clock: each receive
    waits at most for the time left (and at most idle seconds), and none starts once the
    deadline has passed. Either limit raises RequestTimeout; it never ends the stream, so a
    partly received request is never taken for a complete one. deadline None: only the socket's
    own timeout applies (after the request is in, e.g. while the reply is written)."""

    def __init__(self, sock, idle: float):
        super().__init__()
        self.sock, self.idle, self.deadline, self.limit = sock, idle, None, None

    def readable(self):
        return True

    def arm(self, seconds: float) -> None:
        self.limit, self.deadline = seconds, mono() + seconds

    def disarm(self) -> None:
        self.deadline = None
        with contextlib.suppress(OSError):
            self.sock.settimeout(self.idle)

    def expired(self) -> RequestTimeout:
        return RequestTimeout(f"the request (line, headers and body) was not received in full within "
                              f"{self.limit} s of its connection being accepted")

    def readinto(self, b) -> int:
        if self.deadline is None:
            return self.sock.recv_into(b)
        left = self.deadline - mono()
        if left <= 0:
            raise self.expired()
        self.sock.settimeout(min(left, self.idle))
        try:
            return self.sock.recv_into(b)
        except TimeoutError:
            if mono() >= self.deadline:
                raise self.expired() from None
            raise RequestTimeout(f"no byte of the request arrived for {self.idle:g} s") from None


class Handler(BaseHTTPRequestHandler):
    """Every request line, its headers and its body must arrive within REQUEST_DEADLINE_S of
    the connection being accepted (an absolute deadline on ops' monotonic clock), and no read
    waits more than REQUEST_IDLE_S for bytes. Both are enforced by the reader (DeadlineReader),
    which raises on expiry: a request still incomplete then is answered 408 and closed, and is
    never dispatched. Neither bounds the work a request then does, or the writing of its reply."""

    timeout = REQUEST_IDLE_S  # StreamRequestHandler sets it on the socket

    def setup(self):
        super().setup()
        self.rfile.close()  # the plain reader setup made: reads go through the deadline instead
        self.reader = DeadlineReader(self.connection, self.timeout)
        self.reader.arm(REQUEST_DEADLINE_S)  # from the connection being accepted
        self.rfile = io.BufferedReader(self.reader, 64 * 1024)

    def handle_one_request(self):
        # what send_response needs if the request line itself never arrived in full
        self.command, self.requestline, self.request_version = None, "", self.default_request_version
        try:
            super().handle_one_request()
        except RequestTimeout as e:  # in the request line or headers: nothing was dispatched
            self.close_connection = True
            if self.request_version == "HTTP/0.9":  # no version read yet: answer with a status line
                self.request_version = "HTTP/1.0"
            with contextlib.suppress(OSError):
                self._reply(408, {"error": str(e), "mutated": False})
        finally:
            self.reader.disarm()

    def parse_request(self) -> bool:
        ok = super().parse_request()
        if ok and self.command != "POST":  # a GET has no body: the whole request is in
            self.request_read()
        return ok

    def request_read(self) -> None:
        """The whole request has been read: the read deadline no longer applies."""
        self.reader.disarm()

    def log_message(self, fmt, *args):
        if self.command != "GET":  # the lab reads /faults every second
            print(fmt % args, flush=True)

    def _reply(self, code: int, obj: dict) -> None:
        try:
            data = json.dumps(obj, allow_nan=False).encode()  # strict JSON out, as in
        except (ValueError, TypeError) as e:
            code, data = 500, json.dumps({"error": f"reply not encodable as strict JSON: {e}"[:300]}).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _fail(self, code: int, obj: dict) -> None:
        """An error reply to a POST: with mutated (contract C22), judged from what this request
        ran (see mutated)."""
        self._reply(code, {**obj, "mutated": mutated(getattr(CTX, "mut", None))})

    def do_GET(self):
        url = urlparse(self.path)
        q = parse_qs(url.query)
        commands = q.get("commands") == ["1"]
        CTX.by = f"GET {url.path}"
        if url.path == "/healthz":
            return self._reply(200, {"ok": True, "startup_done": STARTUP["done_at"] is not None,
                                     "incarnation": INCARNATION})
        if url.path == "/faults":  # ?commands=1 includes every command run for each fault
            return self._reply(200, faults_view(commands))
        if url.path == "/journal":  # ?after=N&limit=M
            try:
                after, limit = int((q.get("after") or ["0"])[0]), int((q.get("limit") or ["200"])[0])
            except ValueError:
                return self._reply(400, {"error": "after and limit are integers"})
            return self._reply(200, journal_view(after, max(1, min(limit, JOURNAL_MAX))))
        if url.path in ("/versions", "/audit"):
            try:
                return self._reply(200, versions_view() if url.path == "/versions" else audit_view(commands))
            except (RuntimeError, subprocess.TimeoutExpired, ValueError, OSError, KeyError, TypeError,
                    AttributeError) as e:  # Docker's answer not as expected: an error, never a dropped reply
                return self._reply(502, {"error": f"{type(e).__name__}: {e}"[:400], "read_at": time.time()})
        self._reply(404, {"error": "not found"})

    def do_POST(self):
        CTX.by = f"POST {self.path}"
        track_request()
        try:
            self.post()
        finally:
            CTX.mut = None

    def framing_error(self) -> str:
        """Why this request's body framing is not exactly one plain Content-Length (or none), or
        "". Checked before anything is dispatched (audit round 15 finding 14): ops reads only a
        Content-Length body, so a chunked body used to be read as no body at all, and `{}` is a
        valid /reset. Refused: any Transfer-Encoding header, even an empty one; more than one
        Content-Length, even equal ones; a Content-Length that is not 0 to MAX_BODY in plain
        digits; and a header line the parser could not read (whitespace before the colon, say:
        the stdlib then stops reading headers, so a Content-Length or Transfer-Encoding after it
        would be silently dropped)."""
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

    def post(self):
        why = self.framing_error()
        if why:  # nothing dispatched, and the body is not read: it must not be taken as the next request
            self.close_connection = True
            self.request_read()
            return self._fail(400, {"error": why})
        handler = {**MUTATING, "/restore": restore, "/barrier": barrier, "/unresolved/ack": acknowledge}.get(self.path)
        if not handler:
            self.close_connection = True  # its body is not read
            self.request_read()
            return self._fail(404, {"error": "not found"})
        log: list = []
        try:
            body = self.body()
            if handler is barrier:  # waits for a running operation to finish, so not under LOCK here
                return self._reply(200, barrier(body))
            if handler is acknowledge:  # changes no container: neither LOCK nor a barrier applies
                return self._reply(200, acknowledge(body, log))
        except RequestTimeout as e:
            self.close_connection = True
            return self._fail(408, {"error": str(e), "commands": log})
        except (ValueError, TypeError, OverflowError) as e:
            return self._fail(400, {"error": str(e)[:400], "commands": log})
        except BarrierLost as e:
            return self._fail(409, {"error": str(e), **e.extra})
        except RuntimeError as e:
            return self._fail(409, {"error": str(e), "commands": log})
        if not LOCK.acquire(blocking=False):
            return self._fail(409, {"error": "another operation is running"})
        try:
            why = blocked() if self.path in MUTATING else ""
            if why:
                return self._fail(409, {"error": f"refused while a barrier is held ({why})", "commands": log,
                                        "barrier": faults_view()["barrier"]})
            with mutating():
                return self._reply(200, {**handler(body, log), "commands": log})
        except (ValueError, TypeError) as e:
            return self._fail(400, {"error": str(e), "commands": log})
        except Conflict as e:  # nothing was done
            return self._fail(409, {"error": str(e), "commands": log})
        except OpsError as e:
            return self._fail(502, {"error": str(e), **e.extra, "commands": log})
        except (RuntimeError, subprocess.TimeoutExpired) as e:
            return self._fail(502, {"error": str(e), "commands": log})
        except OverflowError as e:  # a number no check caught: still a bad request, answered
            return self._fail(400, {"error": f"number out of range: {e}"[:400], "commands": log})
        except Exception as e:  # noqa: BLE001 - answered, never a dropped connection
            return self._fail(500, {"error": f"{type(e).__name__}: {e}"[:400], "commands": log})
        finally:
            LOCK.release()

    def body(self) -> dict:
        """The request body, decoded strictly (loads_strict, nested at most MAX_DEPTH deep): a
        JSON object of at most MAX_BODY bytes, received in full by the read deadline. Raises
        ValueError, or RequestTimeout. The framing was checked first (framing_error); checked again
        here so no caller reads a body framing_error would refuse."""
        why = self.framing_error()
        if why:
            self.close_connection = True
            self.request_read()
            raise ValueError(why)
        want = int(self.headers.get("Content-Length") or "0")
        try:  # RequestTimeout from the reader when the deadline or the idle limit passes first
            raw = self.rfile.read(want) if want else b""
        except OSError as e:  # the connection failed
            raise RequestTimeout(f"the request body was not received: {type(e).__name__}: {e}"[:300]) from None
        finally:
            self.request_read()
        if len(raw) < want:  # the client ended the stream (the reader never ends it on a timeout)
            self.close_connection = True
            raise ValueError(f"the body ended after {len(raw)} of the {want} bytes its Content-Length gives")
        body = loads_strict(raw or b"{}", max_depth=MAX_DEPTH)
        if not isinstance(body, dict):
            raise ValueError("the body is a JSON object")
        return body


def main() -> None:
    """Load the faults and start their timers, the watchdog, the read-backs and the HTTP service
    first; then check for leftovers, so an earlier run's expired faults are reverted and shown
    while that check runs."""
    start()
    threading.Thread(target=watchdog, daemon=True, name="watchdog").start()
    threading.Thread(target=checker, daemon=True, name="checker").start()
    server = ThreadingHTTPServer(("0.0.0.0", 8099), Handler)
    threading.Thread(target=finish_startup, daemon=True, name="leftovers").start()
    server.serve_forever()


if __name__ == "__main__":
    main()
