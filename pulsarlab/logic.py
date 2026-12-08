"""Pure logic of the lab: naming, hashing, ownership states, ledger ensembles.

Nothing here imports pulsar or touches the network, so it can be unit tested anywhere.
"""

import calendar
import ipaddress
import itertools
import json
import math
import os
import re
import secrets
import socket
import time

# ---- node names ------------------------------------------------------------


def host_of(addr: str) -> str:
    """'pulsar://10.0.0.7:6650', '10.0.0.7:8080' or 'broker-0.x.svc:8080' -> the host part."""
    hostport = addr.split("//")[-1].split("/")[0]
    return hostport.rsplit(":", 1)[0] if ":" in hostport else hostport


def is_ip(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        return False


PROJECT = os.environ.get("LAB_PROJECT", "pulsar-crashlab")  # the compose project name


def short_name(dns_name: str, project: str = PROJECT) -> str:
    """A DNS name -> a short stable node name.

    Compose container names:  pulsar-crashlab-broker-2(.pulsar-crashlab_default) -> broker-2
    Single-replica services keep their bare name: pulsar-crashlab-proxy-1 -> proxy.
    """
    label = dns_name.split(".")[0]
    if label.startswith(f"{project}-"):
        label = label.removeprefix(f"{project}-")
        if label.startswith(("proxy", "zookeeper")):
            label = label.removesuffix("-1")
        return label
    return label.removeprefix("pulsar-")


class Names:
    """Address -> short node name, from current evidence only.

    Broker and bookie ids are DNS names on Kubernetes and IPs on compose; client library log
    lines always carry IPs. A DNS name gives its node name directly. An IP's name is evidence
    with a time (monotonic): forward resolution of the known DNS ids or reverse DNS of the known
    IP ids (refresh), or reverse DNS on use. Evidence younger than ttl is used as is; older
    evidence is resolved again. A newer binding replaces every older one for the same IP or the
    same name, so an IP reused by another container never keeps its old name. Two names for one
    IP in the same pass are ambiguous: the raw IP is shown. When no current record exists (a
    stopped compose container loses its DNS record) the last name is kept for at most `keep`
    seconds, marked "last known", then the raw IP is shown. lookup() says which and when.

    Only the latest attempt counts as current: a binding is current only while no later attempt to
    resolve the same IP failed. resolved() says whether an address resolved, on its latest attempt,
    to a compose container of a given role (a DNS fact only: docker_identity binds it to a container).

    Labels keep their provenance: a name that is only last known is labelled "<name> (last known)"
    (label()), never as if it were current; base_name() gives the name it qualifies.
    """

    def __init__(self, forward=socket.gethostbyname, reverse=lambda ip: socket.gethostbyaddr(ip)[0],
                 clock=time.monotonic, ttl=15.0, keep=120.0):
        self.forward, self.reverse, self.clock, self.ttl, self.keep = forward, reverse, clock, ttl, keep
        # ip -> {"name" (None: ambiguous), "dns" (the DNS name it came from), "at", "via", "names"}
        self.by_ip: dict[str, dict] = {}
        self.miss: dict[str, tuple[float, str]] = {}  # ip -> (when reverse DNS last failed, why)
        self.fwd: dict[str, dict] = {}  # DNS id -> its latest forward resolution {"at", "ip" (None: failed), "error"}

    def _bind(self, ip: str, name: str, via: str, now: float, dns: str | None = None):
        for other in [o for o, b in self.by_ip.items() if o != ip and b.get("name") == name]:
            del self.by_ip[other]  # the name is at another address now
        self.by_ip[ip] = {"name": name, "dns": dns, "at": now, "via": via, "names": [name]}
        self.miss.pop(ip, None)

    def refresh(self, ids):
        """Resolve known node ids (host:port) now: DNS ids forward, IP ids by reverse DNS."""
        now, seen = self.clock(), {}
        for i in ids:
            host = host_of(i)
            try:
                if is_ip(host):
                    dns = self.reverse(host)
                    ip = host
                else:
                    dns, ip = host, self.forward(host)
                    self.fwd[host] = {"at": now, "ip": ip, "error": None}
            except OSError as e:
                if is_ip(host):
                    self.miss[host] = (now, f"reverse DNS: {e}")
                else:
                    self.fwd[host] = {"at": now, "ip": None, "error": f"forward DNS: {e}"}
                continue
            seen.setdefault(ip, {})[short_name(dns)] = dns
        for ip, names in seen.items():
            if len(names) == 1:
                (name, dns), = names.items()
                self._bind(ip, name, "refresh", now, dns)
            else:
                self.by_ip[ip] = {"name": None, "dns": None, "at": now, "via": "ambiguous", "names": sorted(names)}

    def _current(self, ip: str, b: dict | None, now: float) -> bool:
        """A binding is current while younger than ttl and no later attempt for its IP failed."""
        miss = self.miss.get(ip)
        return b is not None and 0 <= now - b["at"] < self.ttl and (miss is None or miss[0] <= b["at"])

    def lookup(self, addr: str) -> dict:
        """{"name", "addr" (as given), "via", "dns", "age_s", "error"}. name is the raw host when no
        current, unambiguous evidence names it; dns is the DNS name a current name came from."""
        host = host_of(addr)
        if not is_ip(host):
            return {"name": short_name(host), "addr": addr, "via": "dns name", "dns": host, "age_s": None, "error": None}
        now = self.clock()
        b = self.by_ip.get(host)
        fresh = self._current(host, b, now)
        if fresh and b["name"] is None:
            return {"name": host, "addr": addr, "via": "ambiguous", "dns": None, "age_s": now - b["at"],
                    "error": f"{host} resolved to {', '.join(b['names'])} at once"}
        if fresh:
            return {"name": b["name"], "addr": addr, "via": b["via"], "dns": b.get("dns"), "age_s": now - b["at"],
                    "error": None}
        miss = self.miss.get(host)
        if miss is None or not 0 <= now - miss[0] < self.ttl:  # failures are retried once per ttl
            try:
                dns = self.reverse(host)
                self._bind(host, short_name(dns), "reverse dns", now, dns)
                return {"name": self.by_ip[host]["name"], "addr": addr, "via": "reverse dns", "dns": dns, "age_s": 0.0,
                        "error": None}
            except OSError as e:
                miss = self.miss[host] = (now, f"reverse DNS: {e}")
        if b is not None and b["name"] is not None and 0 <= now - b["at"] <= self.keep:
            return {"name": b["name"], "addr": addr, "via": "last known", "dns": None, "age_s": now - b["at"],
                    "error": f"no current record ({miss[1]})"}
        self.by_ip.pop(host, None)
        return {"name": host, "addr": addr, "via": "address", "dns": None, "age_s": None, "error": miss[1]}

    def resolved(self, addr: str, role: str, project: str = PROJECT) -> dict:
        """{"resolved": bool, "dns", "ip", "why"}: whether addr resolved, on its latest attempt, to a
        compose container named <project>-<role>-N or <project>-<role>-N-1, or (forward, a DNS id) to the
        bare compose service name <role>-N, a DNS alias of that container. An IP needs a current,
        unambiguous record; a DNS id needs its latest forward resolution to have succeeded. A
        last-known name, a raw address, an ambiguous IP or any other name is not resolved. ip: the
        address the node advertises (an IP id's own host; a DNS id's latest forward resolution),
        None when unknown. A DNS fact only: docker_identity binds it to an inspected container."""
        pattern = re.compile(rf"^(?:{re.escape(project)}-)?{re.escape(role)}-\d+(?:-1)?$")  # container name, or the bare
        # service name <role>-N (a compose DNS alias of that container; docker_identity binds its IP to it)
        host = host_of(addr)
        if is_ip(host):
            got = self.lookup(addr)
            ip = host
            dns = got["dns"] if got["via"] in ("refresh", "reverse dns") else None
            why = got["error"] or ("" if dns else f"named via {got['via']}")
        else:
            f = self.fwd.get(host)
            ip = f["ip"] if f is not None else None
            dns = host if ip is not None else None
            why = "never resolved forward" if f is None else (f["error"] or "")
        if dns is None:
            return {"resolved": False, "dns": None, "ip": ip, "why": why or "no current DNS record"}
        if not pattern.match(dns.split(".")[0]):
            return {"resolved": False, "dns": dns, "ip": ip, "why": f"{dns} is not a {project}-{role}-N container"}
        return {"resolved": True, "dns": dns, "ip": ip, "why": ""}

    @staticmethod
    def label(got: dict) -> str:
        """A lookup() as a label: a current name as is, a last-known one marked last known."""
        return f"{got['name']}{LAST_KNOWN}" if got["via"] == "last known" else got["name"]

    def __call__(self, addr: str) -> str:
        return self.label(self.lookup(addr))

    def label_all(self, addrs) -> dict:
        """addr -> name for a set of node ids, unique: ids that would share a name keep their raw
        host instead, so two nodes are never merged under one name."""
        names = {a: self(a) for a in addrs}
        dup = {n for n in names.values() if list(names.values()).count(n) > 1}
        return {a: host_of(a) if n in dup else n for a, n in names.items()}


LAST_KNOWN = " (last known)"  # the suffix of a label whose name is not current evidence


def base_name(label):
    """The node name a label qualifies: "broker-2 (last known)" -> "broker-2". None stays None."""
    return label.removesuffix(LAST_KNOWN) if isinstance(label, str) else label


def docker_identity(dns: str | None, ip: str | None, containers: list | None, age_s: float | None,
                    max_age: float, role: str, project: str = PROJECT) -> dict:
    """Whether a node's address is the inspected Docker container its DNS name says (contract C9).

    dns:        the DNS name its address resolved to (Names.resolved), None if it did not
    ip:         the IP the node advertises
    containers: the containers of the latest successful read of the ops helper's /versions,
                each {"name", "status", "ips", "id", "inspect_age_s"}; None when there has been none
    age_s:      how long ago the lab received that reply, on the lab's monotonic clock

    -> {"resolved", "container", "container_id", "inspect_age_s", "why"}. Resolved only when the
    list has exactly one container <project>-<role>-N (or -N-1, N from the DNS name, which is that
    container name or the bare compose service name <role>-N), inspected no
    more than max_age ago, running, whose inspected IPv4 addresses include ip. The inspection's age
    (contract C20) is the helper's own monotonic age of that inspect when it built the reply
    (inspect_age_s) plus age_s: a reply received now can carry an old inspection, and one without
    inspect_age_s is of unknown age, never fresh."""
    out = {"resolved": False, "container": None, "container_id": None, "inspect_age_s": None, "why": ""}
    m = re.match(rf"^(?:{re.escape(project)}-)?{re.escape(role)}-(\d+)(?:-1)?$", (dns or "").split(".")[0])
    if not m:
        return {**out, "why": f"its address did not resolve to a {project}-{role}-N name"}
    if containers is None:
        return {**out, "why": "no successful read of the ops helper's container list (/versions)"}
    if not finite(age_s) or age_s < 0:
        return {**out, "why": "the ops helper's container list was received at an unknown time"}
    want = {f"{project}-{role}-{m.group(1)}", f"{project}-{role}-{m.group(1)}-1"}
    found = [c for c in containers if isinstance(c, dict) and c.get("name") in want]
    if len(found) != 1:
        return {**out, "why": (f"the ops helper lists no container {' or '.join(sorted(want))}" if not found
                               else f"the ops helper lists {len(found)} containers named {' or '.join(sorted(want))}")}
    c = found[0]
    out["container"] = c["name"]
    insp = c.get("inspect_age_s")
    if not finite(insp) or insp < 0:
        return {**out, "why": f"{c['name']}: the ops helper did not say how old its inspection is"}
    age = out["inspect_age_s"] = insp + age_s
    if age > max_age:
        return {**out, "why": f"{c['name']} was inspected {age:.0f}s ago (limit {max_age:g}s)"}
    if not isinstance(c.get("id"), str) or not c["id"]:
        return {**out, "why": f"{c['name']}: the ops helper gave no container id"}
    out["container_id"] = c["id"]
    if c.get("status") != "running":
        return {**out, "why": f"{c['name']} is {c.get('status')!r}, not running, in the ops helper's container list"}
    ips = c.get("ips")
    if not isinstance(ips, list) or not all(isinstance(x, str) for x in ips):
        return {**out, "why": f"{c['name']}: the ops helper gave no list of its IP addresses"}
    if ip is None or ip not in ips:
        return {**out, "why": (f"its advertised address {ip or 'unknown'} is not one of {c['name']}'s inspected "
                               f"addresses {ips}")}
    return {**out, "resolved": True}


# ---- Key_Shared sticky key hash ---------------------------------------------
# Pulsar 4.0 (StickyKeyConsumerSelectorUtils + ConsistentHashingStickyKeyConsumerSelector):
# range is 1..65535 inclusive, hash = (murmur3_32(key) & 0x7fffffff) % 65535 + 1.
# Mirrors keyHash() in static/lab.html; tests check the two agree.

HASH_RANGE = (1, 65535)


def murmur3_32(data: bytes, seed: int = 0) -> int:
    def rotl(x, r):
        return ((x << r) | (x >> (32 - r))) & 0xFFFFFFFF

    c1, c2, h, n = 0xCC9E2D51, 0x1B873593, seed, len(data)
    for i in range(0, n - n % 4, 4):
        k = int.from_bytes(data[i:i + 4], "little")
        k = rotl((k * c1) & 0xFFFFFFFF, 15) * c2 & 0xFFFFFFFF
        h = (rotl(h ^ k, 13) * 5 + 0xE6546B64) & 0xFFFFFFFF
    tail, k = data[n - n % 4:], 0
    for i, b in enumerate(tail):
        k ^= b << (8 * i)
    if tail:
        h ^= rotl((k * c1) & 0xFFFFFFFF, 15) * c2 & 0xFFFFFFFF
    h ^= n
    h ^= h >> 16
    h = (h * 0x85EBCA6B) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * 0xC2B2AE35) & 0xFFFFFFFF
    h ^= h >> 16
    return h


def key_hash(key: str) -> int:
    lo, hi = HASH_RANGE
    return (murmur3_32(key.encode()) & 0x7FFFFFFF) % (hi - lo + 1) + lo


# ---- producer identity ------------------------------------------------------


class Incarnations:
    """Unique id per producer incarnation.

    A producer app named producer-1 can be stopped and started again (resize, restart).
    Each start is a new incarnation whose sequence restarts at 1, so dedup and ordering
    are scored per incarnation id, never per app name.
    """

    def __init__(self, boot: int | str | None = None):
        # Random per process: two lab starts in the same second never share ids (a wall-clock
        # second did). Durable messages of an earlier process therefore never match this one's.
        self.boot = secrets.token_hex(6) if boot is None else boot
        self.counter = itertools.count(1)

    def new(self, app_name: str) -> str:
        return f"{self.boot}.{next(self.counter)}-{app_name}"


# ---- replies: validated before anything empty is taken as measured --------------
# A successful HTTP reply that is null, the wrong type, or missing a field is an error, never an
# empty answer ("owns nothing", "no brokers"). Numbers must be finite.


def finite(v) -> bool:
    """A number usable as one: an int or float (never a bool) that is a finite float. Total: an int
    too large for a float is not finite, and never raises."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return False
    try:
        return math.isfinite(v)
    except OverflowError:  # an int beyond the float range
        return False


def _finite_float(text: str) -> float:
    v = float(text)
    if not math.isfinite(v):  # 1e999 is valid JSON, and Python reads it as infinity
        raise ValueError(f"number {text[:40]} in JSON is out of range")
    return v


def loads_strict(raw, **kw):
    """JSON with NaN, Infinity and numbers that overflow to infinity (1e999) refused; Python's
    json accepts all three by default. Every inbound reply is read with this (kw: more json.loads
    options, such as object_pairs_hook)."""
    def refuse(const):
        raise ValueError(f"non-finite number {const} in JSON")
    return json.loads(raw, parse_constant=refuse, parse_float=_finite_float, **kw)


def json_depth(raw: bytes) -> int:
    """How deeply raw's arrays and objects nest, counting only brackets outside strings: checked
    before decoding, so a deep body is refused without recursing into it."""
    depth = deepest = 0
    in_str = esc = False
    for ch in raw:
        if in_str:
            if esc:
                esc = False
            elif ch == 0x5C:  # backslash
                esc = True
            elif ch == 0x22:  # quote
                in_str = False
        elif ch == 0x22:
            in_str = True
        elif ch in (0x5B, 0x7B):  # [ {
            depth += 1
            deepest = max(deepest, depth)
        elif ch in (0x5D, 0x7D):
            depth -= 1
    return deepest


def _unique(pairs: list) -> dict:
    keys = [k for k, _ in pairs]
    dup = sorted({k for k in keys if keys.count(k) > 1})
    if dup:
        raise ValueError(f"duplicate keys {dup[:5]}")
    return dict(pairs)


def loads_object(raw: bytes, max_depth: int = 16) -> dict:
    """A request body as the lab accepts it: strict JSON (loads_strict) that is an object, nested
    at most max_depth deep, without duplicate keys; an empty body is {}. Raises ValueError, never
    RecursionError."""
    if not raw.strip():
        return {}
    if json_depth(raw) > max_depth:
        raise ValueError(f"the body nests deeper than {max_depth} levels")
    try:
        got = loads_strict(raw, object_pairs_hook=_unique)
    except RecursionError:
        raise ValueError(f"the body nests deeper than {max_depth} levels") from None
    if not isinstance(got, dict):
        raise ValueError(f"the body is a JSON object, not {type(got).__name__}")
    return got


def finite_or_none(v, what: str, errors: list):
    """v if it is a finite number (never a bool), None if absent; anything else is None with an
    error appended to errors: a broker's field of the wrong type is unknown, not a value."""
    if v is None or finite(v):
        return v
    errors.append(f"{what} is {str(v)[:40]!r}, not a number")
    return None


def broker_list(got) -> list:
    """admin/v2/brokers/<cluster> -> broker ids."""
    if not isinstance(got, list) or not all(isinstance(b, str) and b for b in got):
        raise ValueError(f"broker list is not a list of ids: {str(got)[:80]}")
    return sorted(got)


_BOUND = re.compile(r"^0x[0-9a-fA-F]{1,8}$")


def bundle_ranges(got) -> list:
    """admin/v2/namespaces/<ns>/bundles -> ["0x00000000_0x10000000", ...]. The boundaries must be
    32-bit hex, strictly ascending, from 0x00000000 to 0xffffffff (bundles cover the whole hash
    range): anything else is an error, never a topology."""
    bounds = got.get("boundaries") if isinstance(got, dict) else None
    if not isinstance(bounds, list) or len(bounds) < 2 or not all(isinstance(b, str) for b in bounds):
        raise ValueError(f"bundles reply has no boundaries list: {str(got)[:80]}")
    bad = [b for b in bounds if not _BOUND.match(b)]
    if bad:
        raise ValueError(f"bundles reply: boundaries {bad[:3]} are not 32-bit hex")
    vals = [int(b, 16) for b in bounds]
    if any(a >= b for a, b in zip(vals, vals[1:])):
        raise ValueError(f"bundles reply: boundaries are not strictly ascending: {bounds[:6]}")
    if vals[0] != 0 or vals[-1] != 0xFFFFFFFF:
        raise ValueError(f"bundles reply: boundaries {bounds[0]}..{bounds[-1]} do not cover the whole hash range")
    n = got.get("numBundles")
    if n is not None and (type(n) is not int or n != len(bounds) - 1):
        raise ValueError(f"bundles reply: numBundles {n!r} but {len(bounds) - 1} ranges")
    return [f"{a}_{b}" for a, b in zip(bounds, bounds[1:])]


def partition_count(got) -> int:
    """admin/v2/persistent/<topic>/partitions -> the partition count."""
    n = got.get("partitions") if isinstance(got, dict) else None
    if not isinstance(n, int) or isinstance(n, bool) or n < 0:
        raise ValueError(f"partitions is {n!r}")
    return n


def owned_namespaces(got, ns: str) -> set:
    """brokers/<cluster>/<broker>/ownedNamespaces -> the bundles of ns this broker reports owning
    and active. Every entry of ns must say is_active."""
    if not isinstance(got, dict):
        raise ValueError(f"ownedNamespaces reply is {type(got).__name__}, not an object")
    out = set()
    for k, v in got.items():
        if not isinstance(k, str) or not k.startswith(ns + "/"):
            continue
        if not isinstance(v, dict) or not isinstance(v.get("is_active"), bool):
            raise ValueError(f"ownedNamespaces: {k} has no is_active flag")
        if v["is_active"]:
            out.add(k.removeprefix(ns + "/"))
    return out


def bookie_list(got) -> list:
    """A bookie's /api/v1/bookie/list_bookies -> bookie ids. The reply is an object keyed by bookie
    id ({"bookie-1:3181": hostname or null})."""
    if not isinstance(got, dict) or not all(isinstance(k, str) and k for k in got):
        raise ValueError(f"list_bookies reply is not an object keyed by bookie id: {str(got)[:80]}")
    return sorted(got)


def ledger_ids(got) -> list:
    """A bookie's /api/v1/ledger/list/ -> ledger ids, ascending."""
    if not isinstance(got, dict) or not all(isinstance(k, str) and k.isdigit() for k in got):
        raise ValueError(f"ledger list is not an object keyed by ledger id: {str(got)[:80]}")
    return sorted(int(k) for k in got)


# ---- ownership --------------------------------------------------------------
# A partition belongs to a bundle (hash range of the namespace); brokers own bundles.
# The observer never asks "who owns this topic" (an HTTP lookup of an unowned bundle makes
# the cluster assign it). It asks every registered broker what it owns
# (brokers/<cluster>/<broker>/ownedNamespaces) and combines the answers.

OWNED, SILENT, UNOWNED, UNKNOWN, CONFLICT = "owned", "silent", "unowned", "unknown", "conflict"
UNLOCKED = "unlocked"  # a broker claims the bundle, but ZooKeeper's ownership lock is not its session's


def bundle_states(ranges, registered, owned, prev=None):
    """State of each bundle.

    ranges:     bundle ranges, e.g. ["0x00000000_0x10000000", ...]
    registered: broker names in brokers/<cluster> (ZooKeeper session alive), or None if that
                list could not be read
    owned:      broker name -> set of ranges it reported owning, or None if it did not answer
    prev:       the previous result, to remember who last held a bundle

    -> {range: {"state", "owner", "last_owner", "holders"}} where state is
       owned    exactly one answering broker reports owning it
       conflict more than one answering broker reports owning it: every one is in holders,
                none is the owner, and nothing may conclude a single owner from it
       silent   its last known owner is registered but stopped answering. It was last seen
                there; whether it still holds it is not readable
       unowned  every registered broker answered and none owns it
       unknown  we could not ask (broker list unreadable, or a silent broker might hold it)
    holders: the answering brokers that report owning it, sorted.
    """
    prev = prev or {}
    out = {}
    silent = [] if registered is None else [b for b in registered if owned.get(b) is None]
    now_label = {base_name(b): b for b in registered or ()}  # a label can gain or lose "(last known)"
    for r in ranges:
        last = (prev.get(r) or {}).get("last_owner")
        last = now_label.get(base_name(last), last)
        if registered is None:
            out[r] = {"state": UNKNOWN, "owner": None, "last_owner": last, "holders": []}
            continue
        holders = sorted(b for b in registered if owned.get(b) is not None and r in owned[b])
        if len(holders) > 1:
            out[r] = {"state": CONFLICT, "owner": None, "last_owner": last, "holders": holders}
        elif holders:
            out[r] = {"state": OWNED, "owner": holders[0], "last_owner": holders[0], "holders": holders}
        elif last in silent:
            out[r] = {"state": SILENT, "owner": last, "last_owner": last, "holders": []}
        elif not silent:
            out[r] = {"state": UNOWNED, "owner": None, "last_owner": last, "holders": []}
        else:
            out[r] = {"state": UNKNOWN, "owner": None, "last_owner": last, "holders": []}
    return out


def partition_state(bundle, states, last_owner=None):
    """A partition takes its bundle's state; with no known bundle it is unknown."""
    s = states.get(bundle) if bundle else None
    if not s:
        return {"state": UNKNOWN, "owner": None, "last_owner": last_owner, "holders": []}
    return {**s, "last_owner": s["last_owner"] or last_owner}


def owner_events(prev_parts, cur_parts):
    """Event messages for observed ownership changes between two observer samples.

    A failed request is never reported as a move: unknown is skipped, and a change is only
    reported when an owner was actually observed on both sides. Conflicting reports are
    reported as such, never as an owner.
    """
    old = {p["n"]: p for p in prev_parts}
    msgs = []
    for p in cur_parts:
        o = old.get(p["n"])
        if o is None:
            continue
        before, now = o.get("last_owner"), p.get("owner")
        if base_name(before) == base_name(now):  # the same node, its label's provenance changed
            before = now
        if p["state"] == CONFLICT and (o["state"] != CONFLICT or o.get("holders") != p.get("holders")):
            msgs.append(f"partition {p['n']}: conflicting ownership reports: {', '.join(p['holders'])} each "
                        "report owning its bundle")
        elif p["state"] == OWNED and before and now != before:
            gap = {UNOWNED: " (unowned in between)", UNKNOWN: " (seen after a gap in observation)",
                   CONFLICT: " (after conflicting reports)"}.get(o["state"], "")
            msgs.append(f"partition {p['n']}: observed owner change {before} -> {now}{gap}")
        elif p["state"] == OWNED and not before and o["state"] == UNOWNED:
            msgs.append(f"partition {p['n']}: observed owned by {now}")
        elif p["state"] == UNOWNED and o["state"] != UNOWNED:
            msgs.append(f"partition {p['n']}: observed unowned (no broker has its bundle loaded"
                        f"{'; last owner ' + before if before else ''})")
    return msgs


# ---- ledgers ----------------------------------------------------------------


def ensemble_for_entry(all_ensembles: dict, entry_id: int):
    """The ensemble a ledger's metadata assigns to entry_id, in ensemble order (the order is
    what places entries: see write_set). This is placement, not a record of which bookies
    stored the entry.

    allEnsembles maps the first entry id written to each ensemble -> that ensemble. The
    entry's ensemble is the one with the largest first entry <= entry_id.
    """
    starts = sorted(int(k) for k in all_ensembles if int(k) <= entry_id)
    if not starts:
        return None
    ens = all_ensembles.get(str(starts[-1]), all_ensembles.get(starts[-1]))
    return [x["id"] if isinstance(x, dict) else x for x in ens]


def write_set(ensemble: list, entry_id: int, write_quorum: int) -> list | None:
    """The bookies an entry is sent to: Qw consecutive members of its ensemble starting at
    entry_id mod E (BookKeeper's RoundRobinDistributionSchedule, the only schedule in 4.17).
    When E > Qw not every ensemble member gets the entry. None if E or Qw is unknown or
    inconsistent. Which of them acknowledged or stored it is not recorded anywhere readable."""
    e = len(ensemble or [])
    if not e or not isinstance(write_quorum, int) or not 0 < write_quorum <= e or entry_id is None or entry_id < 0:
        return None
    return [ensemble[(entry_id + i) % e] for i in range(write_quorum)]


# ---- misc -------------------------------------------------------------------


def shown(v: float, ndigits: int = 1) -> float:
    """v rounded to ndigits decimals for display, except that a nonzero value never becomes 0: one
    that would is kept to 2 significant digits instead (0.04 stays 0.04, not 0.0)."""
    r = round(v, ndigits)
    return float(f"{v:.2g}") if r == 0 and v != 0 else r


def sig(v: float, digits: int = 6) -> float:
    """v to `digits` significant digits: a display precision that keeps every nonzero value nonzero."""
    return float(f"{v:.{digits}g}")


def pct(values, p):
    if not values:
        return None
    s = sorted(values)
    return shown(s[min(len(s) - 1, int(len(s) * p))], 1)


def rate_of(count, elapsed: float) -> float:
    """count / elapsed to 6 significant digits: a display precision that never turns a nonzero
    count into a zero rate (one error over a 201 s tick is 0.004975/s, not 0.0). Totals are never
    rebuilt from it: the exact integer count travels beside it (contract C13)."""
    return sig(count / max(elapsed, 1e-3))


def per_second(delta: dict, elapsed: float) -> dict:
    """Counter deltas -> rates, dividing by the time that actually passed (rate_of)."""
    return {k: rate_of(v, elapsed) for k, v in delta.items()}


def lite(frame):
    """A history frame without Key_Shared hash ranges and ledger chains (large). Marked so the UI
    says so."""
    parts = [{**p, "subs": None if p.get("subs") is None else
              [{**c, "ranges": None if c.get("ranges") is None else []} for c in p["subs"]]}
             for p in frame["cluster"].get("partitions") or []]
    cluster = {**frame["cluster"], "partitions": parts}
    if (cluster.get("internals") or {}).get("ledgers") is not None:
        cluster["internals"] = {**cluster["internals"], "ledgers": None, "ledgers_dropped": True}
    return {**frame, "ranges_dropped": True, "cluster": cluster}


# ---- ZooKeeper four-letter words ---------------------------------------------

_ZK_EXPIRE = re.compile(r"^\d+ expire at (.+):$")
_ZK_DATE = re.compile(r"^(\w{3} \w{3} +\d{1,2} \d{2}:\d{2}:\d{2}) (\S+) (\d{4})$")
_ZK_TZ = re.compile(r"^(?:GMT|UTC)(?:([+-])(\d{1,2}):?(\d{2}))?$")
ZK_NOT_SERVING = "This ZooKeeper instance is not currently serving requests"
ZK_ROLES = ("leader", "follower", "observer", "standalone")  # the server_state values of a serving member


class ZkReplyError(ValueError):
    """A four-letter-word reply that is not the command's output: a whitelist denial, a
    truncated reply, or anything else. Never read as an empty result."""


def _zk_check(text: str, cmd: str):
    if "not in the whitelist" in text or "not executed" in text:
        raise ZkReplyError(f"{cmd}: denied: {text.strip()[:120]!r}")


def zk_not_serving(text: str) -> bool:
    """The member's own answer that it is up but not serving requests (no quorum)."""
    return text.strip() == ZK_NOT_SERVING


def parse_mntr(text: str) -> dict:
    """`mntr` output -> {key: value}, numbers as floats; prometheus-style quantile lines skipped.
    {} for the member's not-serving reply; raises ZkReplyError on anything else without a
    zk_server_state, or with one that is not a serving role (ZK_ROLES): an unknown role is
    unreadable, never "not serving"."""
    _zk_check(text, "mntr")
    if zk_not_serving(text):
        return {}
    out = {}
    for line in text.splitlines():
        k, _, v = line.partition("\t")
        if not k.startswith("zk_") or "{" in k:
            continue
        try:
            num = float(v)
        except ValueError:
            num = None
        val = num if num is not None and math.isfinite(num) else v.strip()  # NaN stays text: not a number
        key = k[3:]
        if key in out and out[key] != val:  # a conflicting duplicate: neither is the value (text, not a number)
            val = f"conflicting duplicates: {str(out[key])[:20]!r}, {str(val)[:20]!r}"
        out[key] = val
    if "server_state" not in out:
        raise ZkReplyError(f"mntr: no zk_server_state in reply {text.strip()[:80]!r}")
    if out["server_state"] not in ZK_ROLES:
        raise ZkReplyError(f"mntr: unrecognized zk_server_state {str(out['server_state'])[:40]!r}")
    return out


def zk_date(text: str) -> float | None:
    """A Java Date.toString() as ZooKeeper prints it, 'Mon Dec 07 09:24:34 GMT 2026', -> epoch
    seconds. The zone is read, not assumed: GMT/UTC with an optional offset (GMT+05:30) are
    exact; any other abbreviation (CET, EST, ...) is ambiguous, so the time is None."""
    m = _ZK_DATE.match(text.strip())
    tz = _ZK_TZ.match(m.group(2)) if m else None
    if not tz:
        return None
    try:
        t = calendar.timegm(time.strptime(f"{m.group(1)} {m.group(3)}", "%a %b %d %H:%M:%S %Y"))
    except ValueError:
        return None
    sign, hh, mm = tz.groups()
    offset = 0 if not sign else (1 if sign == "+" else -1) * (int(hh) * 3600 + int(mm) * 60)
    return float(t - offset)


def parse_zk_dump(text: str) -> dict:
    """`dump` output -> {session_id: {"expire": epoch or None, "expire_error": None | why,
    "paths": [...], "connected": bool}}.

    The session tracker groups sessions by the tick they expire at; a connected client keeps
    pushing its session into a later group, a disconnected one stays put until it is expired.
    Ephemeral nodes are listed per session; the connections dump says which sessions still have
    a live TCP connection. The leader prints all three sections; a reply missing any of them is
    denied or truncated and raises ZkReplyError instead of reading as "no sessions". expire is the
    server's clock. "connected" is True for a session with a listed connection, False when every
    stated connection is listed and none is its, and None (unknown) when fewer are listed than
    stated (which happens; why is not established).

    Each section states its own size ("Session Sets (a)/(sessions):", "Sessions with Ephemerals
    (n):", "Connections Sets (a)/(connections):"). The sessions and ephemerals listings must match
    their sizes, so headings without their bodies, or a cut listing, are an error and never "no
    sessions"; the connections listing may be shorter than its size (see above), never longer.
    A path under no session is an error too. A
    session header with no path under it is real (ZooKeeper keeps a session's emptied set until
    the session ends), so the paths themselves are checked against the member's own count of
    ephemerals by dump_complete, never by their headers.
    """
    _zk_check(text, "dump")
    lines = [raw.strip() for raw in text.splitlines()]
    for header in ("SessionTracker dump:", "ephemeral nodes dump:", "Connections dump:"):
        if header not in lines:
            raise ZkReplyError(f"dump: no {header!r} section (denied, truncated or not the leader): "
                               f"{text.strip()[:80]!r}")
    stated = {}
    for key, pattern in (("expire", r"^Session Sets \(\d+\)/\((\d+)\):$"),
                         ("eph", r"^Sessions with Ephemerals \((\d+)\):$"),
                         ("conn", r"^Connections Sets \(\d+\)/\((\d+)\):$")):
        m = next((m for m in map(re.compile(pattern).match, lines) if m), None)
        if m is None:
            raise ZkReplyError(f"dump: no size line matching {pattern!r}: {text.strip()[:80]!r}")
        stated[key] = int(m.group(1))
    listed = {"expire": 0, "eph": 0, "conn": 0}

    def new():
        return {"expire": None, "expire_error": None, "paths": [], "connected": False}
    sessions: dict = {}
    section, expire, why, sid = None, None, None, None
    for line in lines:
        if line == "SessionTracker dump:":
            section = "expire"
            continue
        if line == "ephemeral nodes dump:":
            section = "eph"
            continue
        if line == "Connections dump:":
            section = "conn"
            continue
        if section == "expire":
            m = _ZK_EXPIRE.match(line)
            if m:
                expire = zk_date(m.group(1))
                why = None if expire is not None else f"unreadable time {m.group(1)!r}"
            elif line.startswith("0x"):
                listed["expire"] += 1
                sessions.setdefault(line, new()).update(expire=expire, expire_error=why)
        elif section == "eph":
            if line.startswith("0x") and line.endswith(":"):
                listed["eph"] += 1
                sid = line[:-1]
                sessions.setdefault(sid, new())
            elif line.startswith("/"):
                if sid is None:
                    raise ZkReplyError(f"dump: ephemeral {line[:60]!r} is listed under no session")
                sessions[sid]["paths"].append(line)
        elif section == "conn":
            m = re.search(r"sessionId: (0x[0-9a-f]+)", line)
            if m:
                listed["conn"] += 1
                if m.group(1) in sessions:
                    sessions[m.group(1)]["connected"] = True
    for key, what in (("expire", "sessions"), ("eph", "sessions with ephemerals")):
        if listed[key] != stated[key]:
            raise ZkReplyError(f"dump: {stated[key]} {what} stated, {listed[key]} listed (cut or changed while printed)")
    # Observed live: the connections section can list fewer lines than its header states (the
    # connection printing the dump was among the unlisted). Why a given connection is not listed is
    # not established here (the header's count and the listing are not one atomic census). More
    # listed than stated is a cut or a change while printing. With some unlisted, a session missing
    # from the list may still be connected, so its "connected" is unknown, not false.
    if listed["conn"] > stated["conn"]:
        raise ZkReplyError(f"dump: {stated['conn']} connections stated, {listed['conn']} listed (changed while printed)")
    if not stated["conn"]:
        raise ZkReplyError("dump: no connection stated, not even the observer's own")
    if listed["conn"] < stated["conn"]:
        for s in sessions.values():
            if not s["connected"]:
                s["connected"] = None
    return sessions


def dump_complete(sessions: dict, before, after) -> None:
    """Raise ZkReplyError unless the dump lists every ephemeral node: the member's own
    zk_ephemerals_count (mntr), read just before and just after the dump, must be the same number
    both times and equal to the paths listed. The dump states no path count of its own, so a
    listing that lost path lines would otherwise read as "holds no locks"."""
    if not finite(before) or not finite(after):
        raise ZkReplyError("dump: the member's ephemeral count (mntr zk_ephemerals_count) was not read, so the "
                           "listing cannot be checked for completeness")
    if before != after:
        raise ZkReplyError(f"dump: ephemerals changed while it was read ({before:g} -> {after:g}); read again")
    listed = sum(len(s["paths"]) for s in sessions.values())
    if listed != before:
        raise ZkReplyError(f"dump: {listed} ephemeral nodes listed, but the member counts {before:g}: cut or incomplete")


def zk_registrations(sessions: dict) -> dict:
    """Which session holds each broker's and bookie's registration node: {id: session info}.

    Brokers register /loadbalance/brokers/<host:port>, bookies /ledgers/available/<host:port>.
    """
    out = {}
    for sid, s in sessions.items():
        for p in s["paths"]:
            for prefix in ("/loadbalance/brokers/", "/ledgers/available/"):
                if p.startswith(prefix) and "/" not in p[len(prefix):]:
                    out[p[len(prefix):]] = {**s, "sid": sid}
    return out


def held_bundles(paths, ns: str) -> list:
    """Bundles of namespace ns a session holds ownership znodes for (/namespace/<ns>/<range>)."""
    prefix = f"/namespace/{ns}/"
    return sorted(p[len(prefix):] for p in paths if p.startswith(prefix) and "/" not in p[len(prefix):])


_CONS_LINE = re.compile(r"^/\S+\[\d+\]\(.*\)$")


def cons_sessions(text: str) -> set:
    """Session ids with a live connection to this member, from `cons`. Clients connect to any
    member, so the leader's own list misses most of them. Every line must be a connection (the
    observer's own is always listed); anything else raises ZkReplyError."""
    _zk_check(text, "cons")
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if not lines or not all(_CONS_LINE.match(ln) for ln in lines):
        raise ZkReplyError(f"cons: unexpected reply {text.strip()[:80]!r}")
    return set(re.findall(r"sid=(0x[0-9a-f]+)", text))


# ---- freshness -----------------------------------------------------------------

def freshness(ok_at: float, now: float, stale_after: float) -> dict:
    """How old a source's last good reading is, and whether it is too old to show as current.
    A source never read is stale with no age. The age is exact (round it only to display it): a
    rounded age moves an observation across a window boundary."""
    if not ok_at:
        return {"age": None, "stale": True}
    age = max(0.0, now - ok_at)
    return {"age": age, "stale": age > stale_after}


def port_probe(connect, addr: tuple) -> dict:
    """One TCP connect to a bookie's data port (contract C17): {"open", "err", "read_at" (wall
    completion), "mono" (monotonic completion)}. open is True when it connected and False only
    when the connection attempt was refused (ECONNREFUSED; err None). That is the measured outcome
    only: it does not establish whether anything listens on the port, nor why it was refused (a
    REJECT rule with a TCP reset refuses too, while the bookie may still listen). A timeout, a DNS
    failure, an unreachable network or any other error: open None with the error. err is set
    exactly when open is None."""
    try:
        connect(addr).close()
        out = {"open": True, "err": None}
    except ConnectionRefusedError:
        out = {"open": False, "err": None}
    except (OSError, ValueError, OverflowError) as e:  # socket.timeout, gaierror, EHOSTUNREACH, ...
        out = {"open": None, "err": f"{type(e).__name__}: {e}"[:200]}
    return {**out, "read_at": time.time(), "mono": time.monotonic()}


def bookie_facts(known, registered, probes: dict, now_mono: float | None = None,
                 max_age: float | None = None) -> dict:
    """Two separate facts per bookie, each with its own provenance.

    registered: listed as writable by the registry (None when the registry is not a current
    reading). reachable: its data port's latest probe (port_probe): True connected, False the
    connection attempt was refused (the outcome only; whether anything listens is not established),
    None when not probed, when the probe failed otherwise (reachable_err says why) or when the probe
    is older than max_age on the monotonic clock. port_read_at: the probe's wall completion;
    port_age_s: its monotonic age at now_mono."""
    out = {}
    for b in known:
        pr = probes.get(b)
        pr = pr if isinstance(pr, dict) else None
        age = None if pr is None or now_mono is None or not finite(pr.get("mono")) else now_mono - pr["mono"]
        reach, err = (None, "not probed yet") if pr is None else (pr.get("open"), pr.get("err"))
        if pr is not None and max_age is not None and (age is None or not 0 <= age <= max_age):
            reach, err = None, (f"the port probe is {age:.1f}s old (current for {max_age:g}s)" if age is not None
                                else "the port probe's time is unknown")
        out[b] = {"registered": None if registered is None else b in registered, "reachable": reach,
                  "reachable_err": err, "port_read_at": None if pr is None else pr.get("read_at"),
                  "port_age_s": age}
    return out


def post_allowed(origin: str | None, host: str | None, allowed: tuple = ()) -> str:
    """'' if a state-changing request may proceed, else why not.

    Host must be an IP address, localhost, or a name in `allowed` (exact, or a suffix that starts
    with a dot): a page on another domain that re-points its DNS at the lab (DNS rebinding) sends
    its own name as Host. A browser's Origin, when sent, must be this same host: a page on another
    site cannot drive the lab through the visitor's browser. Clients without Origin (curl) pass.
    """
    import ipaddress
    from urllib.parse import urlsplit
    if not host:
        return "no Host header"
    name = urlsplit(f"//{host}").hostname or ""
    try:
        ipaddress.ip_address(name)
        ok = True
    except ValueError:
        ok = name == "localhost" or any(name == a or (a.startswith(".") and name.endswith(a)) for a in allowed)
    if not ok:
        return f"host {name} is not allowed (set LAB_ALLOWED_HOSTS)"
    if origin and urlsplit(origin).netloc != host:
        return f"origin {origin} is not this lab"
    return ""


# ---- versions ----------------------------------------------------------------
_LABEL = re.compile(r'(\w+)="([^"]*)"')


def parse_version_metrics(text: str) -> dict:
    """A Pulsar /metrics page -> {"pulsar", "commit", "jvm"} from pulsar_version_info and jvm_info."""
    out = {}
    for line in text.splitlines():
        if line.startswith("pulsar_version_info{"):
            labels = dict(_LABEL.findall(line))
            out.update(pulsar=labels.get("version"), commit=labels.get("commit"))
        elif line.startswith("jvm_info{"):
            out["jvm"] = dict(_LABEL.findall(line)).get("version")
    return out


def parse_srvr(text: str) -> dict:
    """ZooKeeper `srvr` -> {"version", "built"}."""
    m = re.search(r"Zookeeper version: ([^,\s]+)(?:, built on (.+))?", text)
    if not m:
        return {}
    version, _, commit = m.group(1).partition("-")
    return {"version": version, "commit": commit or None, "built": (m.group(2) or "").strip() or None}


# Pulsar's image ships ZooKeeper as its own patched build; the jute jar keeps ZooKeeper's version.
JAR_COMPONENTS = {"pulsar-broker": "pulsar", "pulsar-proxy": "pulsar proxy", "bookkeeper-server": "bookkeeper",
                  "zookeeper-jute": "zookeeper"}


def parse_jars(listing: str) -> dict:
    """`ls /pulsar/lib` -> {component: version} for the jars that say what a container runs."""
    out = {}
    for name in listing.split():
        m = re.fullmatch(r"(?:org\.apache\.[\w.]+-)?([\w-]+?)-(\d+\.\d+\.\d+[\w.-]*?)\.jar", name)
        if m and m.group(1) in JAR_COMPONENTS:
            out[JAR_COMPONENTS[m.group(1)]] = m.group(2)
    return out


# ---- ledgers, from BookKeeper's ledger metadata ------------------------------------
# The observer never asks a broker for a topic's stats, internalStats or internal-info: in Pulsar
# 4.0.14 the first two validate topic ownership with readOnly(false) (PulsarWebResource
# .validateTopicOwnershipAsync), which can make the asked broker acquire an unowned bundle, and
# internal-info reads topic policies (BrokerService.getManagedLedgerConfig ->
# getTopicPoliciesBypassSystemTopic), which can open a reader on the namespace's __change_events
# topic and so look it up. A ledger's metadata, read from a bookie's HTTP API (ListLedgerService,
# GetLedgerMetaService: reads of the ledger manager only), names the managed ledger it belongs to
# in its custom metadata. What only the owning broker knows (the open ledger's last confirmed
# entry, cursor positions, acked-ahead ranges) is not read and stays null.

def managed_ledger_name(ns: str, topic: str) -> str:
    """The managed ledger of a persistent topic, as ledger metadata names it:
    'lab/demo/persistent/orders-partition-0'."""
    return f"{ns}/persistent/{topic}"


def _b64(v) -> str | None:
    import base64
    try:
        return base64.b64decode(v, validate=True).decode()
    except (TypeError, ValueError):
        return None


def ledger_tags(md: dict) -> dict:
    """A ledger's custom metadata -> {"managed_ledger", "cursor", "component", "error"}, None where
    absent; error says why a tag that is there cannot be read. A cursor ledger carries both
    managed_ledger and cursor (it belongs to that managed ledger's cursor)."""
    cm = md.get("customMetadata") if isinstance(md, dict) else None
    if not isinstance(cm, dict):
        return {"managed_ledger": None, "cursor": None, "component": None, "error": "no customMetadata object"}
    out, bad = {}, []
    for key, field in (("pulsar/managed-ledger", "managed_ledger"), ("pulsar/cursor", "cursor"), ("component", "component")):
        out[field] = _b64(cm[key]) if key in cm else None  # a key present as null is unreadable, not absent
        if key in cm and out[field] is None:
            bad.append(f"{key} is not base64 text")
    return {**out, "error": "; ".join(bad) or None}


def ledger_kind(tags: dict) -> str:
    """What a ledger is, from its tags: "data" or "cursor" of the managed ledger it names, "other"
    (another component's, e.g. schema storage, which names no managed ledger), or "unclassified":
    its metadata was read but says nothing that places it, so it could belong to any partition."""
    if tags.get("error"):
        return "unclassified"
    if tags.get("managed_ledger"):
        return "cursor" if tags.get("cursor") is not None else "data"
    if tags.get("component") and tags["component"] != "managed-ledger":
        return "other"
    return "unclassified"


def segments(all_ensembles: dict, name=lambda x: x) -> list:
    """A ledger's allEnsembles -> [{"first_entry", "bookies", "bookie_ids"}] in entry order, each
    ensemble in its own order (the order places entries). bookie_ids are the raw ids, bookies
    their names."""
    out = []
    for k, v in sorted(all_ensembles.items(), key=lambda kv: int(kv[0])):
        ids = [x["id"] if isinstance(x, dict) else x for x in v]
        out.append({"first_entry": int(k), "bookies": [name(x) for x in ids], "bookie_ids": ids})
    return out


def ledger_view(md: dict, name=lambda x: x, ledger_id=None) -> dict:
    """One ledger's metadata -> what the lab shows of it. Raises ValueError when a field the view
    depends on is missing or malformed, or the metadata contradicts itself, so a schema change or
    an inconsistent reply is reported, not read as placement: every ensemble has exactly E
    distinct bookies, the first starts at entry 0, and ledgerId is ledger_id when one was asked.

    state is the metadata's own (OPEN, IN_RECOVERY, CLOSED); open is True/False only for OPEN and
    CLOSED. entries and size are only known once it is CLOSED (lastEntryId + 1, length); an open
    ledger's progress lives in its writer and is not in the metadata."""
    if not isinstance(md, dict):
        raise ValueError(f"ledger metadata is not an object: {type(md).__name__}")
    for k in ("ledgerId", "ensembleSize", "writeQuorumSize", "ackQuorumSize"):
        if type(md.get(k)) is not int or md[k] < 0:
            raise ValueError(f"ledger metadata: {k} missing or not a non-negative integer")
    if ledger_id is not None and str(md["ledgerId"]) != str(ledger_id):
        raise ValueError(f"ledger metadata: asked for ledger {ledger_id}, the reply is for {md['ledgerId']}")
    if not 0 < md["ackQuorumSize"] <= md["writeQuorumSize"] <= md["ensembleSize"]:
        raise ValueError("ledger metadata: quorum sizes are not 0 < Qa <= Qw <= E")
    if not isinstance(md.get("state"), str):
        raise ValueError("ledger metadata: state missing")
    ens = md.get("allEnsembles")
    if not isinstance(ens, dict) or not ens:
        raise ValueError("ledger metadata: allEnsembles missing or empty")
    for k, v in ens.items():
        if not str(k).isdigit() or not isinstance(v, list) or not v or not all(
                isinstance(x, str) and x or isinstance(x, dict) and isinstance(x.get("id"), str) and x["id"]
                for x in v):
            raise ValueError(f"ledger metadata: ensemble {str(k)[:20]} is not a list of bookie ids")
        ids = [x["id"] if isinstance(x, dict) else x for x in v]
        if len(ids) != md["ensembleSize"] or len(set(ids)) != len(ids):
            raise ValueError(f"ledger metadata: ensemble at entry {k} has {len(set(ids))} distinct of {len(ids)} "
                             f"bookies, not the ensemble size {md['ensembleSize']}")
    starts = sorted(int(k) for k in ens)
    if len(set(starts)) != len(starts) or starts[0] != 0:
        raise ValueError(f"ledger metadata: ensembles start at entries {starts[:5]}, not at entry 0 once each")
    state = md["state"]
    closed = state == "CLOSED"
    last = md.get("lastEntryId")
    return {"id": md["ledgerId"], "state": state, "open": {"OPEN": True, "CLOSED": False}.get(state),
            "entries": last + 1 if closed and type(last) is int and last >= -1 else None,
            "size": md.get("length") if closed and type(md.get("length")) is int and md["length"] >= 0 else None,
            "E": md["ensembleSize"], "Qw": md["writeQuorumSize"], "Qa": md["ackQuorumSize"],
            "segments": segments(ens, name)}


def partition_ledgers(views: list, cursors: list, keep: int = 4, unresolved=()) -> dict:
    """A managed ledger from its ledgers' metadata.

    views:      [ledger_view + {"read_at", "read_started", "error", "reread_error"}] of every data
                ledger whose metadata names this managed ledger (cursor ledgers excluded); read_at
                is when its latest successful metadata read completed, reread_error why the latest
                re-read failed (its view is then the older reading)
    cursors:    [{"name", "ledger", "state", "read_at", "error"}] for its cursor ledgers
    (each view and cursor may carry read_mono, read_at's lab-monotonic twin, kept as given)
    unresolved: ids of listed ledgers whose metadata was not read or does not say what it belongs
                to: any of them may be this managed ledger's

    The newest ledger is the highest id (ledger ids only grow). It is known only when no
    unresolved id is higher. current_ledger is the newest when its latest metadata read says OPEN,
    else None, and then current_ledger_why says why: the newest is explicitly CLOSED or
    IN_RECOVERY, its metadata is unreadable, its latest re-read failed (an older OPEN is history,
    not the current state), a newer ledger is unresolved, or no ledger names this managed ledger.
    ledger_count counts its ledgers BookKeeper lists (including trimmed but not yet deleted ones),
    and is None unless membership is complete; ledgers_seen counts the ones placed here. Fields
    only the owning broker can say are None."""
    views = sorted(views, key=lambda v: v["id"])
    unresolved = sorted(unresolved)
    newest = views[-1] if views else None
    newer = [i for i in unresolved if newest is None or i > newest["id"]]
    current, why = None, None
    if newer:
        why = (f"{len(newer)} listed ledger(s)" + (f" newer than {newest['id']}" if newest else "")
               + f" could not be placed (e.g. {newer[:3]}): the newest ledger may be among them")
    elif newest is None:
        why = "no listed ledger names this managed ledger"
    elif newest.get("reread_error") or (newest.get("state") == "OPEN" and newest.get("error")):
        err = newest.get("reread_error") or newest["error"]
        why = f"metadata of ledger {newest['id']} not re-read: {err}"
    elif newest.get("state") == "OPEN":
        current = newest["id"]
    elif newest.get("state") is None:
        why = f"newest ledger {newest['id']}: metadata unreadable ({newest.get('error') or 'no state'})"
    else:
        why = f"newest ledger {newest['id']} is {newest['state']} in its metadata"
    return {"state": None, "lac": None, "entries_added": None, "entries": None, "size": None,
            "current_ledger": current, "current_ledger_why": why,
            "current_ledger_read_at": newest.get("read_at") if newest and not newer else None,
            # its lab-monotonic twin (the lab publishes current_ledger_read_age_s from it, C54)
            "current_ledger_read_mono": newest.get("read_mono") if newest and not newer else None,
            "newest_known": bool(newest) and not newer,
            "ledger_count": None if unresolved else len(views), "ledgers_seen": len(views),
            "unresolved": len(unresolved), "ledgers": views[-keep:],
            "cursors": [{"name": c["name"], "ledger": c["ledger"], "ledger_state": c.get("state"),
                         "read_position": None, "mark_delete_position": None, "acked_ahead": None,
                         "acked_ahead_ranges": None, "acked_ahead_error": None, "non_contiguous_ranges": None,
                         "messages_consumed": None, "state": None, "active": None,
                         "read_at": c.get("read_at"), "read_mono": c.get("read_mono"), "error": c.get("error")}
                        for c in sorted(cursors, key=lambda c: (c["name"], c["ledger"]))],
            "unread": "last confirmed entry, entry counts of the open ledger, cursor positions and acked-ahead "
                      "ranges: only the owning broker has them, and asking it for a topic's stats can make a "
                      "broker take ownership"}


def ledger_events(n, old: dict, new: dict) -> list:
    """Event messages for what one partition's ledger metadata, as observed, changed between two
    readings: the newest ledger seen, and how many ensembles the newest ledger's metadata lists.
    Only the observation: a different newest ledger is not evidence of a roll (it may be one
    discovered late), nor a new ensemble of which bookie failed or was replaced. A field that is
    missing or not of its type gives no message, never an exception."""
    def ens(p):
        e = p.get("ensemble")
        return ", ".join(e) if isinstance(e, list) and e and all(isinstance(x, str) for x in e) else None

    a, b = old.get("ledger"), new.get("ledger")
    if type(a) is not int or type(b) is not int:
        return []
    if a != b:
        e = ens(new)
        return [f"partition {n}: newest ledger seen changed from {a} to {b}"
                + (f" (its latest ensemble in the metadata: {e})" if e else "")]
    ca, cb = old.get("ensemble_changes"), new.get("ensemble_changes")
    if type(ca) is int and type(cb) is int and ca != cb:
        e = ens(new)
        return [f"partition {n}: ledger {b}'s metadata now lists {cb + 1} ensembles (was {ca + 1})"
                + (f"; the latest: {e}" if e else "")]
    return []


def ledger_summary(chain: dict) -> dict | None:
    """The partition fields the map draws: newest ledger, its metadata state, its latest ensemble
    (in ensemble order), ensemble changes. None when the newest ledger's segments are not known."""
    last = (chain.get("ledgers") or [None])[-1]
    if not last or not last.get("segments"):
        return None
    return {"ledger": last["id"], "ledger_state": last.get("state"), "ensemble": list(last["segments"][-1]["bookies"]),
            "ensemble_changes": len(last["segments"]) - 1}


# ---- topic stats from broker endpoints that never look a topic up --------------------
# Prometheus /metrics (PrometheusMetricsGenerator -> NamespaceStatsAggregator.generate) iterates
# BrokerService.getMultiLayerTopicsMap(), the topics this broker has loaded, and calls
# topic.getStats() on each at scrape time; nothing in it looks up or loads a topic. Rates are
# the broker's own, recomputed every statsUpdateFrequencyInSecs. /admin/v2/broker-stats/topics
# (BrokerStatsBase.getTopics2 -> BrokerService.getDimensionMetrics -> PulsarStats.topicStatsBuf)
# returns a JSON buffer that PulsarStats.updateStats rebuilt from the same map on its last run:
# the only safe source of per-consumer readings, but a snapshot with no timestamp.

_METRIC = re.compile(r"^(\w+)\{([^}]*)\} (\S+)$")


# The domain each /metrics field must be in (audit 8 #4): counts are non-negative integers (a
# fractional count is not truncated: it is invalid), blocked is 0 or 1, rates are non-negative.
COUNT_METRICS = ("publishers", "backlog", "consumers", "unacked")
FLAG_METRICS = ("blocked",)


def metric_value(key: str, vals: list) -> tuple:
    """One field's value from every sample the scrape gave for it -> (value, None) or (None, why
    it is invalid). Any non-finite sample, or two samples that disagree, invalidates the field:
    an earlier finite value never survives a later invalid or conflicting one."""
    if any(not math.isfinite(x) for x in vals):
        return None, "non-finite"
    if len(set(vals)) > 1:
        return None, f"conflicting duplicates ({', '.join(sorted({repr(x) for x in vals})[:3])})"
    x = vals[0]
    if key in COUNT_METRICS:
        if x < 0 or not x.is_integer():
            return None, f"{x!r} is not a non-negative integer count"
        return int(x), None
    if key in FLAG_METRICS:
        if x not in (0.0, 1.0):
            return None, f"{x!r} is not 0 or 1"
        return x == 1.0, None
    if x < 0:
        return None, f"{x!r} is a negative rate"
    # the broker's own rates, to 6 significant digits: a nonzero rate never becomes 0 (sig)
    return sig(x), None


def topic_metrics(text: str, topic_prefix: str, sub: str) -> dict:
    """A broker's /metrics -> {partition: {"rate_in", "rate_out", "publishers", "backlog",
    "consumers", "unacked", "blocked", "missing": [metric names not present], "invalid": [metric
    names present with an invalid value], "invalid_why": {metric name: why}}} for every partition
    of topic_prefix ('persistent://lab/demo/orders-partition-') the broker lists, i.e. has
    loaded. A metric absent or invalid for a listed partition is None, never 0. Invalid
    (metric_value): any sample non-finite, samples that disagree, a count that is not a
    non-negative integer, blocked not 0 or 1, a negative rate."""
    topic_keys = {"pulsar_rate_in": "rate_in", "pulsar_rate_out": "rate_out", "pulsar_producers_count": "publishers"}
    sub_keys = {"pulsar_subscription_back_log": "backlog", "pulsar_subscription_consumers_count": "consumers",
                "pulsar_subscription_unacked_messages": "unacked",
                "pulsar_subscription_blocked_on_unacked_messages": "blocked"}
    names = {k: name for name, k in {**topic_keys, **sub_keys}.items()}
    found: dict = {}
    for line in text.splitlines():
        m = _METRIC.match(line)
        if not m or not m.group(1).startswith("pulsar_"):
            continue
        labels = dict(_LABEL.findall(m.group(2)))
        topic = labels.get("topic", "")
        if not topic.startswith(topic_prefix) or not topic[len(topic_prefix):].isdigit():
            continue
        n = int(topic[len(topic_prefix):])
        got = found.setdefault(n, {})
        name = m.group(1)
        if name in topic_keys and "subscription" not in labels:
            key = topic_keys[name]
        elif name in sub_keys and labels.get("subscription") == sub:
            key = sub_keys[name]
        else:
            continue
        try:
            val = float(m.group(3))
        except ValueError:
            val = math.nan
        got.setdefault(key, []).append(val)
    out = {}
    for n, got in found.items():
        v, why = {}, {}
        for k in (*topic_keys.values(), *sub_keys.values()):
            if k not in got:
                v[k] = None
                continue
            v[k], bad = metric_value(k, got[k])
            if bad:
                why[names[k]] = bad
        v["invalid"] = sorted(why)
        v["invalid_why"] = dict(sorted(why.items()))
        v["missing"] = sorted(name for name, k in {**topic_keys, **sub_keys}.items() if k not in got)
        out[n] = v
    return out


def broker_stats_consumers(stats: dict, ns: str, topic_prefix: str, sub: str) -> dict:
    """/admin/v2/broker-stats/topics -> {partition: [{"name", "permits", "unacked", "blocked",
    "error"}]} for every partition of topic_prefix in the snapshot. A loaded partition whose
    subscriptions do not list the subscription has no consumers on it ([]); one that lists it as
    null, or not as an object, is an error. Fields absent are None; a field of the wrong type is
    None too, and the consumer's error names it (numbers must be finite, never a bool or text).
    Raises ValueError on an unexpected shape."""
    if not isinstance(stats, dict):
        raise ValueError(f"broker-stats/topics is not an object: {type(stats).__name__}")
    out = {}
    bundles = stats.get(ns, {})  # absent: this broker has no topic of ns loaded
    if not isinstance(bundles, dict) or not all(isinstance(b, dict) for b in bundles.values()):
        raise ValueError(f"broker-stats/topics: {ns} is not an object of bundles")
    for bundle in bundles.values():
        loaded = bundle.get("persistent", {})
        if not isinstance(loaded, dict):
            raise ValueError("broker-stats/topics: persistent is not an object")
        for topic, st in loaded.items():
            if not topic.startswith(topic_prefix) or not topic[len(topic_prefix):].isdigit():
                continue
            if not isinstance(st, dict) or not isinstance(st.get("subscriptions"), dict):
                raise ValueError(f"broker-stats/topics: {topic} has no subscriptions object")
            if sub not in st["subscriptions"]:
                cons = []
            elif not isinstance(st["subscriptions"][sub], dict):
                raise ValueError(f"broker-stats/topics: {topic} subscription {sub} is not an object")
            else:
                cons = st["subscriptions"][sub].get("consumers")
            if not isinstance(cons, list) or not all(isinstance(c, dict) for c in cons):
                raise ValueError(f"broker-stats/topics: {topic} subscription {sub} has no consumers list")
            out[int(topic[len(topic_prefix):])] = [_consumer(c) for c in cons]
    return out


def _consumer(c: dict) -> dict:
    errors: list = []
    name = c.get("consumerName")
    if name is None:
        errors.append("consumerName missing")
    elif not isinstance(name, str) or not name:
        errors.append(f"consumerName is {str(name)[:40]!r}, not a name")
        name = None
    blocked = c.get("blockedConsumerOnUnackedMsgs")
    if blocked is not None and not isinstance(blocked, bool):
        errors.append(f"blockedConsumerOnUnackedMsgs is {str(blocked)[:40]!r}, not a boolean")
        blocked = None
    return {"name": name, "permits": finite_or_none(c.get("availablePermits"), "availablePermits", errors),
            "unacked": finite_or_none(c.get("unackedMessages"), "unackedMessages", errors), "blocked": blocked,
            "ranges": None, "draining": None, "error": "; ".join(errors) or None}


def partition_stats(p: dict, metrics: dict, snaps: dict):
    """Fill one partition's stats from its owner's own reports, in place. fresh: every
    required field was in the owner's /metrics this tick."""
    if p["state"] != OWNED:
        why = f"not read: ownership is {p['state']}"
        p["stats_error"], p["subs_error"] = why, why
        return
    owner = p["owner"]
    m = metrics.get(owner) or {"parts": None, "error": "not asked"}
    if m["parts"] is None:
        p["stats_error"] = f"{owner} {m['error']}"
    elif p["n"] not in m["parts"]:
        p["stats_error"] = f"{owner}'s /metrics does not list it: not loaded there"
    else:
        v, required = m["parts"][p["n"]], ("rate_in", "rate_out", "publishers", "backlog", "consumers")
        p.update({k: v[k] for k in (*required, "unacked", "blocked")}, stats_from=owner)
        if v["backlog"] is not None:
            p["stats_read_at"], p["stats_read_mono"] = m["read_at"], m.get("mono")
        else:
            p["backlog"] = None
        # Any invalid field (non-finite, conflicting duplicates, out of its domain: topic_metrics)
        # makes the whole reading not fresh, with the reason in stats_error, even an optional one
        # (unacked, blocked): one scrape, one verdict, so the backlog beside it is not admitted
        # either (total_backlog, drain_inventory). A missing optional field alone is not an error.
        missing = [k for k in required if v[k] is None]
        invalid = v.get("invalid") or []
        p["fresh"] = not missing and not invalid
        bad = v.get("invalid_why") or {k: "non-finite" for k in invalid}
        why = ([f"not in {owner}'s /metrics: {', '.join(v['missing'])}"] if v["missing"] else []) + (
            [f"invalid in {owner}'s /metrics: " + ", ".join(f"{k} ({w})" for k, w in bad.items())] if invalid else [])
        p["stats_error"] = "; ".join(why) if missing or invalid else None
    snap = snaps.get(owner) or {"consumers": None, "error": "not asked"}
    if snap["consumers"] is None:
        p["subs_error"] = f"{owner} {snap['error']}"
    elif p["n"] not in snap["consumers"]:
        p["subs_error"] = f"not in {owner}'s broker-stats snapshot (rebuilt every statsUpdateFrequencyInSecs)"
    else:
        p.update(subs=snap["consumers"][p["n"]], subs_read_at=snap["read_at"], subs_read_mono=snap.get("mono"),
                 subs_generated_after=snap["generated_after"],
                 subs_generated_after_mono=snap.get("generated_after_mono"))


def assignment_unknown(parts: list, inventory: dict | None, sub_type: str, now_mono: float, max_age: float) -> str:
    """Why no client's partition assignment can be read from these partitions, or '' when it can:
    Failover's active consumer is not in the broker-stats snapshot; the list must be the whole
    inventory; every partition's consumer list read without error within max_age (monotonic,
    subs_read_mono); and every listed consumer identified by a name (one that is not may be any
    client, so nobody's "none" would hold)."""
    if sub_type == "Failover":
        return "Failover's active consumer is only in the topic stats endpoint, which is not read"
    if not parts:
        return "no partitions read"
    if not inventory_complete(inventory, parts):
        return "the partition list is not the topic's whole inventory: " + str(
            (inventory or {}).get("error") or "its count disagrees with the list")
    for p in parts:
        at = p.get("subs_read_mono")
        if p.get("subs") is None or p.get("subs_error"):
            return f"partition {p.get('n')}: consumers not read ({p.get('subs_error') or 'no list'})"
        if not finite(at) or not 0 <= now_mono - at <= max_age:
            return f"partition {p.get('n')}: its consumer list is not current"
        if not isinstance(p["subs"], list):
            return f"partition {p.get('n')}: its consumer list is not a list"
        for c in p["subs"]:
            if not isinstance(c, dict) or not isinstance(c.get("name"), str) or not c["name"]:
                err = c.get("error") if isinstance(c, dict) else None
                return f"partition {p.get('n')}: a listed consumer is not identified ({err or 'no name'})"
    return ""


def snapshot_seen(prev: dict | None, digest: str, now: float, now_mono: float | None = None) -> dict:
    """Track an undated snapshot (broker-stats/topics) across reads. generated_after: the read
    time before its content last changed, so it was rebuilt after then; None until a change is
    seen. A snapshot whose content does not change keeps the older bound (never claims newer).
    generated_after_mono: the same read on the lab's monotonic clock (now_mono of that read), so
    the bound's age never depends on the wall clock; None when that read gave no now_mono."""
    if prev is None:
        return {"hash": digest, "generated_after": None, "generated_after_mono": None, "last_read": now,
                "last_read_mono": now_mono}
    if prev["hash"] != digest:
        return {"hash": digest, "generated_after": prev["last_read"],
                "generated_after_mono": prev.get("last_read_mono"), "last_read": now, "last_read_mono": now_mono}
    return {**prev, "last_read": now, "last_read_mono": now_mono}


def inventory_complete(inventory: dict | None, parts: list) -> bool:
    """Whether parts is the topic's whole partition list: the latest partition-count read
    succeeded and the list has exactly that many partitions."""
    inv = inventory or {}
    return (inv.get("partitions_known") is True and type(inv.get("count")) is int
            and len(parts) == inv["count"] and [p.get("n") for p in parts] == list(range(inv["count"])))


def backlog_precise(parts: list, precise: dict) -> bool | None:
    """Contract C21: whether every backlog shown is exact. precise: broker label -> True (it reports
    exposePreciseBacklogInPrometheus=true), False (it reports false: an estimate) or None (not
    known). Over the partitions that show a backlog: False when any came from a broker known to
    estimate, True when every one came, in this pass, from a broker known to be exact, else None
    (one kept from an earlier pass, or a broker whose setting is unknown). None with no backlog."""
    srcs = [p.get("stats_from") for p in parts if p.get("backlog") is not None]
    if not srcs:
        return None
    vals = [precise.get(b) if b else None for b in srcs]
    if False in vals:
        return False
    return True if all(v is True for v in vals) else None


def total_backlog(parts: list, inventory: dict | None, now_mono: float, max_age: float):
    """The subscription backlog over all partitions, or None unless the partition inventory is
    complete (inventory_complete) and every partition's backlog was read from its owner, without a
    stats_error, no more than max_age seconds before now_mono (the lab's monotonic clock:
    stats_read_mono)."""
    if not parts or not inventory_complete(inventory, parts):
        return None
    for p in parts:
        at = p.get("stats_read_mono")
        if (not p.get("fresh") or p.get("backlog") is None or p.get("stats_error") or not finite(at)
                or not 0 <= now_mono - at <= max_age):
            return None
    return sum(p["backlog"] for p in parts)


# ---- ZooKeeper registrations and members ---------------------------------------


def last_dump(registry: dict | None) -> tuple[list | None, dict | None]:
    """The locks of the last dump that was read, and when: ({"range", "owner_id"} items,
    {"at", "mono"}), or (None, None) if none was. A failed read keeps the previous dump's values
    and read times in the registry (with its error); that dump is still an observation from its
    own time, so it is returned too. lock_check keeps it only as history (lock_last, with its own
    time): after a failed latest read the lock is not current evidence, however young that dump."""
    reg = registry or {}
    if reg.get("read_at") is None or reg.get("read_mono") is None or reg.get("bundles") is None:
        return None, None
    return reg["bundles"], {"at": reg["read_at"], "mono": reg["read_mono"]}


def lock_check(states: dict, locks: list | None, lock_read: dict | None, claims: dict, ids: dict,
               now_mono: float, max_age: float, dump_err: str | None = None) -> dict:
    """Compare each bundle's claimed owner with ZooKeeper's ownership lock, from the leader's dump.

    Two observations at two times: a broker's claim (its ownedNamespaces reply, from its local
    cache, read at claim_read_at) and the lock (the dump, read at lock_read_at). After a broker
    loses its ZooKeeper session its locks are deleted while its cache can still list them, so the
    two can disagree. Neither says whether the broker is serving the bundle.

    locks:     registry "bundles" items ({"range", "owner_id"}) from a dump, or None if none read
    lock_read: {"at": wall time, "mono": monotonic time} of that dump, or None
    claims:    broker name -> {"at", "mono"} when its ownership reply was read
    ids:       broker name -> broker id (the registration the lock's session holds)

    Each state gains lock_known (the latest dump read succeeded (no dump_err) and that dump is at
    most max_age s old by the monotonic clock, and not from the future), lock_listed (the dump
    lists a lock znode for it), lock_owner (name of the broker whose registration is in the lock's
    session; None when no lock is listed or its session holds no registration), lock_owner_id,
    lock_read_at and claim_read_at (with their lab-monotonic twins lock_read_mono and
    claim_read_mono, for ages: C51); the lock fields are null when not lock_known, which leaves the
    state as it was. lock_err (contract C26): why the lock is not known (no dump read, the latest
    dump read failed (dump_err: kept even when the dump retained from before is young), or the
    dump is too old or from the future), None only when lock_known. lock_last: the last dump that
    was read, as history with its own time ({"listed", "owner", "owner_id", "read_at"}), present
    whenever a dump was read, current or not; it never decides the state. An owned bundle whose
    lock is not its
    claimant's session becomes "unlocked": claimed_by is the claimant, owner is null, and
    claim_lock_gap_s is how far apart the two reads were (claim minus lock, monotonic).
    """
    age = None if lock_read is None or lock_read.get("mono") is None else now_mono - lock_read["mono"]
    young = locks is not None and age is not None and 0 <= age <= max_age
    fresh = young and not dump_err
    if fresh:
        lock_err = None
    elif locks is None or age is None:
        lock_err = "no ZooKeeper dump read" + (f" ({dump_err})" if dump_err else "")
    elif young:  # a young dump kept from before a failed read: history, not the lock now
        lock_err = (f"the latest ZooKeeper dump read failed ({dump_err}); the dump kept from {age:.1f}s ago is "
                    "history only")
    else:
        lock_err = ((f"the last ZooKeeper dump is {age:.1f}s old (current for {max_age:g}s)" if age >= 0 else
                     "the last ZooKeeper dump's time is after now") + (f"; the latest read failed: {dump_err}" if dump_err else ""))
    held = {b["range"]: b.get("owner_id") for b in locks or []}
    name_of_id = {i: n for n, i in ids.items()}
    out = {}
    for r, st in states.items():
        claim = claims.get(st["owner"]) if st["state"] == OWNED else None
        lid = held.get(r) if fresh else None
        last = None if locks is None or lock_read is None else {
            "listed": r in held, "owner_id": held.get(r), "owner": name_of_id.get(held.get(r), held.get(r)),
            "read_at": lock_read.get("at")}
        st = {**st, "claim_read_at": claim["at"] if claim else None,
              "claim_read_mono": claim.get("mono") if claim else None, "lock_known": fresh,
              "lock_listed": (r in held) if fresh else None,
              "lock_owner_id": lid, "lock_owner": name_of_id.get(lid, lid),
              "lock_read_at": lock_read["at"] if fresh else None,
              "lock_read_mono": lock_read.get("mono") if fresh else None, "lock_err": lock_err[:200] if lock_err else None,
              "lock_last": last}
        if fresh and st["state"] == OWNED and (lid is None or lid != ids.get(st["owner"])):
            gap = claim["mono"] - lock_read["mono"] if claim and claim.get("mono") is not None else None
            st.update(state=UNLOCKED, claimed_by=st["owner"], owner=None, claim_lock_gap_s=gap)
        out[r] = st
    return out


def zk_tree(sessions: dict, ns: str, name=lambda x: x) -> dict:
    """The ephemeral znodes the lab cares about, each with the session that holds it, from a
    parsed `dump`. Every child of these parents is ephemeral, so the dump lists them all.

    A bundle's owner is the broker whose /loadbalance/brokers registration is held by the same
    session (the lock and the registration belong to one broker session); None if no
    registration in that session is listed."""
    out = {"brokers": [], "bookies": [], "bookies_readonly": [], "bundles": []}
    for sid, s in sessions.items():
        for p in s["paths"]:
            parent, _, child = p.rpartition("/")
            item = {"path": p, "session": sid, "expire": s.get("expire")}
            if parent == "/loadbalance/brokers":
                out["brokers"].append({**item, "id": child, "name": name(child)})
            elif parent == "/ledgers/available":
                out["bookies"].append({**item, "id": child, "name": name(child)})
            elif parent == "/ledgers/available/readonly":
                out["bookies_readonly"].append({**item, "id": child, "name": name(child)})
            elif parent == f"/namespace/{ns}":
                out["bundles"].append({**item, "range": child})
    holder = {b["session"]: b for b in out["brokers"]}
    for b in out["bundles"]:
        h = holder.get(b["session"])
        b["owner"], b["owner_id"] = (h["name"], h["id"]) if h else (None, None)
    for items in out.values():
        items.sort(key=lambda x: x["path"])
    return out


def parse_srvr_stats(text: str) -> dict:
    """ZooKeeper `srvr` -> {"mode", "zxid", "epoch", "counter", "connections", "znodes"}; keys it
    does not print are absent. {} for the not-serving reply; ZkReplyError for anything without a
    Mode line."""
    _zk_check(text, "srvr")
    if zk_not_serving(text):
        return {}
    out = {}
    for key, field in (("Mode", "mode"), ("Zxid", "zxid"), ("Connections", "connections"), ("Node count", "znodes")):
        m = re.search(rf"^{key}: (\S+)", text, re.MULTILINE)
        if m:
            out[field] = m.group(1)
    if "mode" not in out:
        raise ZkReplyError(f"srvr: no Mode line in reply {text.strip()[:80]!r}")
    try:
        for k in ("connections", "znodes"):
            if k in out:
                out[k] = int(out[k])
        if "zxid" in out:
            z = int(out["zxid"], 16)
            out.update(epoch=z >> 32, counter=z & 0xFFFFFFFF)
    except ValueError as e:
        raise ZkReplyError(f"srvr: unreadable number: {e}") from None
    return out


def count_of(v) -> int | None:
    """A count from a parsed metric: a finite, non-negative, whole float as an int; anything else
    None (never truncated: int(0.4) would read as 0)."""
    return int(v) if isinstance(v, float) and math.isfinite(v) and v >= 0 and v.is_integer() else None


def zk_stats(mntr: dict) -> dict:
    """The leader's ensemble-wide numbers from its mntr. A metric it did not print, or printed
    out of its domain (a count that is not a non-negative integer, a negative latency, conflicting
    duplicates), is None, never 0; stats_error names them."""
    counts = {"znodes": "znode_count", "sessions": "global_sessions", "outstanding": "outstanding_requests"}
    missing = [k for k in ("znode_count", "global_sessions", "outstanding_requests", "avg_latency") if k not in mntr]
    lat = mntr.get("avg_latency")
    lat = lat if isinstance(lat, float) and math.isfinite(lat) and lat >= 0 else None
    invalid = [k for k in counts.values() if k in mntr and count_of(mntr[k]) is None]
    invalid += ["avg_latency"] if "avg_latency" in mntr and lat is None else []
    why = ([f"not in the leader's mntr: {', '.join(missing)}"] if missing else []) + (
        [f"invalid in the leader's mntr: {', '.join(invalid)}"] if invalid else [])
    return {**{f: count_of(mntr.get(k)) for f, k in counts.items()}, "latency_ms": lat,
            "stats_error": "; ".join(why) or None}


def process_down(faults: list | None, listed_at: float | None, listed_age: float | None,
                 max_age: float = 25.0, now_mono: float | None = None) -> dict:
    """{label: evidence} for targets whose process docker read back as not running: an active stop
    or kill fault from the ops helper, verified at injection or by its periodic check.

    faults:     the ops helper's active faults, or None when its list is not current
    listed_at:  the helper's own clock when it produced the list (its "read_at")
    listed_age: seconds since the lab received the list, on the lab's monotonic clock

    A fault whose view carries the helper's own "effective" judgement is admitted only when its
    effective.ok is true: ok null means the helper does not hold the read-back as current (not
    read back since that helper started, older than its stale_after, or failed), false that the
    fault is not in place. A read-back's age is its age on the helper's monotonic clock when the
    helper gave one (the periodic check's check.age_s once a check exists, else the injection
    read-back's entry in checks, matched by its wall time) plus listed_age; only when the field is
    absent because the helper predates it (readback_age "legacy") is it (listed_at - its time) on
    the helper's wall clock plus listed_age. An age the helper gave as unknown (null, negative,
    invalid) is never rebuilt from wall stamps: not evidence. It is evidence only when
    that is between 0 and max_age. With a monotonic age, the wall times are display only: a wall
    step on the helper neither admits an old read-back nor refuses a young one. Without one, a
    read-back stamped after the list itself is from the future: not evidence. Once a periodic
    check exists it is the latest reading: when it failed (ok False) or could not read the
    container (ok None), the process state is unknown and the target is left out. Each entry:
    {"fault", "instance" (the helper's fault-instance id, contract C15, None when it gave none),
    "kind", "read_back_at", "age_s", "age_from" ("monotonic": the helper's own monotonic age;
    "wall": the helper's wall difference), "max_age_s", "read_back_mono"}: age_s is exact at this
    call; read_back_mono (given now_mono, the lab's monotonic clock now) is the lab's monotonic
    time of the read-back, so its age can be recomputed whenever the evidence is shown
    (evidence_age), never re-stamped by whoever packages it."""
    if not finite(listed_age) or listed_age < 0:
        return {}
    out = {}
    for f in faults or []:
        if not isinstance(f, dict) or f.get("kind") not in ("stop", "kill") or f.get("phase") != "active":
            continue
        chk = f.get("check")
        if chk is not None and (not isinstance(chk, dict) or chk.get("ok") is not True):
            continue
        at = chk.get("at") if chk is not None else f.get("verified_at")
        if not finite(at):
            continue
        if "effective" in f and not (isinstance(f["effective"], dict) and f["effective"].get("ok") is True):
            continue  # the helper itself does not hold this as current: not read back since it started, stale, failed
        how, mono_age = readback_age(f, chk, at)
        if how == "monotonic":
            age = mono_age + listed_age
        elif how == "legacy" and finite(listed_at) and listed_at - at >= 0:
            age, how = listed_at - at + listed_age, "wall"
        else:  # an explicitly unknown age is never rebuilt from wall stamps
            continue
        if age > max_age:
            continue
        out[f["label"]] = {"fault": f["label"], "instance": f.get("instance"), "kind": f["kind"],
                           "read_back_at": at, "age_s": age, "age_from": how,
                           "max_age_s": max_age, "read_back_mono": None if now_mono is None else now_mono - age}
    return out


def readback_age(f: dict, chk: dict | None, at: float) -> tuple[str, float | None]:
    """How old, on the helper's monotonic clock (seconds, as of its reply), the read-back
    process_down uses is: ("monotonic", age) from the periodic check's age_s, or without a check
    from the age_s of the entry in f["checks"] that is the injection read-back (by "injection",
    completed at that same wall time at). ("legacy", None) only when the field is absent because
    the helper predates it (a check without an "age_s" key; no "checks" list at all): only then
    may the caller fall back to wall stamps. ("unknown", None) when the helper gave the field and
    said it does not know (null: e.g. not read back since that helper started, its monotonic
    stamps dropped on restart), gave a negative, non-finite or non-numeric one, or lists checks
    without the injection read-back's entry: never rebuilt from wall stamps."""
    if chk is not None:
        if "age_s" not in chk:
            return "legacy", None
        a = chk.get("age_s")
    else:
        checks = f.get("checks")
        if "checks" not in f:
            return "legacy", None
        entry = next((c for c in reversed(checks if isinstance(checks, list) else [])
                      if isinstance(c, dict) and c.get("by") == "injection" and c.get("at") == at), None)
        if entry is None:
            return "unknown", None
        if "age_s" not in entry:
            return "legacy", None
        a = entry.get("age_s")
    return ("monotonic", a) if finite(a) and a >= 0 else ("unknown", None)


def evidence_age(pd: dict | None, now_mono: float) -> dict | None:
    """A process_down entry as of now: read_back_mono_age_s is its age on the lab's monotonic clock
    now (None when its monotonic time is unknown), and current whether that is within max_age_s."""
    if not pd:
        return pd
    rb = pd.get("read_back_mono")
    age = None if not finite(rb) or now_mono < rb else now_mono - rb
    return {**pd, "read_back_mono_age_s": age, "current": age is not None and age <= pd.get("max_age_s", 0)}


def zk_quorum(members: list, size: int) -> bool | None:
    """Whether the ensemble has a quorum, from what each member said about itself.

    members: [{"reachable": bool, "serving": bool | None, "state"}]; serving None when the
    member could not be asked. True: a member answered as leader or standalone (a leader only
    leads with a quorum behind it). False: so many members answered "not serving" that the rest
    could not form a majority. None otherwise: members the observer cannot reach may be
    serving, so a failed connection from here never establishes a lost quorum.
    A member the lab cannot reach counts as not serving only when docker read back that its
    process is not running (m["process_down"], set from the ops helper's verified stop/kill fault).
    """
    majority = size // 2 + 1
    not_serving = sum(1 for m in members if m.get("serving") is False
                      or (m.get("serving") is None and m.get("process_down")))
    if not_serving > size - majority:
        return False
    if any(m.get("state") in ("leader", "standalone") and m.get("serving") for m in members):
        return True
    return None


# ---- bookie node readings ---------------------------------------------------------

_ADD_COUNT = re.compile(r'^bookkeeper_server_ADD_ENTRY_count\{([^}]*)\}\s+(\S+)\s*$', re.MULTILINE)
_LABEL_PAIR = re.compile(r'\s*(\w+)\s*=\s*"((?:[^"\\]|\\.)*)"\s*(?:,|$)')


def bookie_mode(state: dict) -> dict:
    """/api/v1/bookie/state -> {"mode": "RW" | "RO", "running", "shutting_down"}. Raises ValueError
    when the reply is not an object or readOnly is not a boolean: no mode is not a mode."""
    if not isinstance(state, dict) or not isinstance(state.get("readOnly"), bool):
        raise ValueError(f"bookie state has no readOnly flag: {str(state)[:80]}")
    flag = {k: state.get(k) if isinstance(state.get(k), bool) else None for k in ("running", "shuttingDown")}
    return {"mode": "RO" if state["readOnly"] else "RW", "running": flag["running"],
            "shutting_down": flag["shuttingDown"]}


def bookie_disk(info: dict) -> dict:
    """/api/v1/bookie/info -> {"free_bytes", "total_bytes"}. Raises ValueError unless both are
    non-negative integers."""
    vals = {k: info.get(k) if isinstance(info, dict) else None for k in ("freeSpace", "totalSpace")}
    if not all(isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in vals.values()):
        raise ValueError(f"bookie info has no freeSpace/totalSpace: {str(info)[:80]}")
    return {"free_bytes": vals["freeSpace"], "total_bytes": vals["totalSpace"]}


def series_labels(text: str) -> tuple | None:
    """A metric line's label set, normalized: sorted (name, value) pairs, so the same series
    written with its labels in another order, or with spaces, is the same series. None when the
    labels do not parse, or a label name repeats (which series it is, is then not known)."""
    pairs, pos = [], 0
    text = text.strip()
    while pos < len(text):
        m = _LABEL_PAIR.match(text, pos)
        if not m or m.end() == pos:
            return None
        pairs.append((m.group(1), m.group(2)))
        pos = m.end()
    names = [k for k, _ in pairs]
    return None if len(set(names)) != len(names) else tuple(sorted(pairs))


def bookie_adds_checked(metrics: str) -> tuple:
    """Entries this bookie added successfully since it started, from /metrics: (total, None), or
    (None, why) when it is not known (audit 9 #9). Each bookkeeper_server_ADD_ENTRY_count series
    with success="true" (one per thread) is identified by its normalized label set: a series
    repeated with the same value counts once; repeated with another value, or not a non-negative
    integer, the counter is invalid (which value is current is not known), never summed. The
    distinct series are then added."""
    series: dict = {}
    for labels, raw in _ADD_COUNT.findall(metrics):
        key = series_labels(labels)
        if key is None:
            return None, f"ADD_ENTRY_count labels not readable: {labels[:60]!r}"
        if dict(key).get("success") != "true":
            continue
        try:
            v = float(raw)
        except ValueError:
            return None, f"ADD_ENTRY_count value not a number: {raw[:20]!r}"
        n = count_of(v)  # a non-negative integer counter: never truncated
        if n is None:
            return None, f"ADD_ENTRY_count {raw[:20]!r} is not a non-negative integer count"
        if key in series and series[key] != n:
            return None, (f"conflicting duplicates of one ADD_ENTRY_count series ({series[key]}, {n}): "
                          "which is current is not known")
        series[key] = n
    if not series:
        return None, "bookkeeper_server_ADD_ENTRY_count{success=\"true\"} not in /metrics"
    return sum(series.values()), None


def bookie_adds(metrics: str) -> int | None:
    """bookie_adds_checked's total, None when it is not known."""
    return bookie_adds_checked(metrics)[0]


_START = re.compile(r"^process_start_time_seconds(?:\{[^}]*\})? (\S+)$", re.MULTILINE)


def process_start(metrics: str) -> float | None:
    """process_start_time_seconds from a /metrics page: which process the counters belong to.
    None when absent, not finite, or given twice with different values (which process the
    page describes is then not known)."""
    try:
        vals = {float(v) for v in _START.findall(metrics)}
    except ValueError:
        return None
    if len(vals) != 1:
        return None
    v = vals.pop()
    return v if math.isfinite(v) else None


def counter_rate(prev: dict | None, cur: dict) -> float | None:
    """Per-second rate between two counter readings {"total", "start", "mono"}: start is the
    process start time the counter came from, mono a monotonic clock reading. None on the first
    reading, when any of them is missing, when the process is not known to be the same one (a
    restart can pass the old total before the next read), or when the counter went back."""
    keys = ("total", "start", "mono")
    if not prev or any(prev.get(k) is None or cur.get(k) is None for k in keys):
        return None
    if prev["start"] != cur["start"] or cur["mono"] <= prev["mono"] or cur["total"] < prev["total"]:
        return None
    return rate_of(cur["total"] - prev["total"], cur["mono"] - prev["mono"])


# ---- the brokers' ZooKeeper session timeout (contract C24) --------------------------------------

SESSION_KEYS = ("zooKeeperSessionTimeoutMillis", "metadataStoreSessionTimeoutMillis")


def session_timeout_conf(conf) -> dict:
    """A broker's configured metadata-store (ZooKeeper) session timeout from its runtime
    configuration (GET admin/v2/brokers/configuration/runtime): {"seconds", "key", "err"}.

    That endpoint lists every ServiceConfiguration field's raw value as text (BrokerService
    builds it by reflection over the class's declared fields). In Pulsar 4.0.14 (the compose
    image, checked in its bytecode) the broker asks for getMetadataStoreSessionTimeoutMillis(),
    which returns zooKeeperSessionTimeoutMillis (deprecated, default -1) when that is above 0 and
    metadataStoreSessionTimeoutMillis (default 30000) otherwise; this applies the same rule and
    names the key that decided. A version without the deprecated field cannot be overridden by
    it. This is the timeout the broker requests: ZooKeeper may negotiate another one, and decides
    when a session expires; neither is read here. seconds None with err when the value is missing,
    not an integer, or not above 0."""
    if not isinstance(conf, dict):
        return {"seconds": None, "key": None, "err": f"the runtime configuration is not an object: {type(conf).__name__}"}
    vals = {}
    for k in SESSION_KEYS:
        raw = conf.get(k)
        if raw is None:
            continue
        try:
            vals[k] = int(str(raw).strip())
        except ValueError:
            return {"seconds": None, "key": None, "err": f"{k} is {str(raw)[:40]!r}, not an integer"}
    zk, md = vals.get(SESSION_KEYS[0]), vals.get(SESSION_KEYS[1])
    key, ms = (SESSION_KEYS[0], zk) if zk is not None and zk > 0 else (SESSION_KEYS[1], md)
    if ms is None:
        return {"seconds": None, "key": None, "err": f"{SESSION_KEYS[1]} is not in the runtime configuration"}
    if ms <= 0:
        return {"seconds": None, "key": key, "err": f"{key} is {ms}, not a timeout"}
    return {"seconds": ms / 1000 if ms % 1000 else ms // 1000, "key": key, "err": None}


def session_timeout_view(reads: dict, assumed) -> dict:
    """Contract C24: the session timeout the page uses as its ring scale, with its provenance.

    reads: broker label -> {"session": session_timeout_conf(...) or None, "read_at" (wall
    completion of that runtime-configuration read, None if it failed), "error" (that read's)}.
    {"session_timeout" (seconds), "session_timeout_source" ("broker" | "assumed"),
    "session_timeout_key", "session_timeout_read_at", "session_timeout_err"}. "broker" only when at
    least one broker's read gave a value and every broker that gave one gave the same value from
    the same key; read_at is then the oldest of those reads. Otherwise the lab's own setting
    (assumed), with key and read_at None. err: why some or all reads gave no value, or that the
    brokers disagree; None when every listed broker gave the value."""
    ok, errs = {}, []
    for name in sorted(reads):
        r = reads[name] or {}
        s = r.get("session") or {}
        if s.get("seconds") is not None and r.get("read_at") is not None:
            ok[name] = (s["seconds"], s["key"], r["read_at"])
        else:
            errs.append(f"{name}: {s.get('err') or r.get('error') or 'its runtime configuration was not read'}")
    assumed_view = {"session_timeout": assumed, "session_timeout_source": "assumed", "session_timeout_key": None,
                    "session_timeout_read_at": None}
    if not ok:
        return {**assumed_view, "session_timeout_err": "; ".join(errs) or "no broker's runtime configuration read yet"}
    if len({(v, k) for v, k, _ in ok.values()}) > 1:
        said = ", ".join(f"{n}: {k}={v}s" for n, (v, k, _) in ok.items())
        return {**assumed_view, "session_timeout_err": "; ".join([f"the brokers disagree ({said})", *errs])}
    (v, k, _), = {(v, k, 0) for v, k, _ in ok.values()}
    return {"session_timeout": v, "session_timeout_source": "broker", "session_timeout_key": k,
            "session_timeout_read_at": min(at for _, _, at in ok.values()),
            "session_timeout_err": "; ".join(errs) or None}


# ---- container changes between two reads of the ops helper (events) -------------------------------

_NODE = re.compile(r"(bookie|broker|proxy|zookeeper|lab|ops)-(\d+)$")


def node_label(container: str) -> str:
    """A container's label as the fault bench names it: bookie-1, broker-2, proxy-1, zk3."""
    m = _NODE.search(container or "")
    if not m:
        return container
    return f"zk{m[2]}" if m[1] == "zookeeper" else f"{m[1]}-{m[2]}"


def _docker_time(v) -> str | None:
    """Docker's RFC 3339 time, to the second in UTC; None for its zero time or anything unreadable."""
    if not isinstance(v, str) or v.startswith("0001-"):
        return None
    m = re.match(r"(\d{4}-\d\d-\d\d)T(\d\d:\d\d:\d\d)", v)
    return f"{m[2]} UTC" if m else None


def container_changes(prev: list | None, cur: list, faults: list | None, ended: list | None = None) -> list:
    """What changed in the project's containers between two reads of the ops helper, in words: a
    container that stopped, started, was paused or unpaused, restarted, was recreated, appeared or
    went. Facts only: Docker's state, exit code, its own start and finish times, and for one that
    stopped the last line of its log. Whether a fault was active on it comes from the ops helper's
    fault list (faults: None when it was not read; then the message says it is not known), and
    whether one on it ended since the previous read (ended: the faults that ended in between, from
    the helper's history). The first read (prev None) reports nothing: there is nothing to compare with."""
    if prev is None:
        return []
    labels = {f.get("label") for f in faults or [] if isinstance(f, dict)}
    kinds = {f.get("label"): f.get("kind") for f in faults or [] if isinstance(f, dict)}

    done = {f.get("label"): f.get("kind") for f in ended or [] if isinstance(f, dict)}

    def why(label):
        if faults is None:
            return "whether a fault was active on it is not known (the fault list was not read)"
        if label in labels:
            return f"while a {kinds.get(label) or 'fault'} fault the ops helper holds was active on it"
        if label in done:
            return f"as the {done[label] or 'fault'} fault on it ended (since the previous read)"
        return "with no fault on it in the ops helper's fault list"

    def ended(c):
        code, fin = c.get("exit_code"), _docker_time(c.get("finished"))
        bits = [f"exit code {code}" if isinstance(code, int) and not isinstance(code, bool) else "exit code not reported"]
        if c.get("oom_killed") is True:
            bits.append("killed by the kernel for running out of memory")
        bits.append(f"Docker's finish time {fin}" if fin else "finish time not reported")
        tail, log = c.get("log_tail"), ""
        if isinstance(tail, dict):
            exc = [f"{n} ×{k}" for n, k in tail.get("exceptions") or [] if isinstance(n, str) and isinstance(k, int)]
            last = [x for x in tail.get("last") or [] if isinstance(x, str)]
            log = ((f"; exceptions named in its last log lines: {', '.join(exc)}" if exc else
                    "; its last log lines name no exception")
                   + (f"; its last log record: {last[-1]}" if last else ""))
        elif c.get("log_tail_error"):
            log = f"; its log was not read ({c.get('log_tail_error')})"
        return f"({'; '.join(bits)}){log}"

    before = {c.get("name"): c for c in prev if isinstance(c, dict)}
    now = {c.get("name"): c for c in cur if isinstance(c, dict)}
    out = []
    for name in sorted(set(before) | set(now), key=str):
        a, b, label = before.get(name), now.get(name), node_label(name)
        if a is None:
            out.append(f"{label}: a new container appeared ({b.get('status')})")
            continue
        if b is None:
            out.append(f"{label}: its container is no longer listed by Docker (it was {a.get('status')}), {why(label)}")
            continue
        sa, sb = a.get("status"), b.get("status")
        if a.get("id") != b.get("id"):
            out.append(f"{label}: its container was recreated (now {sb}), {why(label)}")
        elif sa != sb:
            if sb in ("exited", "dead"):
                out.append(f"{label}: stopped {ended(b)}, {why(label)}")
            elif sb == "running" and sa == "paused":
                out.append(f"{label}: unpaused, {why(label)}")
            elif sb == "running":
                st = _docker_time(b.get("started"))
                out.append(f"{label}: running again (Docker's start time {st or 'not reported'}), {why(label)}")
            elif sb == "paused":
                out.append(f"{label}: paused, {why(label)}")
            else:
                out.append(f"{label}: Docker now reports it {sb} (was {sa}), {why(label)}")
        elif sb == "running" and a.get("started") != b.get("started"):
            st = _docker_time(b.get("started"))
            out.append(f"{label}: restarted between two reads (Docker's start time {st or 'not reported'}; "
                       f"its last run ended {ended(b)}), {why(label)}")
    return out


def bookie_registry_changes(prev: dict | None, cur: dict | None) -> list:
    """Bookies joining, leaving or switching between writable and read-only in ZooKeeper's registry
    (/ledgers/available and /ledgers/available/readonly), between two successful dumps, in words.
    A registry that was not read (None, or a list that is None) reports nothing."""
    def state(reg):
        if not isinstance(reg, dict) or reg.get("bookies") is None or reg.get("bookies_readonly") is None:
            return None
        out = {x.get("name"): "read-only" for x in reg["bookies_readonly"] if isinstance(x, dict)}
        out.update({x.get("name"): "writable" for x in reg["bookies"] if isinstance(x, dict)})
        return out
    a, b = state(prev), state(cur)
    if a is None or b is None:
        return []
    out = []
    for name in sorted(set(a) | set(b), key=str):
        was, now = a.get(name), b.get(name)
        if was == now:
            continue
        if now is None:
            out.append(f"{name}'s registration left ZooKeeper's bookie registry (it was {was}): BookKeeper "
                       "clients no longer see it as an available bookie")
        elif was is None:
            out.append(f"{name} registered in ZooKeeper's bookie registry as {now}")
        else:
            out.append(f"{name} is now registered {now} (was {was})"
                       + (": it takes no new writes (BookKeeper does this when a disk passes its usage threshold, or "
                          "when an operator sets it)" if now == "read-only" else ""))
    return out
