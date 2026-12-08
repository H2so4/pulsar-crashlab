"""The conversation workload and its delivery ledger. Pure: no Pulsar, no I/O.

A chat system's contract is per conversation: every message of a conversation is delivered,
and in the order it was written. The workload is shaped to test that:

- N conversations with Zipf-skewed activity (a few are busy, most are quiet), from a seed.
- Each conversation has one writer: producer i of P writes conversations c with c % P == i.
  Sequence numbers are per conversation, assigned when the send is attempted.
- The message key is the conversation id, so Key_Shared and partition routing keep a
  conversation together.

Every message passes through states, tracked per conversation:

    attempted -> acked | rejected | ambiguous     (producer side)
    received -> processed                         (consumer side)

rejected:  the client refused it before it left (queue full, producer closed). Delivering it
           anyway is an anomaly.
ambiguous: the send failed after it may have reached the broker (a timeout, a broken
           connection). Whether the broker stored it is not observed here; only whether a
           consumer received it is. An application retrying it would produce a duplicate.

The only evidence the ledger holds is what the clients saw: send answers and deliveries.
It never claims a message was or was not stored, only delivered or not observed delivered.
Loss is claimed only by reconcile(), after draining: an acked message never received.

Memory is bounded. Sequence numbers are kept as ranges, so in-order traffic costs nothing
per message and a gap costs one range. All ranges of an epoch together are capped at
MAX_RUNS; past that the ledger stops tracking message identities, says from which attempt
on, and every reconciliation of the epoch is inconclusive. Caveats are capped at MAX_CAVEATS,
the newest kept, with a count of those dropped.

Order is scored two ways, never mixed: `reordered` counts messages whose first delivery came
after a later message of the conversation (the contract's order); `dup_reordered` counts
repeated deliveries that also came after a later message (at-least-once redelivery).
"""

import bisect
import contextlib
import math
import random
from collections import deque

REJECTED_RESULTS = {"ProducerQueueIsFull", "AlreadyClosed", "ProducerBlockedQuotaExceededError",
                    "ProducerBlockedQuotaExceededException", "MessageTooBig", "InvalidMessage",
                    "ProducerNotInitialized", "rejected"}
ZIPF_S = 1.1  # a handful of busy conversations, a long quiet tail
EXAMPLES = 8  # message ids kept per finding, for the report
MAX_RUNS = 250_000  # ranges of sequence numbers one epoch may hold (about 20 MB); then identities stop
RECONCILE_STEP = 20_000  # ranges classified per hold of the caller's lock, also within one conversation
MAX_CAVEATS = 20  # caveats kept per epoch (the newest); older ones are counted as dropped


def conv_id(n: int) -> str:
    return f"conv-{n:06d}"


def classify_failure(result: str) -> str:
    """'rejected' if the message never left the client, else 'ambiguous'."""
    return "rejected" if result.split(".")[-1] in REJECTED_RESULTS else "ambiguous"


class Picker:
    """Picks which conversation a producer writes next: Zipf over its own slice, seeded."""

    def __init__(self, seed: int, producer: int):
        self.rng = random.Random(f"{seed}:{producer}")
        self.producer = producer
        self._cum, self._key = [], None

    def pick(self, conversations: int, producers: int) -> int | None:
        """Conversation index for producer number `producer` (0-based) of `producers`, or None if
        this producer has no slice (it is being removed)."""
        if not 0 <= self.producer < producers:
            return None
        size = len(range(self.producer, conversations, producers))
        if size == 0:
            return None
        if self._key != (conversations, producers):
            w, acc = [1 / (r + 1) ** ZIPF_S for r in range(size)], 0.0
            self._cum = [acc := acc + x for x in w]
            self._key = (conversations, producers)
        rank = bisect.bisect(self._cum, self.rng.random() * self._cum[-1])
        return min(rank, size - 1) * producers + self.producer

    def size(self) -> int:
        """A message size in bytes: log-normal around 400 B, like chat text with some metadata."""
        return int(min(16384, max(32, self.rng.lognormvariate(math.log(400), 0.7))))


class Intervals:
    """A set of positive integers as sorted, disjoint, non-adjacent ranges [lo, hi]."""

    __slots__ = ("lo", "hi", "n")

    def __init__(self):
        self.lo: list[int] = []
        self.hi: list[int] = []
        self.n = 0  # how many numbers

    def __contains__(self, s: int) -> bool:
        i = bisect.bisect_right(self.lo, s) - 1
        return i >= 0 and s <= self.hi[i]

    def __len__(self) -> int:
        return self.n

    def runs(self) -> list[tuple[int, int]]:
        return list(zip(self.lo, self.hi))

    def span(self, lo: int, hi: int) -> list[tuple[int, int]]:
        """The ranges that meet [lo, hi], clipped to it: work proportional to what is returned."""
        i, j = bisect.bisect_left(self.hi, lo), bisect.bisect_right(self.lo, hi)
        return clip(list(zip(self.lo[i:j], self.hi[i:j])), lo, hi)

    def bound(self, lo: int, step: int) -> int | None:
        """The highest hi such that [lo, hi] meets at most `step` ranges, or None if every range
        from lo on fits."""
        i = bisect.bisect_left(self.hi, lo) + step
        return self.lo[i] - 1 if i < len(self.lo) else None

    def add(self, s: int) -> int | None:
        """Add s. None if it was already present, else how the number of ranges changed (-1, 0, 1)."""
        lo, hi = self.lo, self.hi
        i = bisect.bisect_right(lo, s) - 1
        if i >= 0 and s <= hi[i]:
            return None
        left = i >= 0 and hi[i] == s - 1
        right = i + 1 < len(lo) and lo[i + 1] == s + 1
        self.n += 1
        if left and right:
            hi[i] = hi[i + 1]
            del lo[i + 1], hi[i + 1]
            return -1
        if left:
            hi[i] = s
        elif right:
            lo[i + 1] = s
        else:
            lo.insert(i + 1, s)
            hi.insert(i + 1, s)
            return 1
        return 0


# Range arithmetic on sorted lists of (lo, hi), inclusive.
def merged(*lists) -> list[tuple[int, int]]:
    out: list = []
    for a, b in sorted(r for rs in lists for r in rs):
        if out and a <= out[-1][1] + 1:
            out[-1] = (out[-1][0], max(out[-1][1], b))
        else:
            out.append((a, b))
    return out


def minus(a: list, b: list) -> list[tuple[int, int]]:
    """The numbers of a that are not in b (both sorted and disjoint)."""
    out, j = [], 0
    for lo, hi in a:
        while j < len(b) and b[j][1] < lo:
            j += 1
        k, cur = j, lo
        while k < len(b) and b[k][0] <= hi:
            if b[k][0] > cur:
                out.append((cur, b[k][0] - 1))
            cur = max(cur, b[k][1] + 1)
            k += 1
        if cur <= hi:
            out.append((cur, hi))
    return out


def both(a: list, b: list) -> list[tuple[int, int]]:
    return minus(a, minus(a, b))


def clip(rs: list, lo: int, hi: int) -> list[tuple[int, int]]:
    return [(max(a, lo), min(b, hi)) for a, b in rs if b >= lo and a <= hi]


def count(rs: list) -> int:
    return sum(b - a + 1 for a, b in rs)


def ids(cid: str, rs: list, room: int) -> list[str]:
    out: list[str] = []
    for a, b in rs:
        for s in range(a, min(b, a + room - len(out) - 1) + 1):
            out.append(f"{cid}#{s}")
        if len(out) >= room:
            break
    return out


EMPTY = Intervals()


SETS = ("rejected", "ambiguous", "received", "processed", "reordered_s", "dup_s", "dup_late_s", "dup_proc_s")


class Conversation:
    """One conversation's messages by sequence number. reordered_s: first delivered after a later
    message; dup_s: delivered more than once; dup_late_s: a repeated delivery came after a later
    message; dup_proc_s: processed more than once."""
    __slots__ = ("next_seq", "unacked", "max_recv", "reordered", *SETS)

    def __init__(self):
        self.next_seq = 1
        self.unacked: set = set()  # attempted, no callback yet (bounded by the producers' queues)
        for k in SETS:  # replaced by their own Intervals on first use
            setattr(self, k, EMPTY)
        self.max_recv = 0
        self.reordered = 0

    def failed_kind(self, s: int) -> str | None:
        return "rejected" if s in self.rejected else "ambiguous" if s in self.ambiguous else None

    def acked(self, s: int) -> bool:
        return s < self.next_seq and s not in self.unacked and self.failed_kind(s) is None

    def runs(self) -> int:
        return sum(len(getattr(self, k).lo) for k in SETS)

    def bound(self, lo: int, step: int) -> int:
        """The end of the next chunk from lo: at most `step` ranges of each set, up to the last
        sequence number attempted."""
        his = [b for k in SETS if (b := getattr(self, k).bound(lo, step)) is not None]
        return min([self.next_seq - 1, *his])


# What Ledger.received returns for a delivery it checked: a subset of these (empty: a first
# delivery, in order). Anything else ("foreign", "untracked", or a flag added later) means the
# delivery was not checked for anomalies: unclassified (contract C31).
CHECKED_FLAGS = frozenset({"dup", "dup_reorder", "reorder"})


def classified(flags: frozenset) -> bool:
    """Whether Ledger.received checked this delivery for duplicates and order (contract C31)."""
    return flags <= CHECKED_FLAGS


class Ledger:
    """Every message of one workload epoch, per conversation."""

    def __init__(self, epoch: str, max_runs: int = MAX_RUNS):
        self.epoch = epoch
        self.convs: dict[str, Conversation] = {}
        self.n = dict.fromkeys(("attempted", "acked", "rejected", "ambiguous", "received", "processed",
                                "dup_deliveries", "dup_processed", "reordered", "dup_reordered", "foreign",
                                "acked_received", "pending", "untracked", "unclassified", "unreadable"), 0)
        self.max_runs, self.runs = max_runs, 0
        self.untracked_from: int | None = None  # attempt number from which identities are not tracked
        self.caveats: deque = deque(maxlen=MAX_CAVEATS)  # what the caller knows weakens this epoch's findings
        self.caveats_dropped = 0

    def caveat(self, text: str):
        """Record what weakens this epoch's findings; past MAX_CAVEATS the oldest is dropped and counted."""
        if len(self.caveats) == self.caveats.maxlen:
            self.caveats_dropped += 1
        self.caveats.append(text)

    @property
    def complete(self) -> bool:
        return self.untracked_from is None

    def coverage(self) -> dict:
        return {"complete": self.complete, "max_runs": self.max_runs, "runs": self.runs,
                "untracked_from_attempt": self.untracked_from}

    def conv(self, cid: str) -> Conversation:
        c = self.convs.get(cid)
        if c is None:
            c = self.convs[cid] = Conversation()
        return c

    def _add(self, c: Conversation, attr: str, s: int) -> bool:
        """Add s to one of c's sets; False if it was there. Past MAX_RUNS identities stop."""
        x = getattr(c, attr)
        if x is EMPTY:
            x = Intervals()
            setattr(c, attr, x)
        d = x.add(s)
        if d is None:
            return False
        self.runs += d
        if self.runs > self.max_runs and self.complete:
            self.untracked_from = self.n["attempted"]
        return True

    # producer side
    def attempt(self, cid: str) -> int:
        c = self.conv(cid)
        s, c.next_seq = c.next_seq, c.next_seq + 1
        c.unacked.add(s)
        self.n["attempted"] += 1
        self.n["pending"] += 1
        return s

    def acked(self, cid: str, s: int):
        c = self.convs.get(cid)
        if c is None or s not in c.unacked:
            return
        c.unacked.discard(s)
        self.n["pending"] -= 1
        self.n["acked"] += 1
        if s in c.received:
            self.n["acked_received"] += 1

    def failed(self, cid: str, s: int, kind: str):
        c = self.convs.get(cid)
        if c is None or s not in c.unacked:
            return
        c.unacked.discard(s)
        self.n["pending"] -= 1
        self.n[kind] += 1
        if self.complete:
            self._add(c, kind, s)

    # consumer side
    def received(self, epoch: str, cid: str, s: int) -> frozenset:
        """What this delivery shows, each finding on its own: 'dup' (delivered before), 'reorder'
        (its first delivery, after a later message of the conversation), 'dup_reorder' (a repeated
        delivery, after a later message), 'foreign' (an earlier epoch: drained, not scored),
        'untracked' (past the accounting limit). Empty: a first delivery, in order.

        Every delivery this did not check for anomalies (not classified(), whatever the reason)
        counts in n["unclassified"] (contract C31b), so the epoch's anomaly totals are known to
        be lower bounds whenever it is above 0."""
        got = self._received(epoch, cid, s)
        if not classified(got):
            self.n["unclassified"] += 1
        return got

    def unchecked(self):
        """A delivery the caller could not hand to received() at all (its payload unreadable):
        not checked for anomalies, so unclassified (C31b); its identity is unknown, so it could
        have been any message of the epoch (reconcile is then inconclusive)."""
        self.n["unclassified"] += 1
        self.n["unreadable"] += 1

    def _received(self, epoch: str, cid: str, s: int) -> frozenset:
        if epoch != self.epoch or cid not in self.convs:
            self.n["foreign"] += 1
            return frozenset({"foreign"})
        if not self.complete:
            self.n["untracked"] += 1
            return frozenset({"untracked"})
        c = self.convs[cid]
        late = s < c.max_recv
        if not self._add(c, "received", s):
            self.n["dup_deliveries"] += 1
            self._add(c, "dup_s", s)
            if late:
                self.n["dup_reordered"] += 1
                self._add(c, "dup_late_s", s)
            return frozenset({"dup", "dup_reorder"} if late else {"dup"})
        self.n["received"] += 1
        if c.acked(s):
            self.n["acked_received"] += 1
        if late:
            c.reordered += 1
            self.n["reordered"] += 1
            self._add(c, "reordered_s", s)
            return frozenset({"reorder"})
        c.max_recv = s
        return frozenset()

    def processed(self, epoch: str, cid: str, s: int):
        if epoch != self.epoch or cid not in self.convs or not self.complete:
            return
        c = self.convs[cid]
        if self._add(c, "processed", s):
            self.n["processed"] += 1
        else:
            self.n["dup_processed"] += 1
            self._add(c, "dup_proc_s", s)

    # totals and reconciliation
    def pending(self) -> int:
        return self.n["pending"]

    def unreceived(self) -> int | None:
        """Acked messages not received yet: acked minus those both acked and received, so a
        delivery that beats its own send callback never counts. None past the accounting limit."""
        return self.n["acked"] - self.n["acked_received"] if self.complete else None

    def unprocessed(self) -> int | None:
        return self.n["received"] - self.n["processed"] if self.complete else None

    def totals(self) -> dict:
        """The epoch's counts. Classification coverage (contract C31b): unclassified, the
        deliveries of this epoch's consumers that the anomaly classifier did not check (an earlier
        epoch's or an unknown conversation's message, past the accounting limit, an unreadable
        payload); classification_complete, true only when there is none: dup_deliveries,
        reordered and dup_reordered are exact then, and lower bounds otherwise.
        identity_complete (contract C37): true only when every delivery of the epoch was
        identified, i.e. none had an unreadable payload (a foreign delivery is identified, as
        foreign). Without it, a message not observed delivered may be one of the unidentified
        deliveries, so loss is never established."""
        return {**self.n, "conversations": len(self.convs), "unreceived": self.unreceived(),
                "unprocessed": self.unprocessed(), "coverage": self.coverage(),
                "classification_complete": self.n["unclassified"] == 0,
                "identity_complete": self.identity_complete}

    @property
    def identity_complete(self) -> bool:
        """Contract C37: every delivery of the epoch was identified (no unreadable payload)."""
        return self.n["unreadable"] == 0

    def mark(self) -> dict:
        """Where every conversation stands now. Messages attempted after this are in its window."""
        return {"epoch": self.epoch, "next": {cid: c.next_seq for cid, c in self.convs.items()}, "n": dict(self.n)}

    def reconcile(self, drained: bool, why_not: str = "", since: dict | None = None, keep: int = 0,
                  lock=None) -> dict:
        """Classify every message of the epoch. `drained`: sending stopped, no callback pending and
        the subscription caught up (the transport drain finished). Without it, missing messages are
        'not received yet', not lost. Loss (a 'loss' finding) needs drained, the
        accounting complete and identity_complete (contract C37): with unidentified deliveries,
        an acked message not observed delivered may be one of them ('missing').

        since: a mark(); the report then also counts the messages attempted after it ("window"),
        with up to `keep` ids of those never received or never answered. A mark of another epoch
        means the whole of this epoch is the window (the workload restarted after the mark). Every
        window count is of message identities attempted after the mark, never of deliveries that
        merely happened after it.

        lock: held while reading the ledger, released after about RECONCILE_STEP ranges, within
        a conversation too, so a large epoch or one huge conversation never blocks the callers
        that record traffic for long. Each chunk is classified as it stands when it is read."""
        lock = lock or contextlib.nullcontext()
        same = since is not None and since["epoch"] == self.epoch
        start = since["next"] if same else {}
        w = dict.fromkeys(WINDOW_COUNTS, 0)
        keys: dict = {"not_received": [], "unanswered": []}
        acc = {"lost": 0, "lost_ex": [], "amb_in": 0, "amb_out": 0, "rej_in": 0, "rej_ex": [], "unproc": 0,
               "unproc_ex": [], "reconv": [], "keys_seen": {"not_received": 0, "unanswered": 0}}
        with lock:
            cids = list(self.convs) if self.complete else []  # past the limit, identities say nothing
        i, lo = 0, 1  # the next conversation, and the first sequence number of it not classified yet
        step = max(1, RECONCILE_STEP // len(SETS))
        while i < len(cids):
            with lock:
                work = 0
                while i < len(cids) and work < RECONCILE_STEP:
                    c = self.convs[cids[i]]
                    hi = c.bound(lo, step)
                    if lo == 1 and c.reordered:
                        acc["reconv"].append(cids[i])
                    if hi >= lo:
                        work += self._classify(cids[i], c, lo, hi, start.get(cids[i], 1), w, keys, keep, acc)
                    work += 1
                    if hi >= c.next_seq - 1:
                        i, lo = i + 1, 1
                    else:
                        lo = hi + 1
        with lock:
            n, totals, complete, coverage = dict(self.n), self.totals(), self.complete, self.coverage()
            identified = self.identity_complete
            caveats, caveats_dropped = list(self.caveats), self.caveats_dropped
        findings = []
        if not complete:
            gap = (f"delivery accounting reached its limit of {self.max_runs} sequence ranges at attempt "
                   f"{self.untracked_from}; message identities are not tracked from there, so loss, "
                   "ambiguous sends and processing are not assessed for this epoch")
            why_not = f"{why_not}; {gap}" if why_not else gap
            findings.append(("coverage", gap, []))
            acc["unproc"] = None
        # C37: loss only when the drain finished, identities are tracked and every delivery was
        # identified; an unidentified delivery may have been any message not observed delivered
        established = drained and complete and identified
        unidentified = (f"; {n['unreadable']} deliveries could not be identified, so they may be any of these"
                        if not identified else "")
        if acc["lost"]:
            findings.append(("loss" if established else "missing",
                             f"{acc['lost']} acked messages "
                             + ("were never delivered" if established else
                                "were not observed delivered" + unidentified if drained else
                                "not received yet" + unidentified),
                             acc["lost_ex"]))
        # C31b: with deliveries the classifier did not check, its counts are lower bounds
        least = "at least " if n["unclassified"] else ""
        unchecked = (f" ({n['unclassified']} deliveries not checked for duplicates or order)"
                     if n["unclassified"] else "")
        if n["reordered"] or n["dup_reordered"]:
            where = f" in {len(acc['reconv'])} conversations" if complete else ""
            findings.append(("order", f"{least}{n['reordered']} messages{where} were first delivered after a later "
                                      "message of the same conversation (this decides the order verdict); "
                                      f"{least}{n['dup_reordered']} repeated deliveries also arrived after a later "
                                      f"message (redeliveries: reported, not part of the verdict){unchecked}",
                             acc["reconv"][:EXAMPLES]))
        if acc["rej_in"]:
            findings.append(("anomaly", f"{acc['rej_in']} messages the client rejected were delivered anyway",
                             acc["rej_ex"]))
        if n["dup_deliveries"]:
            findings.append(("duplicates", f"{least}{n['dup_deliveries']} deliveries repeated a message already "
                                           f"delivered (at-least-once); {n['dup_processed']} were processed "
                                           f"again{unchecked}", []))
        if acc["amb_in"] or acc["amb_out"]:
            findings.append(("ambiguous", f"{acc['amb_in'] + acc['amb_out']} sends failed after possibly reaching "
                                          f"the broker: {acc['amb_in']} were delivered, {acc['amb_out']} were not "
                                          f"observed delivered{'' if drained else ' yet'} (whether the broker "
                                          "stored them is not observed)", []))
        if acc["unproc"] and complete:
            findings.append(("unprocessed", f"{acc['unproc']} messages were received but not processed"
                                            f"{'' if drained else ' yet'}", acc["unproc_ex"]))
        if n["unclassified"]:
            findings.append(("classification",
                             f"{n['unclassified']} deliveries were not checked for duplicates or order "
                             f"({n['foreign']} of an earlier epoch or an unknown conversation, {n['untracked']} past "
                             f"the accounting limit, {n['unreadable']} with an unreadable payload): the duplicate "
                             "and order counts are lower bounds", []))
        if n["unreadable"]:
            gap = (f"{n['unreadable']} deliveries had an unreadable payload: which messages they were is not "
                   "known, so they may be any message of this epoch")
            why_not = f"{why_not}; {gap}" if why_not else gap
        if not n["attempted"]:
            why_not = why_not or "no message was sent in this epoch"
        if not drained or not complete or not n["attempted"] or n["unreadable"]:
            verdict = "inconclusive"
        elif acc["lost"] or acc["rej_in"] or n["reordered"]:
            verdict = "violated"
        else:
            verdict = "held"
        # processing.complete: true only when every delivery was identified and processed; an
        # unidentified delivery was not processed as any message, so "every received message
        # was processed" is not established (null) unless an identified one is known unprocessed
        proc_done = None if not complete else False if acc["unproc"] else True if identified else None
        out = {"epoch": self.epoch, "drained": drained, "identity_complete": identified, "why_not": why_not, "verdict": verdict,
               "totals": totals, "coverage": coverage, "caveats": caveats, "caveats_dropped": caveats_dropped,
               "processing": {"complete": proc_done, "unprocessed": acc["unproc"]},
               "findings": [{"kind": k, "text": t, "examples": e} for k, t, e in findings]}
        if since is not None:
            dropped = sum(acc["keys_seen"][k] - len(v) for k, v in keys.items())
            if not complete:
                w.update(dict.fromkeys(WINDOW_COUNTS, None))
            # unreadable: the epoch's unidentified deliveries (not attributable to the window, since
            # which messages they were is unknown), so the window alone carries C41's identity inputs
            out["window"] = {**w, "from": "mark" if same else "epoch start", "drained": drained,
                             "identity_complete": identified, "unreadable": n["unreadable"],
                             "keys": keys, "keys_dropped": dropped}
        return out

    @staticmethod
    def _classify(cid: str, c: Conversation, lo: int, hi: int, first: int, w: dict, keys: dict, keep: int,
                  acc: dict) -> int:
        """Classify sequence numbers lo..hi of one conversation (hi <= its last attempt); `first`:
        the first one in the window. How many ranges it read."""
        got, rej, amb = c.received.span(lo, hi), c.rejected.span(lo, hi), c.ambiguous.span(lo, hi)
        unacked = [(s, s) for s in sorted(c.unacked) if lo <= s <= hi]
        lost = minus([(lo, hi)], merged(got, rej, amb, unacked))
        acc["lost"] += count(lost)
        acc["lost_ex"] += ids(cid, lost, EXAMPLES - len(acc["lost_ex"]))
        amb_in = count(both(amb, got))
        acc["amb_in"], acc["amb_out"] = acc["amb_in"] + amb_in, acc["amb_out"] + count(amb) - amb_in
        rej_in = both(rej, got)
        acc["rej_in"] += count(rej_in)
        acc["rej_ex"] += ids(cid, rej_in, EXAMPLES - len(acc["rej_ex"]))
        proc = c.processed.span(lo, hi)
        unproc = minus(got, proc)
        acc["unproc"] += count(unproc)
        acc["unproc_ex"] += ids(cid, unproc, EXAMPLES - len(acc["unproc_ex"]))
        read = len(got) + len(rej) + len(amb) + len(unacked) + len(proc)
        a = max(first, lo)
        if a > hi:
            return read
        w["attempted"] += hi - a + 1
        for k, rs in (("unanswered", clip(unacked, a, hi)), ("not_received", clip(lost, a, hi))):
            m = count(rs)
            w["unanswered" if k == "unanswered" else "acked_not_received"] += m
            acc["keys_seen"][k] += m
            keys[k] += ids(cid, rs, keep - len(keys[k]))
        amb_w = clip(amb, a, hi)
        amb_w_in = count(both(amb_w, got))
        w["ambiguous_delivered"] += amb_w_in
        w["ambiguous_not_delivered"] += count(amb_w) - amb_w_in
        w["rejected_delivered"] += count(clip(rej_in, a, hi))
        for k, attr in WINDOW_SETS.items():
            rs = getattr(c, attr).span(a, hi)
            w[k] += count(rs)
            read += len(rs)
        return read


# Window counts: message identities attempted after the mark. The *_messages and reordered counts
# are of messages, not deliveries (a message delivered three times is one dup_message).
WINDOW_SETS = {"reordered": "reordered_s", "dup_messages": "dup_s", "dup_reordered_messages": "dup_late_s",
               "dup_processed_messages": "dup_proc_s"}
WINDOW_COUNTS = ("attempted", "unanswered", "acked_not_received", "ambiguous_delivered", "ambiguous_not_delivered",
                 "rejected_delivered", *WINDOW_SETS)
