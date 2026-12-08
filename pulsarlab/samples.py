"""Real messages followed for the map. Pure: no Pulsar, no I/O.

The map draws only messages that really happened. A few each second are picked as they are
sent and followed to the end. The time a dot is drawn moving comes from these measured
timestamps; nothing is generated from rates.

    t_send   the producer called send_async (stamped just before the call)
    t_ack    the producer's callback fired (the broker's receipt, after the ack quorum wrote it)
    t_recv   a consumer received it (its first delivery)
    t_cack   that same delivery's acknowledge() returned; an acknowledgement of a later delivery
             never fills it. Later deliveries are listed in `redeliveries` (at most REDELIVERIES,
             the rest counted in redeliveries_dropped), each with its consumer, t_recv and t_cack.
    acked_delivery  which delivery was acknowledged first (0: the first), null if none was

A sample is a message identity: its epoch, conversation and sequence number, as well as its id.
Ids carry a random per-process prefix, and a delivery updates a sample only when all four
match. A delivery naming a live sample id with another identity is counted, per field that
disagreed (mismatched_fields); what caused it is not measured.

The partition, ledger and entry come from the message id in the receipt. The ensemble is the
one that ledger's metadata, read after the receipt, assigns to the entry, in ensemble order, and
write_set the members the entry is placed on (Qw of them). That is placement: no reading says
which bookies acknowledged or stored the entry. The owner is the partition's owner at the
observer's last reading, not at the instant of the send.

A metadata read that fails is recorded (ensemble_error, ensemble_tries) and retried; the ensemble
stays absent, never empty. A sample is finished when it failed, when its consumer acknowledged it
and its ensemble was read, or when `timeout` seconds pass (then it is marked incomplete with what
was seen, including the last metadata error).

The t_* fields are wall times, for display and correlation. Durations are measured on the
monotonic clock (`clock`): ack_ms, recv_ms and cack_ms (send to receipt, first delivery and its
acknowledgement; each redelivery has its own recv_ms and cack_ms). Pacing, retries, expiry and
the "metadata read after the receipt" test use it too, kept outside the samples, so a wall clock
step neither expires samples, nor reorders a read and a receipt, nor makes a negative latency.

A sample has two stages. reserve() picks a send (pacing only) and keeps its identity as pending:
a pending sample is in no view, is never swept and never finished, and has no t_send. commit()
makes it live with the send's own stamps, taken after the lab's lock and bookkeeping,
immediately before send_async; it is called only once the call was made (after send_async
returned, or from the first event that proves it: the producer's answer, or a delivery, whose
payload carries the same stamps). A send the client refused, or one never made, is dropped
(drop(): counted in `unsent`), never finished. So no sample is finished or published before its
message was sent, and none carries a provisional send time (audit 17 #5).

Each recorder takes the event's own monotonic time (`mono`) from its caller. The producer's answer and a delivery's receipt on entry to their callback (consumer:
before its gate), before any lock; an acknowledgement right after acknowledge() returns. So no
duration counts the lab's lock waits or bookkeeping around its own two stamps. What delayed an
event before its stamp is counted, because the event really was that late: cack_ms includes the
lab's handling of that delivery before acknowledge() was called (its lock waits and bookkeeping)
and the workload's work_ms; and the client library hands each producer's answers, and each
consumer's messages, to one thread in turn, so an answer or a receipt can be stamped late
because the lab was still handling an earlier one (its lock waits included).
Without `mono` a recorder reads the clock itself (callers that hold no lock).
"""

import secrets
import time
from collections import deque

REDELIVERIES = 8  # later deliveries kept per sample


def _finite(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and x == x and x not in (float("inf"), float("-inf"))


class Sampler:
    def __init__(self, per_sec: float, timeout: float = 30.0, keep: int = 600, prefix: str | None = None,
                 clock=time.monotonic):
        self.gap = 1.0 / per_sec if per_sec > 0 else None
        self.timeout, self.clock = timeout, clock
        self.next_mono = None
        self.n = 0
        self.prefix = secrets.token_hex(4) if prefix is None else prefix  # unique per lab process
        self.live: dict[str, dict] = {}
        self.mono: dict[str, dict] = {}  # sample id -> {"send", "ack", "retry"} on the monotonic clock
        self.pending: dict[str, dict] = {}  # reserved, not yet sent: in no view, never swept or finished
        self.unsent = 0  # reserved samples whose message was never sent (dropped, not finished)
        self.finished: deque = deque(maxlen=keep)
        self.mismatched = 0  # deliveries naming a live sample id with another message identity
        self.mismatched_fields = {"epoch": 0, "key": 0, "seq": 0}  # each identity field that disagreed

    def reserve(self, epoch: str | None = None, key: str | None = None, seq: int | None = None,
                mono: float | None = None) -> str | None:
        """A pending id if this send (epoch, conversation key, sequence number; mono: when it was
        picked, on the monotonic clock, for pacing only) should be followed, else None. At most one
        per `gap` seconds of the monotonic clock. Pending until commit() or drop()."""
        mono = self.clock() if mono is None else mono
        if (self.gap is None or (self.next_mono is not None and mono < self.next_mono)
                or len(self.live) + len(self.pending) >= 200):
            return None
        self.next_mono = mono + self.gap
        self.n += 1
        sid = f"s{self.prefix}-{self.n}"
        self.pending[sid] = {"id": sid, "epoch": epoch, "key": key, "seq": seq}
        return sid

    def commit(self, sid: str, now: float, mono: float) -> bool:
        """The pending sample's message was sent, stamped at now (wall) and mono (monotonic) just
        before send_async: it becomes live, and every duration is measured from these stamps.
        Called only after the call was made. False (nothing changes) when sid is not pending: never
        reserved, already committed, or dropped."""
        s = self.pending.pop(sid, None)
        if s is None:
            return False
        s["t_send"] = now
        self.live[sid] = s
        self.mono[sid] = {"send": mono, "ack": None, "retry": None}
        return True

    def drop(self, sid: str) -> bool:
        """The pending sample's message was not sent (the client refused it, or it was never
        handed over): forgotten, counted in `unsent`, never finished. False when not pending."""
        if self.pending.pop(sid, None) is None:
            return False
        self.unsent += 1
        return True

    def pick(self, now: float, epoch: str | None = None, key: str | None = None, seq: int | None = None,
             mono: float | None = None) -> str | None:
        """reserve() and commit() at once, for a caller whose message was already sent at wall time
        now (mono: the send's own monotonic stamp). The lab's producer never uses it: it reserves
        before the send and commits after it."""
        mono = self.clock() if mono is None else mono
        sid = self.reserve(epoch, key, seq, mono=mono)
        if sid:
            self.commit(sid, now, mono)
        return sid

    def _match(self, sid: str, epoch, key, seq, sent=None) -> dict | None:
        """The live sample sid if its identity is (epoch, key, seq). A pending one with that
        identity is committed first with sent = (wall, mono), the stamps its payload carries (the
        delivery proves the message was sent), when both are finite numbers; else None."""
        s = self.live.get(sid)
        pend = s is None
        s = self.pending.get(sid) if pend else s
        if s is None:
            return None
        wrong = [f for f, got in (("epoch", epoch), ("key", key), ("seq", seq)) if s.get(f) is None or s[f] != got]
        if wrong:
            self.mismatched += 1
            for f in wrong:
                self.mismatched_fields[f] += 1
            return None
        if pend:
            t, m = sent if isinstance(sent, (tuple, list)) and len(sent) == 2 else (None, None)
            if not (_finite(t) and _finite(m)):
                return None
            self.commit(sid, t, m)
            s = self.live[sid]
        return s

    def sent(self, sid: str, **kw):
        s = self.live.get(sid) or self.pending.get(sid)
        if s is not None:
            s.update(kw)

    def acked(self, sid: str, now: float, ok: bool, result: str, mono: float | None = None, **kw):
        """The producer's answer arrived at now (mono: the same instant, monotonic)."""
        s = self.live.get(sid)
        if s is None:
            return
        m = self.mono[sid]
        m["ack"] = self.clock() if mono is None else mono
        s.update(kw, t_ack=now, ack_ms=(m["ack"] - m["send"]) * 1000, result=result)
        if not ok:
            self._finish(sid, "failed")

    def received(self, sid: str, now: float, consumer: str, epoch: str, key: str, seq: int,
                 mono: float | None = None, sent=None) -> int | None:
        """A delivery of the sampled message, received at now (mono: the same instant, monotonic):
        its number (0 for the first), or None if no live sample has this id and identity. sent:
        the payload's own send stamps (wall, mono), which commit a still pending sample (_match)."""
        s = self._match(sid, epoch, key, seq, sent)
        if s is None:
            return None
        ms = ((self.clock() if mono is None else mono) - self.mono[sid]["send"]) * 1000
        if "t_recv" not in s:
            s.update(t_recv=now, recv_ms=ms, consumer=consumer)
            return 0
        n = s["redelivered"] = s.get("redelivered", 0) + 1
        later = s.setdefault("redeliveries", [])
        if len(later) < REDELIVERIES:
            later.append({"n": n, "consumer": consumer, "t_recv": now, "recv_ms": ms, "t_cack": None, "cack_ms": None})
        else:
            s["redeliveries_dropped"] = s.get("redeliveries_dropped", 0) + 1
        return n

    def consumer_acked(self, sid: str, delivery: int, now: float, mono: float | None = None):
        """Delivery number `delivery` (from received()) was acknowledged at now (mono: the same
        instant, monotonic: when acknowledge() returned)."""
        s = self.live.get(sid)
        if s is None:
            return
        ms = ((self.clock() if mono is None else mono) - self.mono[sid]["send"]) * 1000
        if delivery == 0:
            s.update(t_cack=now, cack_ms=ms)
        else:
            for d in s.get("redeliveries") or []:
                if d["n"] == delivery:
                    d.update(t_cack=now, cack_ms=ms)
        if s.get("acked_delivery") is None:
            s["acked_delivery"] = delivery
        self._maybe_done(sid)

    def need_ensemble(self) -> dict:
        """ledger id -> (latest receipt among its samples, on the monotonic clock, [(sample id,
        entry id)]), for samples whose ensemble is not read yet and whose last failed read is due
        for a retry. Metadata whose read started after that receipt covers every entry listed."""
        out: dict = {}
        mono = self.clock()
        for sid, s in self.live.items():
            m = self.mono[sid]
            if s.get("ledger") is not None and "ensemble" not in s and m["ack"] is not None and (
                    m["retry"] is None or m["retry"] <= mono):
                t, xs = out.get(s["ledger"], (m["ack"], []))
                xs.append((sid, s["entry"]))
                out[s["ledger"]] = (max(t, m["ack"]), xs)
        return out

    def set_ensemble(self, sid: str, ensemble: list, write_set: list | None, source: str, read_at: float):
        """The entry's ensemble (ordered) and write set, from ledger metadata read at read_at."""
        s = self.live.get(sid)
        if s is not None and ensemble:
            s.update(ensemble=list(ensemble), write_set=write_set, ensemble_from=source, ensemble_read_at=read_at,
                     ensemble_error=None)
            self._maybe_done(sid)

    def ensemble_failed(self, sid: str, error: str, retry_in: float = 2.0):
        """A metadata read for this sample failed: say so, and try again after retry_in seconds."""
        s = self.live.get(sid)
        if s is not None:
            s.update(ensemble_error=error, ensemble_tries=s.get("ensemble_tries", 0) + 1)
            self.mono[sid]["retry"] = self.clock() + retry_in

    def sweep(self):
        """Finish every sample older than `timeout` (monotonic) as incomplete."""
        mono = self.clock()
        for sid in list(self.live):
            if mono - self.mono[sid]["send"] > self.timeout:
                self._finish(sid, "incomplete")

    def take(self) -> list:
        out = list(self.finished)
        self.finished.clear()
        return out

    def _maybe_done(self, sid):
        s = self.live[sid]
        if s.get("acked_delivery") is not None and "ensemble" in s:
            self._finish(sid, "complete")

    def _finish(self, sid, status):
        s = self.live.pop(sid)
        self.mono.pop(sid, None)
        s["status"] = status
        self.finished.append(s)
