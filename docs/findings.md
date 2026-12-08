# Findings

Observed on pulsar-crashlab (named pulsar-lab when these runs were made): one machine,
docker compose, Pulsar 4.0.14, 2 brokers, 3 bookies (E=Qw=Qa=2), 3 ZooKeeper members,
session timeout 30 s. Single-machine mechanism evidence: it shows how Pulsar behaves, not
how fast or how available it is on real hardware. n is the number of trials; one trial
shows that something can happen, not how often.

## Status: superseded, to be repeated

The three observations below were made on 2026-12-06, before an audit of the lab's
instrumentation and the fixes that followed it (2026-12-07). They are kept as leads, not
as findings, because:

- **No evidence is retained.** They were not guided runs and no run record, run id or raw
  reading was kept, so none of the numbers below can be checked against its source.
- **The observer could change what it observed.** At the time it read topic stats and
  internal stats from the owning broker. In Pulsar 4.0.14 those calls can make a broker
  acquire an unowned bundle, so ownership changes and takeover times seen then may include
  the observer's own effect. The observer now reads only what cannot move ownership.
- **The health checks wrote to the cluster.** Compose's bookie check ran `bookiesanity`
  (a ledger and entries every few seconds) and the broker check called `/brokers/health`
  (a producer, a reader and a message), adding sessions, ledgers and traffic to what was
  measured. The checks are now passive.
- **The delivery accounting had gaps.** The drain had no producer barrier, an unread
  backlog could pass for an empty one, and "ambiguous, not received" was reported as
  "not stored". Each is fixed; a delivery result from before the fixes is not a contract
  result.

Each section says what may still be said, and what was claimed then but is not supported.
None is to be cited until it is repeated as a guided run with its record kept.

## A broker that lost its ZooKeeper session kept its bundles without their locks (n=1)

Observed 2026-12-07 after the guided `isolation` run (run 20261207-110555-3bc3, broker-1 cut
off from ZooKeeper with iptables DROP for about 75 s, then restored). Evidence (log excerpts
in [evidence/2026-12-07-stale-ownership.md](evidence/2026-12-07-stale-ownership.md)): both
brokers' logs, the ownership znode in ZooKeeper, each broker's `ownedNamespaces` and its
`/metrics`.

**Status: unverified hypothesis.** Only the log lines in the evidence file were kept. The
ownership znode, each broker's `ownedNamespaces` and `/metrics`, the clients' view and the
run record of the moments below were read at the time but not saved, so every statement
here that rests on them (marked *not retained*) cannot be checked against its source. The
account is kept as it was written, as the hypothesis to test; it is not to be cited as a
finding until a repeat keeps those readings (a guided run with its record, and the raw
`dump`, `ownedNamespaces` and `/metrics` replies).

What happened, in order, as written at the time (broker log times, UTC):

1. 11:06:12 broker-1's metadata connection was lost; 11:06:39 its session was lost
   (`SessionLost`). ZooKeeper deleted the session's ephemeral nodes, which include the
   ownership lock of every bundle broker-1 held (`/namespace/lab/demo/<range>`).
2. 11:07:27, after the restore, broker-1 reconnected with a new session and logged
   "Successfully re-acquired missing lock" for its broker registration
   (`/loadbalance/brokers/...`) only. Nothing was logged for its bundle locks, and its
   `ownedNamespaces` still listed those bundles as its own: the claim came from its local
   ownership cache, not from a lock.
3. Clients connected to broker-1 kept producing and consuming normally, so nothing looked
   wrong. The run's recovery check (which then asked each broker what it owns) passed.
4. 11:09:53, when the lab's clients restarted and looked the topic up again, broker-2
   acquired the locks of the same bundles ("Acquired resource lock on
   /namespace/lab/demo/0xb0000000_0xc0000000", ...). The znode's `ephemeralOwner` was
   broker-2's session (*not retained*: the znode read was not saved; the log shows broker-2
   acquiring the locks).
5. Both brokers then had every partition loaded (each listed them in `/metrics`) and served
   clients for them (*not retained*: neither broker's `/metrics` nor any client reading of
   who served which partition was saved, so "every partition" and "served" are unverified).
   From 11:09:59 they alternately created a new ledger for the same partition and fenced
   the other's ("Created ledger N after closed null", "Error updating cursor ... Ledger has
   been fenced"): about 75 ledgers each in five seconds for partition 0, and the fight
   resumed whenever a client reconnected to the other broker (only the first four
   `LedgerFencedException` lines of each broker are kept; the count of 75, the
   alternation and the resumption on reconnect are *not retained*).
6. Restarting broker-1 cleared its cache; afterwards every claim matched its lock.

What the kept log lines support: broker-1 lost its session and logged re-acquiring its
broker registration lock but no bundle lock; about two minutes later broker-2 acquired the
locks of lab/demo bundles; within seconds both brokers logged `LedgerFencedException` while
closing ledgers. Hypothesis, unverified until repeated with saved readings: in Pulsar
4.0.14 with the default (modular) load manager, a broker whose ZooKeeper session expires
while it stays up can keep serving its bundles after it reconnects, without holding their
locks, until something makes another broker acquire them; then two brokers serve the same
topics and fence each other's ledgers. It does not always happen: in the repeat (run
20261207-112105-052b, broker-2 isolated the same way) broker-2 logged "Successfully re-acquired
missing lock" for every bundle on reconnecting, and the lab's lock check confirmed each
claim. The failed case differed in its reconnect: broker-1 logged two `Reconnected` events
eight seconds apart, a leader-election "Failure when processing session event", and
"Ignoring ZooKeeper session state from a stale session". Which of these decides the outcome
is not established. One apparent failure in two trials, neither with its readings kept; the
lab now detects the claim/lock disagreement (below).

Not established: whether any message was lost or duplicated during the fight. The lab
restarted its clients at 11:09:53 (a new delivery epoch), and the earlier epoch's accounting
was not reconciled before that, so no delivery result covers the fight.

What changed in the lab because of it: the observer compares each broker's claim with the
ownership lock in the ZooKeeper leader's `dump`; a claim the lock does not back is the state
`unlocked`, and run preconditions and recovery checks need the owner's lock, not only its
claim. **Next:** repeat `isolation` and keep clients connected through the after window, so
the run records whether the claim outlives the lock and what the clients see when the
other broker takes the bundle.

## Broker killed (kill -9), Key_Shared, 2 producers at 50 msg/s, 5000 conversations (n=1)

What may still be said, as a lead:

- After the kill the dead broker's partitions stopped acknowledging, and some time later
  the other broker served them; with a 30 s session timeout the takeover is expected to
  wait for the session to expire. Notes taken then: partitions silent at 3.5 s, takeover
  complete at 33.6 s. Repeat with the `kill` experiment, which measures the stall, the
  registration's disappearance from ZooKeeper and the takeover on fresh readings only.
- Sends to the dead broker's partitions failed after the 30 s send timeout (2,028 noted).
  Such failures are ambiguous: the message may or may not have reached a bookie.
- Some messages were delivered twice after the consumers reconnected (10 noted):
  at-least-once delivery, so processing must be idempotent.

Not supported, withdrawn:

- "ZooKeeper expired its session at 30.4 s": the moment a registration disappeared from a
  read is not the moment ZooKeeper expired it, and the reads then did not establish it.
- "Delivery contract held over 9,470 acked messages": the drain then had no producer
  barrier and could accept an unread backlog, so "held" was not established.
- "All 2,028 were ambiguous, and none was stored": only delivery was observed. Those sends
  were not observed delivered; whether any was stored was never measured, so an
  application that retries them may or may not duplicate anything.

**Next:** repeat as the `kill` experiment, then the failover time distribution over 20+
trials, and whether a shorter session timeout is safe under GC and network jitter, on real
hardware.

## Whole ZooKeeper ensemble paused (`docker pause`) for about 45 s (n=1, accidental)

What may still be said, as a lead:

- While every member is paused, no one can expire a session: a frozen ensemble is a
  different fault from members that stop. (Expected from how ZooKeeper tracks sessions; the
  lab could not read ZooKeeper during the pause, so this was not observed.)
- After it, one broker failover went wrong: the dead broker's bundles were not taken over
  promptly, clients backed off for tens of seconds, and restarting both brokers cleared it.

Not supported, withdrawn:

- That the restarted broker refused bundles "the lookup assigned to it": the observer was
  then itself reading topic stats, which can assign bundles, so whose lookup it was is not
  known.
- "Broker ownership state is not to be trusted after a long metadata outage until the
  brokers restart": a general rule from one accidental trial, with the observer's side
  effects mixed in. It is a hypothesis.

**Next:** repeat deliberately (a paused ensemble, then a broker failover) as a guided run,
with the observer's passive reads only.

## Paused bookie (`docker pause`), 16 s (n=1)

What may still be said, as a lead:

- The acknowledged rate fell (from about 100 to about 60 msg/s noted) while one bookie was
  paused and recovered after: writes whose ensemble included the frozen bookie appeared
  to stall rather than fail over.
- A TCP connect to a paused process's port can still succeed (the kernel completes the
  handshake), so a port check is not a liveness check. The lab's bookie view therefore
  keeps "data port answering" and "registered writable" as separate facts.

Not supported, withdrawn:

- "A dead bookie is swapped out of the ensemble, but a frozen one is waited on": no dead
  bookie was compared in the same conditions, and ensemble changes were not read during
  the pause.

**Next:** compare the `bookie` experiment (killed) with the same bookie paused, reading
the open ensembles from ledger metadata in both.

## Revision history
<!-- newest first; compress periodically, keep the top 20 -->
- 2026-12-07 — marked the stale-ownership account an unverified hypothesis: only log lines
  were kept, so the all-partition serving, the mutual fencing count and the znode owner are
  flagged as not retained; the original account is kept as written.
- 2026-12-07 — added the stale-ownership split-brain seen after the isolation run, with the
  log evidence, what it does and does not establish, and the observer change it caused.
- 2026-12-07 — marked every finding superseded after the instrumentation audit: no
  evidence retained, ownership-moving observer reads, writing health checks and the old
  delivery accounting; withdrew the storage, "contract held", session-expiry,
  lookup-assignment and frozen-versus-dead claims; kept the rest as leads to repeat.
- 2026-12-07 — project renamed to pulsar-crashlab; noted on the runs above.
- 2026-12-06 — created with the first v2 runs: broker kill, ZooKeeper pause, bookie pause.
