# pulsar-crashlab v2: the plan

Written from what v1 taught. Items marked done are in the code; see the README for how
each works.

## What v2 is for

v2 is a repeatable experiment bench whose output is a set of findings. It answers three
questions:

1. What application contract can Pulsar support? Above all, ordering per conversation.
2. What happens when each dependency degrades?
3. Can a team operate it?

It is not a capacity benchmark, an availability certification or a general chaos
platform. A number of conversations is neither a message rate nor a number of topics or
connections, so each run states its workload assumptions.

Exit criteria:

- a defensible conversation-ordering contract;
- a few tested recovery procedures;
- a proposed alert set;
- a list of claims that need real hardware.

## Runtime: compose on one node

- **v2 stays on docker compose on the one machine it runs on.** Synthetic zones on one
  machine share its CPU, disk and network, so they would only look like failure domains.
  The lab teaches mechanisms; zone resilience and capacity are claims for real hardware,
  and the UI says so.
- **Bookies keep their storage.** Each has its own volume and a stable identity, and
  formatting is an explicit reset (`./crashlab reset`), not a side effect of a restart.
- **ZooKeeper runs three members,** so quorum loss can be taught: with one member down the
  other two can still form a quorum (after electing a leader if it led); with two down,
  metadata writes stop.
- **Faults use what the host gives us, named for what they are:**
  - stop and kill;
  - process pause (`docker pause`, the cgroup freezer; no signal), labelled "process pause", not GC;
  - tc/netem inside a container's network namespace, for latency (with jitter) and loss;
  - iptables rules inside a container's network namespace, for two-way partitions;
  - a bounded tmpfs or loop filesystem, for disk full (not built yet).

  Each fault is read back to verify it hit its target.

## Evidence

- **Three classes, labelled everywhere:**
  - Measured: client events.
  - Reported: metrics, metadata, container state, admin snapshots.
  - Nothing illustrative about what is measured: map dots are real sampled messages,
    replayed from their measured send, receipt and delivery instants. The hops between
    those instants are drawn as a labelled schematic of the recorded partition, owner and
    ledger ensemble, not observed paths.
- **Every observation carries** its source, when it was last read successfully, its
  freshness, and its last error.
- **Collectors run independently**, each on its own thread with deadlines. A stuck
  metadata collector never freezes workload measurement (v1's 12-second lag).
- **"Registration unknown" and "data port reachable" are separate facts.**
- **Ownership is observed without performing lookups that would assign bundles.**
- **Message states are attempted, acknowledged, received and processed.** Ambiguous sends
  are explicit, and the run ends with a reconciliation after draining. Loss is claimed
  only after reconciliation.
- **The tracer separates what it knows:**
  - measured timestamps;
  - sampled ownership;
  - inferred storage relationships (ledger metadata does not say which bookies acked).
- **Saved runs are the central artifact.** A run records:
  - versions and image digests at the baseline;
  - the workload, its seed and the run's parameters;
  - the target and every action, with the exact commands run;
  - readings, series and events, each with what was dropped;
  - the prediction, the verdict and its measurements.

  It is stored outside the cluster (its own volume). Not recorded yet: host resources and
  container logs.
- **Each scenario has a finding sheet:**
  - the claim;
  - conditions;
  - n and the distribution;
  - alternative explanations;
  - the next real-hardware test.

  "Inconclusive" is a valid outcome. Three or twenty trials do not support extreme-tail
  claims.
- **Local numbers are labelled "single-machine mechanism/regression evidence".** Capacity
  claims need separate load generators, representative storage, real zones and agreed
  SLOs. OpenMessaging Benchmark workload definitions for such a test on real hardware are
  still to be written; none is in this repository yet.

## Operations

- **One scenario executor** (`pulsarlab/runs.py`), reached through the lab's HTTP API, so
  the page and scripts share it.
- **Every action is a typed action** against a verified lab identity, never a shell string.
- **Safety rules:**
  - guided runs run one at a time;
  - intent and result are recorded;
  - durations are capped;
  - a watchdog cleans up faults;
  - browser control passes origin and Host checks.
- **The Docker socket stays with the ops helper only.** It is still root on the Docker
  host, so it publishes no port and accepts typed actions only.

## Keep, rebuild, delete

- **Keep:**
  - predict/do/watch/explain;
  - the map, scrubber, tracer and SSE;
  - the pure-logic tests;
  - ZooKeeper session reading;
  - ownership states.
- **Rebuild:**
  - [x] collectors as independent sources; [x] recording, in `runs.py` (the collectors
    still live in `lab.py`);
  - [x] the workload, as a seeded chat simulator: skewed conversation activity,
    representative sizes; app patterns not yet;
  - [x] the UI, gradually: run history and an evidence view.
- **Delete:**
  - [x] formatting bookies on start (reset is explicit);
  - [x] rate-driven message dots (replaced by sampled real messages);
  - [x] fixed-answer lessons (the verdict cites the saved run);
  - [x] any suggestion that a restart proves recovery (recovery is verified from
    readings, and reported when it is not).

## Phase 1

- [x] **Durable cluster:**
  - 3 ZooKeeper members;
  - bookies with volumes and no format on start;
  - an explicit reset action.

  Done when a bookie restart keeps its ledgers, and a reset wipes everything on purpose.
- [x] **Independent collectors:**
  - one thread per source, each with deadlines;
  - every reading carries its age;
  - the UI greys out stale data.

  Done when a ZooKeeper or bookie hang freezes nothing else.
- [x] **Conversation workload:**
  - keyed by conversation id, seeded, with skewed activity;
  - messages tracked as attempted, acknowledged, received and processed;
  - ordering checked per conversation, ambiguous sends counted;
  - reconciliation after draining.
- [x] **Saved runs:** each guided run is recorded (phases, actions with their commands,
  versions, readings, series, events, prediction, measured result, recovery,
  reconciliation, message records) to a volume; the run history lists them and shows
  each one's evidence. They are not replayed on the map.
- [x] **Explain from evidence:** the lab runs the experiment and computes the verdict from
  the run's own readings; it states only what was measured, and "inconclusive" is
  allowed.
- [x] **Map honesty:** nothing simulated. Dots are real messages, sampled and replayed
  from their measured timestamps, with the two drawn assumptions stated; the quorum is
  read from ledger metadata; an unreadable ZooKeeper session shows as unknown, not
  estimated; the tracer labels what it measured and what it inferred.
- [ ] **Safe operations:**
  - [x] faults run on a capped timer (5 to 300 s) with watchdog cleanup and retried
    reverts, and leftovers are cleared when the ops helper restarts (the fault bench);
  - [x] an origin and Host check on control endpoints;
  - [ ] experiments run one at a time: guided runs do, and one will not start while a
    fault is active. The fault bench still does not block while a run is in progress; a
    bench action taken during a run is recorded in the run's interventions and makes its
    verdict inconclusive;
  - [ ] a session token. Anyone who can load the page can read a token from it, so it
    adds little over the origin and Host check unless the page itself needs a login.

## Phase 2

- [x] Verified network faults: delay (with jitter), loss, cut and two-way partitions,
  each read back after it is set and after it is removed.
- [ ] Metadata outages:
  - [x] quorum lost for 15 s (`zk`);
  - [x] one broker cut off from ZooKeeper past its session expiry, with fencing evidence
    (`isolation`);
  - [x] one member isolated or stopped, from the fault bench, without a guided verdict;
  - [ ] ledger rollover and topic creation during the outage.
- [ ] Bookies:
  - [x] a bookie lost (`bookie`), a slow bookie (`slow-bookie`);
  - [ ] restart, replacement and decommission, with redundancy restoration checked
    separately.
- [ ] Bounded disk-full and filesystem-delay experiments.

Each produces a reconciliation, repair evidence and alert results (alerts not yet).

## Phase 3

- **Application isolation:** several modest apps and one abusive app, with authorization,
  rate and dispatch limits, backlog quotas and retention.
- **Topic-layout and scaling comparisons,** including a hot conversation and partition
  expansion.
- **Supported rolling upgrades:** with a canary, mixed versions, abort criteria and
  verified rollback prerequisites (`PULSAR_VERSION` already picks the image). A 4→5 path is
  attempted only once it is verified as supported.
- **Portable OMB workloads** for real hardware.
- **Conditional, only for a specific unresolved question:**
  - Oxia vs ZooKeeper on the same pinned 5.x;
  - tiered storage;
  - geo-replication.

Each phase starts after reviewing the previous phase's evidence.

## The case against

The strongest argument is opportunity cost. v1 already teaches the architecture. The
decisive unknowns are hardware, real zones and how the people running it operate. v1
plus focused reading plus a short test on real hardware could beat a month of lab
building. So: build phase 1, schedule the real-hardware test, and expand only when a
specific unresolved question justifies it.
