# pulsar-crashlab reference

A single-page lab for seeing how an Apache Pulsar cluster behaves while you scale it
or break it. It runs a few client apps (producers and consumers, each with its own
real `pulsar.Client`, like separate services) against a real multi-node cluster on one
machine, watches the cluster through reads that change nothing (broker metrics and
snapshots, ZooKeeper's four-letter words, the bookies' HTTP API), and draws what happens:

- a live cluster map: producers, brokers owning partition chips, bookies, consumers,
  ZooKeeper and the proxy, with real sampled messages drawn between their measured send,
  receipt and delivery instants (the hops in between are a schematic of the recorded
  partition, owner and ledger ensemble, not an observed path). ZooKeeper is a narrow box
  in the top-right corner, its status wrapped onto lines, clear of the proxy's links to the
  consumers: no message link crosses it, since messages never pass through ZooKeeper.
  The CONSUMERS heading sits below the ZooKeeper box, and each client column starts below
  its heading
- the bundle ring (which broker reports owning which hash range of the namespace)
- the Key_Shared hash wheel: the keys of the first 64 conversation IDs (a fixed choice,
  not a ranking by traffic) placed by hash, each once a delivery of it was seen, and which
  consumer last received each (the consumers' hash ranges are not readable without a
  call that could assign bundles; see [What the observer reads](#what-the-observer-reads))
- charts (publish rate and latency, consume rate, backlog) with fault bands, an anomaly
  lane, a client table and an event log
- a fault bench: stop, kill, pause, delay, loss, cut off or partition any broker, bookie,
  ZooKeeper member or the proxy, on a timer, each fault read back while it holds
- guided experiments run by the lab itself, phase by phase, ending in a verdict that says
  only what was measured, a recovery check and a delivery reconciliation, all saved as
  evidence records
- a delivery contract per conversation, with a drill-down to the individual messages
- lower-level cards: ledgers per partition from BookKeeper's ledger metadata, and who
  holds what in ZooKeeper
- "trace one message" through every hop, and a time scrubber over the last 5 minutes

Code: `pulsarlab/lab.py` (stdlib HTTP server + Server-Sent Events, the client apps and
the observer), `pulsarlab/runs.py` (the guided experiments and their records),
`pulsarlab/convo.py` (the conversation workload and delivery accounting),
`pulsarlab/samples.py` (the messages drawn on the map), `pulsarlab/logic.py` (pure
parsing, unit tested), `pulsarlab/static/lab.html` (the page) and `ops/` (the helper that
performs actions on the containers). The HTTP API and the stream the page reads are
specified in [docs/contract.md](contract.md).

## Run it

`docker-compose.yml` (project `pulsar-crashlab`) starts 3 ZooKeeper members, 3 bookies
(each with its own volume, plus a spare that is off), 2 brokers, a proxy, the ops helper
and the lab. The `./crashlab` script wraps docker compose:

```sh
./crashlab up                    # build and start, wait until healthy, print the URL and the versions running
./crashlab status                # containers, faults and a read-back of what is actually in place, versions
./crashlab logs [service...]     # recent logs (TAIL=200; other docker compose logs flags pass through)
./crashlab down [--force]        # restore every fault, read back that nothing is left, then stop
./crashlab reset [--force] [--yes]   # down, delete the cluster volumes (runs and fault state are kept), up
./crashlab ack ID [note]         # acknowledge an unresolved cleanup obligation (status shows its ID)
./crashlab journal [N]           # what the wrapper ran that changes something (the last N lines)
```

`down` first makes the ops helper refuse new faults and operations (a barrier, held for
900 s and renewed before each step; if a renewal is refused because the hold lapsed or the
ops helper restarted, `down` exits 3), so nothing can be injected between the restore and
the check; then it asks it to restore every fault, lists the faults it still keeps and
reads back every Pulsar container's actual state (`GET /audit`: paused, netem, partition
rules). It goes on only when no fault is listed, the fault state file reads and writes
cleanly, no unresolved cleanup is reported (below; each needs a read-back showing it
resolved, or `./crashlab ack`), the helper has finished its startup check for leftovers, and the read-back is
clean and consistent: nothing left in place that no fault accounts for, every container
read, no fault listed during the read-back, and the fault list unchanged while it was
read. Otherwise it says what remains, releases the barrier and exits 3 without stopping,
unless you pass `--force`.

Then `down` seals the barrier. ops checks by its own monotonic clock that the barrier is
still held, so it was held without a break since it was taken. It then holds it with no end
until the ops process exits. If ops does not confirm the seal for the same barrier and
process, `down` releases the barrier and exits 3 without stopping, unless you pass
`--force`. Then `down` stops the ops container first, before anything else, and waits at
most `OPS_STOP_POLLS` one-second polls (default 120). It goes on to stop the rest only when
Docker shows that the ops container is the same one (same id, the only one), that it
exited, and that it was not restarted (same start time). ops.py is the container's only
process, so the process that sealed the barrier ran until the exit. No wall clock is
compared, so a clock step cannot make a lapsed barrier look held. With ops gone nothing can
admit a fault, so the rest of the shutdown needs no barrier. If the ops container cannot be
identified at the start, the stop does not finish in time, the stop fails, or any of these
checks fails, `down` says why and exits 3 without stopping the rest, unless you pass
`--force`. If the stop fails or times out while ops still runs, ops keeps refusing new
faults and operations until it is restarted (`docker compose restart ops`).

While the ops helper is not running, nothing can restore or check a fault, so
`down` also exits 3 without stopping when any lab container exists, stopped ones included
(a stopped or paused container can still hold a fault), or any helper container the ops
helper started (each holds a target's network namespace). It exits 3 too when the Docker
inventory or the ops helper's state cannot be read. `--force` overrides each of these.
`status` prints the same fault list (with each fault's time left, and its
latest read-back: in place, not in place, or not known, and its age) and read-back (and the
versions, with how many servers report one and how old the reading is) and holds no
barrier. A fault's time left comes from the ops helper's monotonic distance to the timer's
end (`deadline_in_s`), exact when ops answered. It is printed as a bound (contract C52):
"less than 1 s left", or "at most N.N s left", rounded up to a tenth. Once due it reads
"due (less than 1 s overdue when ops answered)", or "at least N.N s overdue", rounded down
to a tenth. Only an older ops helper that does not send `deadline_in_s` gets a fallback:
"about N s overdue (rounded by ops)" from `overdue_s`, else "at most N s left" from its
rounded-up `left`, else "time left not known". A read-back's age, which ops has already
rounded, reads "(read back less than 1 s before ops answered)" or "(read back about N.N s
before ops answered)"; an invalid age reads "(read-back age not known)". The versions
line reads "read less than 1 s before the lab answered" or "read about N.N s before the
lab answered"; a negative or invalid age reads "age unknown".
It exits 0 only when the same conditions as `down`'s hold; otherwise, when the
ops helper is not running, or when `docker compose ps` cannot be read, it exits 3.

`reset` asks for confirmation (or takes `--yes`), then runs `down`, then deletes the
cluster's volumes only (ZooKeeper's and every bookie's), reads back that they are gone
(a volume Docker cannot inspect stops the reset instead of counting as absent), and starts
again. The saved experiment records (volume `runs`) and the ops helper's fault state
(volume `ops-state`) are kept. To put the containers back without deleting any data, use
the fault bench's **Reset infrastructure** button instead (see [Fault bench](#fault-bench)).

**The wrapper's journal.** `up`, `down`, `reset` and `ack` write what they run to
`.crashlab/journal.jsonl` beside the script (`CRASHLAB_JOURNAL` names another file; it is
git-ignored). Each line is one JSON object. An `invoke` line and an `exit` line bracket each
run of the wrapper: its argv, working directory, UTC start time and exit status. A `start`
line and an `end` line bracket each command it runs that changes something: `docker compose
up`, the stop of the ops container, `docker compose down`, `docker volume rm`, and the script
that `down` and `ack` send to the ops helper (recorded as `docker compose exec -T ops python3
- down|ack …`, with a note that the script came on stdin). They give the argv, UTC start
and end, the exit status (null when the wrapper killed the command or its status is not
known) and the last 2000 bytes of its output, stderr included. Each argument, and every
other text in the journal, keeps its exact bytes: a JSON string when the bytes are valid
UTF-8 (`\` and `"` escaped, control characters as `\u00XX` escapes), otherwise an object
`{"b64": "<base64 of the bytes>"}`. `invoke` and `start` lines carry `argv_b64`, true when
any argument is in that second form. The output tail leaves out the bytes of a character
the 2000-byte cut fell inside, and its trailing newlines. If the start line cannot be
written, the command is not run and the wrapper exits 1. `./crashlab journal` prints the
file, and `./crashlab journal N` its last N lines. The commands the ops helper runs are in
its own journal (`GET /journal`, below), not in this one.

The URL line comes from `docker compose port lab 8091`. When that lookup fails, the line
says "Lab: unknown (docker compose port lab 8091 failed: exit N: …)" with Docker's error;
it never guesses why.

`PULSAR_VERSION` picks the Pulsar image tag (default `4.0.14`), from the environment or
`.env`, as docker compose reads it: `PULSAR_VERSION=4.0.x ./crashlab up`. `BROKERS` sets
the starting broker count (default 2).

### Host exposure

The UI is the only published port: compose maps `127.0.0.1:${LAB_WEB_PORT:-8091}` on the
host to the lab. Some Docker setups forward a published port to every host interface
whatever address the mapping names, so check what actually listens before relying on the
loopback address. Anyone who can reach that port can drive the fault API: the lab forwards
the page's buttons to the ops helper, which holds the Docker socket (root on the Docker
host), and there is no authentication. The Host and Origin check below stops other web
pages from driving it through a browser, but not a client on the network. Publish the port
only on an interface you trust.

The proxy, the admin API, the brokers and the ops helper publish nothing; use the UI or
`docker exec` to reach them.

The control endpoints refuse a browser request from another origin, and a request whose
Host is not an IP address, localhost or a name in `LAB_ALLOWED_HOSTS` (set it in `.env`,
e.g. `LAB_ALLOWED_HOSTS=.example.lan`).

The lab bounds what one request can cost. A POST must frame its body with exactly one
plain `Content-Length` of at most 64 KiB, or send none. Any `Transfer-Encoding` header (an
empty one too), more than one `Content-Length` (equal ones too), a `Content-Length` that
is not 0 to 64 KiB in plain digits, or a header line the parser cannot read is refused
with 400, and the connection is closed. This check comes first, before the Origin and Host
check and before anything is dispatched. The body must be a strict JSON object, nested at most 16
levels deep, with no duplicate key, `NaN` or `Infinity`; anything else is 400. A body
shorter than its `Content-Length` is 400. A request's line, headers and body must all
arrive within 15 s of when the lab starts waiting for the request line. That is an absolute
deadline, not a limit per read: a client that sends a byte now and then cannot stretch it.
A body that misses it is 408; a request line or header that misses it ends the connection
without a reply. Replies, the event stream included, are not bound by this deadline. A
malformed query parameter is 400. An event-stream client that does not take a message
within 60 s is dropped.

A change request (`/api/workload`, `/api/action`, `/api/ops`, `/api/fault`,
`/api/restore`, `/api/reset`, `/api/unresolved/ack`) whose body was accepted says, in every error reply, whether it changed
anything (`mutated`). The lab marks in its own code when validation is over and something
may change (before anything is sent, any of its state changes, or producers pause), and
when it knows it changed something:

- `false`: it failed before that mark, or the ops helper said `false` and the lab changed
  nothing itself;
- `true`: the lab changed something (an admin call Pulsar accepted counts, even if its
  reply then could not be read; so does pausing the producers), or the ops helper said
  `true`;
- `null`: not known.

The HTTP status says only what kind of error it was (409 busy, 400 invalid, 502 a failed
call, 500 anything else), never whether anything changed. A handover refused after the
producers were paused is `true`; a lifecycle change refused before anything changed is
`false`.

### Break it from a terminal

```sh
docker stop pulsar-crashlab-broker-2      # graceful broker stop
docker kill pulsar-crashlab-broker-2      # kill -9
docker start pulsar-crashlab-broker-2     # bring it back
docker kill pulsar-crashlab-bookie-1      # lose a bookie (it keeps its disk)
docker stop pulsar-crashlab-zookeeper-1   # one ZooKeeper member down: the other two can still form a quorum (after an election if it led)
BROKERS=3 docker compose up -d --wait --no-recreate broker   # scale brokers (1 to 4)
docker compose --profile spare up -d bookie-4                # add the spare bookie
```

Changes made from a terminal are not faults the ops helper tracks: it neither times them
nor reverts them, and a guided run cannot see them as interventions.

The page's buttons and faults go through `ops`, a small helper (`ops/`) that holds the
Docker socket. It publishes no port and accepts only typed operations on this project's
containers, by number: stop, kill, pause, unpause and start of one broker, bookie or
ZooKeeper member (starting bookie 4 brings up the spare); a broker count; a timed
ZooKeeper outage; the fault bench's faults; a reset of the base containers (below); and
read-only version, state and command journal reads. A POST must frame its body with
exactly one plain `Content-Length` of at most 64 KiB, or send none. Any `Transfer-Encoding`
header (an empty one too), more than one `Content-Length` (equal ones too), a
`Content-Length` that is not 0 to 64 KiB in plain digits, or a header line the parser
cannot read is refused with 400 and `mutated: false` before anything is dispatched, and
the connection is closed. So a chunked body is never read as an empty one. A POST to an
unknown path (404) also closes the connection. Request bodies are strict: a JSON object of at most 64 KiB, nested at most
32 levels deep, with no `NaN`, `Infinity`, overflowing number or duplicate key, and every
number checked for type and range; anything else is a 400. A body shorter than its
`Content-Length` is a 400, and the connection is closed. A request's line, headers and body must all arrive within 15 s
of the connection being accepted (an absolute deadline; no single read waits more than
15 s either). Otherwise the read itself fails: the helper answers 408 with `mutated: false`
and closes the connection. An incomplete request is never acted on, even when what arrived
looks like a whole request. One request runs at a time
(another gets 409). A request that names the wrong container (`expect_id`, below) gets 409
and changes nothing. An
operation on a target that has an active fault is refused, and so is scaling while any broker has one; while a barrier
is held (during its startup check, or `crashlab down`) new faults and operations are refused
with 409, while restores and reads go on. Containers it creates (the spare bookie, new
brokers) use the image the running Pulsar containers use, checked before and after. After
the spare bookie is added it must read back running. After a broker scale the helper lists
every broker container, stopped ones included (`docker ps -a`), and inspects each (id,
name, image, state). It succeeds only with exactly the requested count of distinct
containers, each running from the lab's image, and its reply lists them (`brokers`: name,
id, state). Otherwise the error begins "docker compose scaled broker to N (exit 0), but …",
says what was and was not verified, and carries `mutated: true`.

Every error reply to a POST says whether the request changed anything (`mutated`):

- `false`: no command that can change a container ran, and no fault the request listed is
  still listed. Read-only commands such as `docker inspect` do not count.
- `true`: a command that can change a container exited 0. It may have been undone since;
  the error says.
- `null`: the helper cannot say. Such a command ran but failed or timed out, or a fault the
  request listed stays listed for the watchdog to revert.

A failed result inside a restore of all faults carries its own `mutated`.

Without Docker for the lab itself: `pip install -r requirements.lock` then
`python -m pulsarlab`, with the environment pointing at the cluster.

## Fault bench

Free-form breaking: any fault on any broker, bookie, ZooKeeper member or the proxy, in
any combination (one fault per target at a time). Every fault has a timer (5 to 300 s),
and a watchdog in `ops` undoes it when the timer ends. A fault needs its target running,
so undoing it never starts something that was meant to be down.

Each switch is described here by the mechanism it requests and its scope. What it then
does to the cluster (a clean shutdown, lost packets, whether anyone noticed) is not assumed:
it is what the read-backs and the readings show.

- **Stop** (`docker stop`: SIGTERM, then SIGKILL if the process has not exited after 10 s;
  a clean shutdown is asked for, not established), **Kill** (SIGKILL), **Pause** (`docker
  pause`: the cgroup freezer suspends its processes; no signal is sent). Undone with start
  or unpause.
- **Delay**, **Loss**, **Cut**: `tc netem` on the target's `eth0`, so only packets it sends
  are affected. Loss configures a drop probability for each packet; how many packets are
  actually dropped is not measured. Cut configures a drop probability of 100%. Delay takes
  an optional jitter (0 up to the delay): netem draws a delay for each packet, so packets
  can be reordered.
- **Split**: iptables rules matching the target's traffic, both ways, with the peer groups you tick:
  `zookeeper`, `bookies`, `brokers` (the other brokers), `proxy`, `clients` (the lab
  container), or all. The rules are iptables rules in a chain of their own in the
  target's network namespace, jumped to from the top of INPUT and OUTPUT, matching the
  peers' addresses either way. No rule is installed for traffic among the peers themselves.
  - **DROP** rules: a matched packet is discarded, and nothing is sent back.
  - **REJECT** rules answer a matched TCP packet with a TCP reset and any other packet with
    ICMP port unreachable. Whether either end receives or acts on that answer is not
    observed. A reset generated for one direction would itself match the rule for the
    other direction and be dropped, so the chain first lets TCP resets through.
  - Peer addresses are resolved once, when the fault starts. No rules are installed for
    peers not running then, and the fault says so. If a peer's address changes during the
    cut (it was restarted), the rules no longer match its new address; the periodic check
    reports it and the revert notes it. If the target itself restarts, it gets a new
    network namespace without the rules, and the check and the revert report that too.
  - The lab's client apps and its observer share the lab container, so cutting a target
    off from `clients` also cuts the observer's reads of that target.

A fault's description, its reply and the helper's messages say only what was configured
or requested ("drop probability 20% configured", "REJECT rules installed matching …",
"docker stop requested …") and what a read-back showed. A stop, kill, pause, unpause or
start by number replies "docker <verb> <name>: exit 0; its state after it was not read
back". The ZooKeeper outage's reply says the members were read back exited and that the
watchdog is set to start them again and read back whether they run. The lab's own actions
say the same: an unload, a partition count change or a reconciliation says the admin API
accepted the request (with its HTTP status), or that the producers are asked to pause.
Whether bundles were released, who owns them now, and whether clients use a new partition
are shown only from the lab's later readings. Each event of an admin or ops request also
carries a structured `action` (contract C46): what kind, on what scope and target, and
whether the API accepted it (`accepted` true, false when refused with its HTTP `status`,
null when no answer came, so whether the request arrived is not known). Refused and
unanswered requests are logged too, and the event log marks them "refused (HTTP n):" or
"outcome not known (no answer):", never as done. The HTTP status is recorded as soon as the
headers arrive, so a reply whose body then fails to arrive keeps its status and is still
logged (an ops change then says it was accepted and that what it did is unknown). A fault ending the lab observed (`kind`
`fault_ended`, `accepted` null) is an observation, not a request, and carries no such mark.

**Reset infrastructure.** The bench's **Reset infrastructure** button (it asks first)
sends `POST /api/reset`, which the lab forwards to the ops helper's `POST /reset`. Like
the other changes, it is refused while a barrier is held, and it is recorded as an
intervention in an active guided run. The helper:

1. restores every active fault, as **Restore all** does; if any restore fails, the reset
   stops there;
2. starts each of ZooKeeper 1 to 3, bookie-1 to bookie-3 and the base brokers that Docker
   reports exited or created, and unpauses each that it reports paused;
3. scales the brokers back to the base count when Docker lists a different number. The
   base count is the `BROKERS` the lab was brought up with (default 2; compose passes it
   to the helper as `OPS_BROKERS`).

Then it reads every one of those containers back from Docker. The reset succeeds only
when each reads back running. Its reply lists each step with its outcome and each
container's state as read back. The spare bookie (bookie-4) is left as it was, and its
read-back state is reported. No data is deleted: ZooKeeper's and the bookies' volumes are
kept. A container that does not read back running, or a failed step, makes the reset fail
(502); the error names the containers not read back running and the failed steps. The
lab passes that error on with the helper's per-step list and the states it read back, and the
bench shows them under the last action. `./crashlab reset` is different: it deletes ZooKeeper's and the bookies' volumes and
starts everything again.

**Durable.** Every fault is written to the ops helper's state file (`/state/faults.json`
on the `ops-state` volume, `OPS_STATE_DIR`) before anything is done to its target: what it
is, the target's container id and start time, its phase (injecting, active, reverting,
failed) and its errors. A fault whose intent cannot be written is refused. When `ops`
restarts it reads the file back: active faults keep what is left of their timers (by the
wall clock, never more than the timer; a fault whose recorded start is in the future, the
clock having gone back, is reverted at once), and one caught injecting or reverting, or
after a failed revert, is reverted at once. Timers, deadlines and the age of read-backs are
measured on the monotonic clock while `ops` runs, so a wall-clock step neither expires nor
extends a fault.

Each saved fault, history record and obligation is checked before anything is loaded, for
the fields the helper's recovery, read-backs, reverts and views read. That includes a fault
label that is its container's, a history label that is a lab container's label, command
records shaped as ops writes them, wall-clock times between 1970 and 2100, and a kind that
agrees with what it records (delay, loss, isolate: a netem qdisc only; partition: its
partition only; stop, kill, pause: neither). Every monotonic-clock field (`*_m`) is dropped
on load: it means nothing outside the process that took it. So a fault's kept read-backs
show "not read back since ops started" until this ops reads it back. An integer counts as a
number only up to a magnitude of 2^62, and is never converted to a float, so an oversized
one makes its record malformed. Each record is checked on its own: an error while checking
one makes only that record malformed ("could not be validated (…)"). The command journal is
read even when the state file is not. A file that cannot be read or is not supported (not a JSON object, a
newer version, `faults` not an object, `history` not a list) is moved aside as
`.unreadable-…`. When only some records are malformed, the well-formed ones are loaded, and
the file is first copied aside as `.malformed-…`, then rewritten. `store.load_error` says
which case applied. If loading stops part way for any other reason, the file is copied
aside as `.unloaded-…`, `store.load_error` says "loading stopped part way", and each fault
it listed that was not installed becomes an obligation (plus one if the saved obligations
could not be read). History not yet installed is only in that copy.

Each copy is named `<file>.<tag>-<unix seconds>-<8 hex digits>` and created exclusively,
so it never replaces an earlier one. It is written, fsynced and read back equal to the
original, and then its directory is fsynced. A move is a hard link under the new name and
then the removal of the old name, or such a copy where hard links are not supported.
`store.kept_aside` lists each copy. If a copy or a move fails, the original is never
replaced: nothing is saved, `store.save_error` says "not saved: … could not be kept aside
…", and the startup errors say so. The copy is tried again before each save, and until it
succeeds ops keeps running with its faults and obligations in memory only. The command
journal is kept the same way: a journal file with unreadable lines is copied aside
(`journal.jsonl.malformed-…`) before it is compacted, and an unreadable one is moved aside.
A journal file that cannot be kept is only appended to, never rewritten, and
`journal_store.keep_error` says why.
A fault that is not carried on with becomes an unresolved cleanup
obligation, listed in `store.unresolved` (id, container, kind when it can be trusted,
problem, what cleanup remains, its last read-back) and in the startup errors as
"unresolved cleanup: …". Nothing reverts it as a fault. The leftover check still clears a
pause, netem or partition rules it finds, but a stopped or killed container stays down.
The obligation is saved in the state file apart from the faults and stays listed across
restarts until a read-back of the container recorded with it shows it running (stop, kill,
pause), free of netem and partition rules or with no network namespace (network faults:
no such container, or Docker reports no namespace), or both (kind unknown), or until it is
acknowledged (`./crashlab ack ID [note]`, or the page's Acknowledge button). The read-back
reads that container by its recorded id. The container now under the same name is never
used as evidence; when it is another one, the read-back says so. Those read-backs run when
the startup check ends and then every 30 s. One that names no container, one recorded
without a container id, or a process fault (or one of unknown kind) whose container no
longer exists, can only be acknowledged. Either way it is kept in `store.unresolved_resolved`, with how it was
resolved. The service, the watchdog and HTTP start regardless. `./crashlab status` and
`down` print each open obligation's id, its last read-back and an `ack` hint, and exit 3.

The page lists the obligations in the fault bench, under the ended faults: each open one
with its container, kind, problem, when it was listed and its last read-back, and an
**Acknowledge** button (it asks for an optional note); and the resolved ones with how each
was resolved (a read-back showed it resolved, or acknowledged and not read back as
resolved). Acknowledging does nothing to any container. The page sends it as `POST
/api/unresolved/ack {id, note}`, which the lab forwards to the ops helper. Like any change
request, it is recorded as an intervention in an active guided run.

**Only the container it was put on.** A fault acts on its target by container id. If that
container no longer exists, the fault ends marked `removed`, and what now has the name is
reported (`replacement`) and never started, unpaused or changed. A fault request, and a
stop, kill, pause, unpause or start by number, may name the container it means
(`expect_id`, its full id). The helper inspects the target first and, if the container
there now has another id or is gone, refuses with 409 ("container changed") before doing
anything. A guided run sends the id of the broker or bookie container it targeted.

**One instance per fault.** Every fault gets an id when it is injected (`instance`,
`<incarnation>:<n>`, where the incarnation names this run of the ops process). It never
changes: it is in the reply, the fault list, the history entry and the state file, so a
restarted helper reports the same instance. A fault loaded from an older state file without
one has none. Each fault also shows the id of its container (`container_id`).

A restore may name the instance it means (`instance`). The helper then reverts the fault on
that target only if it is that instance. If that instance has already ended, it does
nothing and says so (200, `restored: false`, with how and when it ended, and the instance
active on the label now, if any). Any other mismatch is a 409 ("fault instance changed:
expected <i>, found <j|none>"), and nothing is done. A restore of all faults takes no
`instance`; it binds each fault to the instance listed when the restore began.

**Read back.** Every fault is verified after it is applied, and refused and undone if it
is not exactly what was asked: a stopped or killed container must read back `exited`, a
paused one `paused`; a netem qdisc must show the requested delay, jitter and loss and
nothing else (a correlation, another netem setting, a non-default queue limit or another
qdisc is refused); a partition's chain must hold exactly the rules asked, in order, with
the jump to it first in INPUT and OUTPUT (so no earlier rule, such as a RETURN or ACCEPT,
lets packets past the cut). Network faults are applied from a throwaway container that
shares the target's network namespace (`tc qdisc show`, `iptables -S` read back the same
way). A fault leaves the list only when a read-back shows it gone: the container running
again, or the qdisc or rules absent, or Docker reporting no container, or no process and no
network namespace for it. A paused target, a stopped one whose namespace Docker still
reports, or a failed `docker inspect` keeps it listed. A revert that fails is retried three
times; if it still fails, the fault stays listed with its error and the watchdog keeps
retrying, backing off up to 30 s between rounds (2^n s after n failed rounds, with the
30 s cap applied before the power is worked out). A saved count of failed rounds above
1,000,000, or a saved timer above 300 s, makes its record malformed.

**Checked while active.** Every 10 s each active fault is read back again (the container's
state and identity, the qdisc, the rules in order, the partition peers' addresses), and the
result is shown with its times: when the read-back started (`started_at`), when it
completed (`at`) and how long it took (`dur_s`), and its outcome: in place as asked, no
longer holding (and why), or not readable. What it saw was true at some moment between
its start and its completion. Each read-back runs on its own thread, one at a time per
target, and never holds the target's lock, so a revert never waits for one. A read-back
that has not completed within 30 s, or whose fault starts being reverted while it runs,
is abandoned: it is recorded as not readable (`abandoned: true`), and its result, if it
comes, is not used. Each fault keeps its latest 100 read-backs, and says whether it holds
now (`effective`): only from a read-back completed at most 25 s ago, otherwise not known.
It also shows the read-back in flight (`checking`) and where its restore stands
(`restore`: time left, reverting, waiting to retry a failed revert, or overdue with what
holds its target). Each revert runs on its own thread with a lock per target, so a long
request or a slow revert does not hold up another fault's cleanup; a fault that outlives
its timer says by how much (`overdue_s`). A watchdog job is bound to the fault instance it
found due. Under the target's lock it checks again that the same instance is still there,
that its timer is up and that it is not waiting out a failed revert's backoff, and only
then reverts. So a job queued behind a manual restore never reverts a newer fault on the
same label.

**Recorded.** Every command the helper runs (for a request, the watchdog, a periodic
read-back or startup) is numbered in one journal with its command line (environment
overrides included), stdin, trimmed output, time and duration, and an explicit `state`:
`running` (no exit code yet), `done` (with its exit code `rc`, the only state that has
one), `timeout`, `failed_to_start` or `interrupted` (it was running when the helper
restarted: outcome unknown), the last three with an `error`. An entry is written when the
command starts and again when it ends, each write taking a new `rev`; `GET /journal?after=N`
returns entries with a `rev` above N, in `rev` order, and `dropped_through_rev` says up to
which `rev` entries were evicted (a reader whose cursor is below it missed some). The
journal is durable: appended with fsync to `journal.jsonl` in the ops state volume; a write
that failed is marked on the entry (`persist_error`) and in the store's status (`store` on
`/journal`, `journal_store` on `/faults`). The newest 1000 are kept and evictions are
counted. A fault also keeps its own (the first 100 and the latest 200, the rest counted),
and they are returned in the response. The ops helper keeps the last 200 ended faults (how
each ended: timer, restore, or a failed injection that was undone; how overdue; its
read-backs; what the revert's read-back showed; errors; commands), counts any that fell
off, and the bench lists the newest. The commands that change containers or volumes are in one
of two journals: the helper's (above) for what it runs, and the wrapper's
(`./crashlab journal`, see [Run it](#run-it)) for what `./crashlab` runs itself.

**At startup** `ops` loads its state, picks up its faults' timers and starts the watchdog,
the read-backs and its HTTP service first, so an expired fault from before is reverted and
visible at once. Then it clears leftovers the state file does not account for, one
container at a time under that container's lock: it unpauses paused lab containers and
removes netem and partition rules from every running one, reading each back. One it cannot
clear, or cannot read, becomes a tracked fault the watchdog keeps trying. It lists every
container of the project, stopped ones included (`docker ps -a`). It does not check or
start one that is not running (exited, created, dead) that it has no record of (a spare
bookie or a scaled-down broker may be meant to be down), but it names each in the startup
notes, since a lost stop or kill fault may have left it down; whether that is so is not
known. Until that check is done, new faults and operations are refused. The
startup's notes, errors and commands are kept with the fault list and saved (with the
previous start's).

**ZooKeeper outage** (the `zk` experiment's fault, also available as an operation): the
chosen members are stopped together, each as its own tracked stop fault sharing a group,
so the watchdog starts each again on the timer and reads back that it runs, exactly as
for any fault, and an ops restart carries on with them.

The header shows the faults in place now, whatever the map is replaying, with a
**Restore all** button that shows each fault's result. When the fault list is stale or
its last read failed, the header says so instead of claiming there are none.

Every event caused by a request to the ops helper records its **origin**: a guided run
(`run <id> (<experiment>)`) or a request to the lab's API.

## Guided experiments

The lab runs these itself (`pulsarlab/runs.py`), one at a time; the page only starts,
stops and shows them. You may write a prediction; it is kept with the run and never
graded.

| Experiment | What it does | What it measures |
|---|---|---|
| Stop a broker gracefully (`graceful`) | `docker stop` the broker owning the most partitions | longest publish stall (no ack on any partition), longest silence on one partition (no ack on it, from each partition's ack times) and peak sends in flight, publish errors, owner changes (those placed inside the window, and apart those straddling the window's start: old owner last read before it, new owner first read in it), when all its partitions were observed owned elsewhere (each by a broker holding its lock in ZooKeeper), when its ZooKeeper registration was gone, acks on a superseded ledger |
| kill -9 a broker (`kill`) | `docker kill` it | the same |
| Freeze a broker (`freeze`) | `docker pause` it (the cgroup freezer) | the same, plus what the frozen broker itself reports owning when asked directly after the takeover |
| Session isolation and ownership recovery (`isolation`) | DROP every packet between the busiest broker and the ZooKeeper members, while clients and bookies still reach it | the broker measurements, plus whether fencing is established (below) |
| Add a broker (`scale`) | scale brokers up by one, back down on restore | when the new broker joined, when it first owned a partition, unloads requested from the lab between the join and that first observed ownership (or, when it owned none, the end of observation; the row names which), with the admin API's answer to each (accepted, refused, or no answer) |
| Lose a bookie (`bookie`) | `docker kill` the bookie in the most open ensembles | publish stall, longest silence on one partition, errors, whether and when it was observed out of every open ensemble (from ledger metadata) |
| A slow bookie in the write path (`slow-bookie`) | netem delay (`delay_ms`, `jitter_ms`) on that bookie | publish p50 and p99 before, during and after, with E/Qw/Qa from the metadata of an open ledger whose ensemble holds the target (inconclusive without one); whether the bookie was observed leaving the open ensembles |
| Lose ZooKeeper's quorum for 15 s (`zk`) | stop members 1 and 2 for 15 s | when the members' own readings first showed no quorum inside the verified window, when the quorum came back (reported as recovery when that is after the window), and acks, receives, errors and stalls while no quorum was seen inside the window |
| Shared vs Key_Shared order (`order`) | switch the subscription to Shared (`rate`, `conversations`) | first deliveries after a later message of the same conversation, repeat deliveries that arrived late (counted apart), duplicates |
| Slow consumers, backpressure (`backlog`) | consumers spend `work_ms` per message at a producer `rate` | backlog growth and peak, peak producer pending sends |
| Direct vs proxy (`proxy`) | switch clients to the other of direct and proxy (the lab starts through the proxy) | publish p50 and p99 direct and through the proxy |

Parameters, with their range and default: `order` rate 1 to 500 (100) and conversations
1 to 200000 (200); `backlog` rate 1 to 2000 (100) and work_ms 1 to 1000 (25);
`slow-bookie` delay_ms 1 to 5000 (200) and jitter_ms 0 to 5000 (0; the ops helper refuses
a jitter above the delay). Fault timers run 20 s past the observation bound, so the ops
watchdog reverts a fault even if the lab never does.

A run goes through fixed phases:

1. **preconditions**, on fresh readings, for up to 10 s: the sources are not stale and
   their latest read did not fail (a failed read leaves an older value in place); the
   latest reads of bundle ranges, partition count and partition bundles succeeded and the
   partition inventory is known; every partition's owner's own ownership reply and the
   ZooKeeper dump showing its lock were both read fresh; and the per-partition readings the
   experiment itself uses were read fresh and without error (each target partition's open
   ledger for isolation and the bookie experiments, each partition's backlog for backlog);
   every ZooKeeper member says it serves by its own read, fresh within the ZooKeeper
   source's limit and without error (unknown, stale, failed or process-down is not
   serving), which is itself a quorum (the lab's combined quorum is not used); brokers are
   registered and answering, every partition is owned by a broker whose ownership evidence
   is current (below); producers and consumers
   are connected, each by an error-free connection observation in the last 6 s; at least 5
   sends were acknowledged and 5 messages received in the last 6 s, no reconciliation is
   draining, the ops helper lists no active fault, and the experiment's own checks (for
   example: a broker owns partitions and another is answering; the open ledger and ensemble
   were read for every owned partition; for a bookie target, that bookie registered
   writable by its own registry fact, read fresh and without error; for `slow-bookie`, the
   E/Qw/Qa of an open ledger whose ensemble holds the target). A broker target is named
   broker-N, and a bookie target bookie-N, and the lab bound its address to that compose
   container (`broker_identity` or `bookie_identity`: DNS plus the container's inspected
   addresses); otherwise the run refuses with the lab's reason. A check that cannot be read
   is not met. Unmet: the run is aborted, and says why.
2. **baseline**: a window of measurements before anything is touched. The target is
   then chosen again; if the target or its container changed, or a check stopped holding,
   the run is aborted.
3. **inject**: the fault through the ops helper, or the workload change. A fault on a
   broker or bookie target names its container (`expect_id`), so the helper refuses it
   (409) if that name now belongs to another container. The exact
   request and the helper's whole reply, with its commands, are kept; a failed request
   keeps the commands, results, instance ids and `mutated` the helper returned with its
   error. A failed injection counts as refused only when the helper said `mutated: false`.
   Otherwise the run restores the instance the helper named and verifies the target, and
   says so. When the helper named no instance, the run sends no restore and only checks the
   target's recovery (see restore, below).
4. **observe**: bounded; it ends early only on a measured condition inside the fault's
   verified window (for example: every partition the broker owned observed owned
   elsewhere, by a broker holding its lock, while the fault was verified in place, and acks
   flowing for 5 s: acks counted in each of the last 5 intervals, each touching the next,
   with no uncounted time between them). Nothing ends it early before the fault is
   verified over an interval.
5. **restore**: reverts, then **verifies recovery** from readings, for up to 120 s. The
   restore names the fault instance the run injected (`instance`), so the helper reverts
   only that instance. If the helper says that instance had already ended (`restored:
   false`), nothing is reverted, and `recovery.restore` records the instance, how and when
   it ended, and any other instance active on the label. If another instance now holds the
   label (409), the run reports it and leaves that fault alone; it does not retry. A restore
   by label alone is never sent: it would revert whatever fault holds the label then. When
   the run has no instance to name, it sends no restore (`recovery.restore.sent: false`).
   The note says "cleanup not bound to an instance: left to the ops helper's own timer (the
   fault's watchdog)", and what the next reading showed on the label; that fault is left
   alone. Recovery
   needs the fault (every fault of an outage, for `zk`) gone from the ops helper's list on a fresh
   reading, the container running (read from Docker every 5 s and again once every other
   check holds; a status read more than 6 s before the admission confirms nothing), and the
   node back (registered, answering and every partition
   owned by a broker holding its lock for a broker, plus its ZooKeeper registration back
   for `isolation`; for a bookie, registered writable and its data port answering, each from
   that bookie's own fact, read without error after the restore and fresh; for ZooKeeper, a
   quorum and every member serving, both from each member's own fresh read completed after
   the restore (a quorum: one member answering as leader or standalone, or a majority
   serving), where a member whose serving is unknown is not back; the workload as before).
   For a broker, a bookie and a workload change, the clients must also be connected, each
   observed after the restore and within 6 s. The container reads block, so before
   declaring recovery the run reads the lab again and ages that reading to the moment of
   admission: every reading's age grows by the delay, and a source past its limit is
   stale. Every check must still hold then, the clients' 6 s included.
   `recovery.evidence_age_s` says how long before the admission the judged reading was
   requested. Recovery not seen within the bound is reported as not verified.
6. **after**: a short window of measurements once recovered.
7. **reconcile**: drains and classifies every message of the run window (see the
   delivery contract).
8. **evaluate**: the verdict.

Experiments that need a minimum of acknowledgements (`proxy`, `slow-bookie`: 50) extend
the baseline and after windows, up to 90 s more, until they have them, and say so.

**Windows.** Each judge uses only evidence from its own window. For a fault the ops helper
reads back, the "during" window is the fault's verified window, `[verified_from,
verified_to]` (below), not the requested one; every fault-dependent judge and early stop
uses it. That window is closed at its start: the read-back that completes at
`verified_from` itself observed the fault in place, so evidence dated at that instant
counts. Without coverage, the requested window (injection to restore) is shown only as
the workload's own behaviour (`measurements.during.basis` says which). For a workload
change it runs from when every client runs with the new settings up to the restore, or up
to the reconciliation that precedes it. Nothing seen while recovering counts. An event
belongs to a window by when it completed (a probe by when its answer arrived, an ack by
when it was acknowledged). Per-second counters count only
whole intervals inside a window, added from their exact integer counts. Each interval is
the point's own `t_from` to `t_to` (wall); only an older point without them falls back to
`t − dt`. The intervals straddling its edges are reported apart (`edge`), never split by
guess, and do not count toward the counters' coverage. An interval whose wall length differs
from its monotonic length by more than 0.5 s (`clock_step_s`), or whose step cannot be
worked out, is attributed to no window at all; a summary reports those near it as a gap
(`clock_step_intervals`, `clock_step_unattributed_s`). No interval is ever given a nominal
one-second length. A point without a measured length (`dt`) is never counted. One that also
has no `t_from`/`t_to` has no known start: it lies in no window, and a summary counts those
measured inside it in `unplaced`. The uncounted time next to such a point has no known length
either: for stalls it is an evidence gap counted by number (`_stall_unknown_len_n`), and
the window's total of uncounted time (`counter_gap_s`) is null. A total of seconds that includes an interval of
unmeasured length is null (not known), never an estimate. A window whose recorded bounds
are out of order has `span_s` null, never 0. A window with no whole counted second in it measures
nothing: its totals and stalls are null and the verdict is inconclusive, never "0 errors".
A summary gives the longest stall with its span (`publish_stall_s`, `_from`, `_to`, and the
same for consume). It is marked ongoing (`_ongoing`) only when that same stall reaches the
last counted second of its own counter, and that second can end before the window does.
Each path has its own cutoff: `publish_counted_to` is the end of the last interval whose
acknowledgement count is known, `consume_counted_to` the same for the receive count. The
older shared `counted_to` is the publish one, so a record without the per-path fields
does not say where receiving was last counted. The
stall still going at that second, if any, is reported apart (`_tail_s`, `_tail_from`,
`_tail_to`; 0 when none), so a shorter stall at the end never makes an earlier, longer one
"ongoing". Whether work was pending is three-valued: yes, no, or not known (sends in
flight or errors not read; for consume, unconsumed messages past the accounting limit). An
interval that counted nothing while pending work is not known is an evidence gap, never "no
stall": it ends a stall, its seconds are `_stall_unknown_s`, and `_stall_lower_bound` says
the longest stall is at least `_stall_s`. With no stall established and some such seconds,
`_stall_s` is null (not known), never 0. `_ongoing` is null when an interval of unknown
work follows the longest stall, and `_tail_s` is null when the last counted interval's work
is not known. An interval whose own counter is not known (a counter gap, a clock step, a
missing count) and the uncounted time between two intervals are evidence gaps too, counted
in `_stall_counter_unknown_s` (the uncounted stretch by its wall length). An interval with
no measured length is counted in `_stall_unknown_len_n` instead, and makes
`_stall_counter_unknown_s` null. Either kind of
gap makes an established stall a lower bound and leaves "no stall" not known; `_ongoing`
is null when only gaps follow the longest stall, and `_tail_s` is null when the last
interval, or the stretch before it, is a gap. When an evidence gap lies directly before
the tail stall, it may have begun earlier: `_tail_lower_bound` is true and `_tail_s` is
only "at least". When either the tail or the longest stall is a lower bound, nothing
compares their lengths ("shorter", "different"). Stall intervals separated only by
evidence gaps may be one stall that went on through the gap. So a stall is said to have
ended (`_stall_ended` true) only when measured progress (an ack or receive counted) or
measured absence of pending work follows it, and a tail stall is a separate stall
(`_stall_tail_separate` true) only when such a measurement lies between them. Both are null
when only gaps settle it, and the verdict then says whether the stall ended or continued
through the unknown interval is not known. `_ongoing` is null too when gaps and other stall
intervals joined to the longest stall only by gaps follow it. When no interval's counter is known,
`_stall_s` is null and `_stall_counter_unknown_s` is the sum of those intervals' seconds,
never 0. A stall ends where two consecutive counted intervals do not touch (the next
starts more than 0.25 s from where the previous one ended). That tolerance is adjacency
only, for joining stall intervals and drawing, never coverage: a shorter stretch between
two intervals does not break a stall, but it is still uncounted time. Each summary lists
the stretches of the window that no counted interval covers, between intervals and at the
window's two ends (`counter_gaps`, at most 20, with `counter_gaps_n` and their total
`counter_gap_s`; `between_gap_s` and `edge_gap_s`/`edge_gaps` split it). They come from
the union of the intervals: every positive uncovered stretch is one, however short, and an
overlap covers only what it overlaps, so it never cancels a hole elsewhere. `covered_s`
is the length of that union of the counted intervals' wall intervals, each overlap
counted once; no monotonic length is mixed in. It is compared only with `span_wall_s`,
the window's wall extent (round 17), never with `span_s`, which can be monotonic. From
round 16, `counted_dt_s` keeps the
counted intervals' summed monotonic lengths apart (overlaps not merged; null when one has
no measured length). In older records `covered_s` was built from monotonic lengths, so it
can differ a little from the wall union. In records made before the ends were counted, `counter_gap_s` is
the time between intervals only, and in records made before the union, a stretch of up to
0.25 s between intervals was not counted. Each
summary also says how many deliveries the lab's anomaly classifier did not check
(`unclassified`), the seconds where that is not known (`unclassified_unknown_s`, which
includes every interval whose receive count is unknown: a counter gap or a clock step), and
whether the anomaly totals are therefore lower bounds (`anomalies_lower_bound`). Holes in
the window make them lower bounds too, since nothing counted or classified the deliveries
there and how many there were is not known: uncounted time between intervals or at the
window's ends (`counter_gap_s` above 0, or null unless `counter_gaps_n` is a number of 0 or below;
`edge_gap_s` above 0, or present and null), points placed in no window (`unplaced` above 0,
or present and null), and
clock-stepped intervals near it (`clock_step_intervals` above 0, or
`clock_step_unattributed_s` above 0 or null). The order judge's three measurement items
from such a window then give `unchecked` as null and name the holes. Measured
values keep their significant digits, so a nonzero one never shows as 0 (the slowest send
included). Unread, stale or failed readings decide nothing either way. Evidence counts only when all of its reads fall inside
the window: a ledger read that started before a window edge and completed after it decides
nothing. Recovery is judged only from readings taken after the restore.

**Backlog by read time.** The lab publishes a series point every second, but the backlog in
it can be an older admin reading repeated. So each point's backlog carries when its
partitions were read (`backlog_from`, `backlog_to`: the oldest and newest `stats_read_at`)
and the admin generation it came from (`backlog_gen`). A run counts a backlog in a window
only when both `backlog_from` and `backlog_to` lie inside it, and each generation once,
however often it was repeated (`backlog_readings` counts distinct generations).
`backlog_start_t` and `backlog_end_t` are read times (`backlog_to`), with
`backlog_start_from` and `backlog_end_from` beside them. A point from an older record
without read times, published inside the window, is counted in `backlog_undated` and not
used. The `backlog` verdict needs the start's newest partition read within 3 s after the
window opened, and every partition read of the end within 3 s before it closed.

**Run timing** is monotonic: phases record their own `took_s` and the record keeps
`marks_mono`. The run in progress (a frame's `run`, and `GET /api/runs/<id>` while it
runs) carries `phase_elapsed_s` (null when no phase is open) and `deadline_in_s`
(negative once past, null when the phase has none), from the runner's monotonic clock at
one capture, and `snap_age_s` (contract C53, amended by C53b). They are never saved. In a
frame they are as of the frame's capture and `snap_age_s` is 0, so the page ages them by
the frame's age only. In a GET answer the lab fills `snap_age_s` from the capture to the
end of serializing the reply, and the page ages them by `snap_age_s` plus the answer's
receipt age (the evidence dialog of a live run shows them). The page shows "for N s" and
"deadline in N s" (or "past its deadline by N s") from them; it never computes them from the wall
`phase_started` and `deadline`, which stay for correlation only. With a runner that does
not send them, the page shows those two as clock times only. Whether a reading was fresh at a reading of the run is judged by the lab's
monotonic age of it where the reading carries one (contract C51: a client's
`conn_read_age_s`, a bookie fact's `rw_age_s` and `port_age_s`, a partition's
`ledger_read_age_s`, `stats_read_age_s`, `claim_read_age_s`, `lock_read_age_s` and
`bundle_read_age_s`, a ZooKeeper member's `read_age_s`, the dump's `regs_age_s`), and the
compact readings keep those ages, and the registrations' C54 ages as the lab gave them. An age the lab sends as null is not known, so not fresh,
and is never rebuilt from wall stamps; a negative one is never fresh. Only an older
reading without the field is judged from the lab's own wall-clock stamps (a reading's
`read_at` against the reading's time). In which window an observation falls is judged from
the wall-clock stamps. The spacing between the ops helper's read-backs is its own wall
time, and the "traffic flowing" precondition counts series points by wall time, leaving
out any point dated after the reading. The runner compares wall and monotonic time between its own
marks: a step of more than 1 s between marks makes the run inconclusive. In addition, each
counter interval whose wall length (t_to − t_from) differs from its monotonic length dt by
more than 0.5 s (`clock_step_s`) is attributed to no window: its counts are a gap, reported
as `clock_step_intervals` / `clock_step_unattributed_s`. Other wall-timed observations
(readings, fault read-backs, backlog reads) carry no per-observation step check, so a step
that occurs and reverses between two marks is detected only where it falls inside a counter
interval. Series points reach the runner by the lab's delivery cursor (its incarnation and
a per-tick number), never by wall time, so a backward step does not hide the points that
carry its evidence. A point without a cursor is dropped and counted, and so is a cursor
reset (the lab restarted).

**Targets.** A broker target must be named `broker-N` and the lab must have bound its
address to that compose container: its address resolves to that container's name, and
the ops helper's container list lists that container running with the address among its
inspected IPs, from an inspection no more than 30 s old (the helper's own monotonic age of
the inspection when it built its reply, plus how long ago the lab received that reply). The target keeps the container's name and id
(`container`, `container_id`). A bookie target must be named `bookie-N` and be bound to
its container the same way (`bookie_identity`); without that binding a bookie run refuses
("no Docker identity"). Brokers and
bookies are compared by name, never by a label that carries " (last known)", so a relabel
is never a handover, an owner move, a new broker or a replaced bookie.

**Ownership evidence.** One policy decides whether a run knows a partition's owner at a
reading. It is used for handovers, owner moves, preconditions and recovery. The owner is
known only when all of these hold at the reading:

- the owner's claim was read without error, no more than 6 s before;
- the ZooKeeper dump showing the bundle's lock was read (`lock_known`), no more than 6 s
  before, and the lock carries no `lock_err` (after a failed dump read the lock is not
  current, however young the dump kept from before);
- the partition's bundle mapping was read without error, within the admin source's limit.

Otherwise the owner is unknown at that reading.

**ZooKeeper process-down evidence** (a member the ops helper stopped) is dated by the
Docker read-back that saw it (`read_back_at`), never by the reading that carried it. Its
age is the ops helper's own monotonic age of that read-back plus the fault list's age on
the lab's monotonic clock (`age_from: "monotonic"`). The helper's wall difference is used
(`age_from: "wall"`; a read-back stamped after the list is refused) only for a helper that
predates the field: a read-back with no `age_s` key, or a fault with no `checks` list. An
age the helper gives as null, negative or invalid is not evidence, and is never rebuilt
from wall stamps. Neither is a fault whose `effective.ok` is not true: after an ops
restart a fault says "not read back since ops started" until this ops reads it back. So a
wall-clock step on the helper can neither admit an old read-back nor refuse a young one.

**What the fault actually did.** The ops helper's read-backs of the run's fault are kept
beside the requested lifetime (injection to restore). Each fault is one instance, known by
the id the ops helper gave it (`instance`). A listing or history entry is joined to it only
when both carry that same id: one without an id is joined to nothing, and the run's fault is
then not covered. Each instance is judged on its whole history
of read-backs and the gaps the helper reports in them. A read-back is a point in time, so a
single one establishes nothing. Coverage needs at least two consecutive read-backs that
found the fault in place, no more than 25 s apart; between them the fault is assumed, not
measured, to have stayed in place, and the verdict says so (`fault_effect.assumption`, and
the item "assumed between read-backs"). The verified window (`[verified_from,
verified_to]`) runs from the completion of the first of those read-backs to the start of
the last; the window is closed at its start, since that first read-back observed the
fault in place. A failed read-back, one that said the fault no longer held, a gap the helper reports (other than older read-backs dropped), and a
fresh fault list that no longer lists the instance or lists it not active, each end
coverage there. Dropped older read-backs void any coverage before them. A fault that ends on
its own timer (the `zk` outage) counts as ended, not cut, only when the helper's history
says it ended `expired`; its absence from the list is not enough. For that the run reads
the helper's history, with every command (`/faults?commands=1`), when it evaluates. A
read-back counts only when it both started and completed inside the window, before the
restore; one still running at the restore brackets nothing. A read-back dated after the
fault list (or the history read) that showed it is not counted (`rejected_future`).
With several faults, the run's verified window is the intersection of their coverage,
never the union. Coverage counts (`covered: true`) only when that window starts within
25 s of the injection. If what is verified is shorter than 2 s,
the run is inconclusive. With no coverage (`covered: false`, with `why`), a fault
experiment is inconclusive and reports the workload's own measurements over the requested
window, labelled as such.

**Interventions.** Any request to the lab's API that can change the cluster or the
workload (`/api/workload`, `/api/action`, `/api/ops`, `/api/fault`, `/api/restore`,
`/api/reset`, `/api/unresolved/ack`) is kept
in every run active when it began, from when it began to when it was answered, with its
outcome (`pending` until then), and marked if it began before the run did. A failed one
keeps the lab's `mutated` from its error reply. It counts as refused only when that is
`false`; any other failure is recorded as failed, since it changed something (`true`) or
whether it did is not known (`null`). An older entry without `mutated` is not taken as
refused. One that was
not refused and was not answered before the baseline, a pending one included, makes the
verdict inconclusive: what was read cannot be attributed to the experiment alone. A run
keeps 100; past that the oldest refused one makes room, otherwise the new one is dropped
and counted, and a dropped one not known to be refused also makes the verdict
inconclusive. Changes made from a terminal are not seen.

**Reconcile and drain.** Loss can only be claimed after a complete drain in which every
delivery was identified (see the delivery contract), and draining asks the producers to
pause (at most 120 s, usually a second or two). So a run drains once, after recovery. Experiments whose restore restarts the
workload epoch (`order`, `proxy`) drain before restoring instead. A run stopped by request
skips the drain and says loss was not assessed.

**What a verdict may claim.** A verdict either starts "Measured:" and states only what the
run's readings show, with the measurements listed beside it, or starts "Inconclusive:" and
says why. The reasons it can give:

- the run was not started (a precondition did not hold, or stopped holding after the
  baseline), the injection failed, the run failed, was stopped by request, or the lab
  stopped mid-run (an interrupted record);
- fewer than 5 acknowledged sends in the baseline;
- the lab's own client counters cover less than 80% of the baseline or during window, or
  no whole counted second lies inside it (seconds with unknown rates are not zero traffic,
  and a second straddling an edge belongs to neither side);
- the ops helper's read-backs did not cover the fault (see above), or verified it in
  effect for less than 2 s;
- the workload change was not observed in effect (the clients did not all run with the
  new settings before observation ended);
- a request to the lab's API during the run could have changed what was measured;
- the admin readings were stale for more than a third of the observed seconds (broker
  experiments);
- fewer than 50 acknowledged sends in a window (`slow-bookie`, `proxy`);
- ZooKeeper was not observed without a quorum, from its members' own fresh readings, while
  the members' stop was verified in place, or no whole counted second lies inside the
  stretch without one (`zk`);
- the write and ack quorum of an open ledger whose ensemble holds the target was not read
  (`slow-bookie`);
- no new broker was observed joining, or none of the readings after it joined was fresh
  (`scale`);
- the subscription backlog was not read within 3 s of both the start and the end of the
  window, by the partitions' own read times (above), some of its readings were the
  broker's estimate or of unknown precision ("about N, estimated by the broker", or "N
  (precision unknown)"), or the consumers kept up (`backlog`);
- the order counters were not read for part of the window and nothing out of order was
  seen in the rest; the lab's classifier did not check every delivery of the window, so
  none out of order is not established ("at least N …; M deliveries not checked"); the
  window has time between counter intervals that nothing counted, unplaced intervals, or
  clock-stepped intervals near it; or too few messages arrived to tell, none first
  delivered out of order (`order`). Where not every delivery was checked, a measured count
  is "at least N". When only the window's ends are uncounted, the order judge concludes
  about the counted intervals only: "in the counted intervals (N s of the window's M s), …
  none first delivered …; … the window's ends are not covered by this".

It then adds whether recovery was verified and what the reconciliation found, or that
loss was not assessed. It says acknowledged messages "were not delivered" only after a
complete drain with complete accounting, and only when every delivery was identified or
nothing acknowledged is missing (the report's window counts 0 acknowledged messages not
observed delivered). That is the one delivery-evidence rule the page and the reassessment
apply too (contract C41). Otherwise it says "Loss not established" and that they
were "not observed delivered", naming the deliveries that could not be identified, and any
report inputs that contradict each other ("contradictory: …"). It
tells "delivery accounting was not complete" (reported false) apart from "the report does
not say delivery accounting was complete" (not reported). Its
measurements include "every delivery identified". Its anomaly counts (out of order,
delivered more than once, delivered again after a later message, processed more than once,
and the order judge's three) carry whether they are lower bounds: such a count's note
starts "at least N", and the page shows it as "≥N (M deliveries not checked)" or "≥N
(coverage not known)". Where a judge did not observe something (a bookie leaving the open
ensembles, a broker's registration going), it says "not observed" with how many fresh
readings it had, never that the thing did not happen. Totals come from the exact integer
counts the lab keeps per second; a total over older series points that have only rates is
rebuilt from them and said as "about N".

**Fencing evidence** (`isolation`) is claimed only when all of these were observed before
the restore: the broker's ZooKeeper registration absent from a fresh `dump` after it had
been seen; the ownership znodes of its partitions' bundles held by other brokers' sessions
while its registration was absent; every partition it owned owned by
another broker holding the lock; the ledger each partition wrote before the fault read
(fresh, OPEN, without error); for every partition, an acknowledgement after the takeover
on a newer ledger than that one; no acknowledgement on an older ledger more than 1 s after a
newer one's first acknowledgement in the window, with no such ack time dropped and no ack past
the 32 ledgers tracked per partition; the isolated broker never observed claiming a
partition without the lock after the takeover; and the isolated broker itself, asked
directly after the takeover, **answering** before the restore and not reporting its old
bundles. A broker that gives no answer after the takeover is not evidence of anything.
Otherwise the verdict says "Fencing not established" and lists what was missing. Acks on
an older ledger within that 1 s may be the client's callback timing, so they do not count
against fencing. They are still kept (`stale_acks_in_grace`, with their times), and the
verdict names them: it never says no acknowledgement arrived on an older ledger when one
did. A missing
registration is not an ended session: a session can outlive its registration znode, and the
lab does not follow the original session id to its end, so the verdict never says the
session expired. When the broker is seen claiming partitions without the lock, the verdict
names who held the lock then (another broker, or no broker).

**Evidence records.** Every run is kept as one JSON record: the phases with their
outcomes, the preconditions as observed, the target, every action with its request,
reply and commands, the interventions, every command the ops helper ran for the run's
faults (the watchdog's and the periodic read-backs' included, read when the run ended),
the fault's requested and verified lifetime (`fault_effect`), the measurements per window
(baseline, during, after), the recovery checks, the reconciliation, the verdict, a reading
per second (with each partition's owner, ledger, lock owner and when each was read, each
ZooKeeper member's serving and each client's connection with their own read times, each
bookie's registration and data port facts with their own read times and errors, and each
listed fault's instance id, read-backs and gaps), the
per-second series, the events, broker probes (when each was asked and answered, and its
error), acknowledgements per ledger (with the times of acks on superseded ledgers) and
acknowledgement seconds (per second, the first and last ack and the longest time between
two consecutive acks, per ledger and per partition across all ledgers), the acks on an
older ledger within the 1 s grace, versions at the
baseline, the message
records with a finding inside the run window (at most 500), and the capture limits: what
was sampled, how, and how much was dropped. The page shows it and downloads it as JSON.
Its fault section shows the requested and verified windows, the read-backs not counted
because they were dated after their list (`rejected_future`), what was assumed rather than
measured (`assumption`), whether the helper's fault history was read, and how each fault
ended (`ended_how`).

**Run history.** Runs are saved to `LAB_DATA_DIR` (`/data/runs`, the `runs` volume in
compose, so they survive a rebuild), one file per run, newest 200 kept. If the directory
is not writable, runs still work, kept in memory until the lab restarts; if one run's save
fails, the run and the store say so (`persist_error`, `store.unsaved`). A record a stopped
lab left marked running is rewritten at start as interrupted, with the phase it stopped
in and an inconclusive verdict, so the file, the history and the page agree. Records are
read as strict JSON, at any depth: `NaN`, `Infinity`, numbers that overflow to infinity
and integers beyond a double's range are refused. They are checked for the nested shapes
the history and the evidence views read. Command entries are checked for the fields the
page renders. An older record's bare argument list is served as a command record whose
state and exit code are not known (`cmd_from: "bare list"`). An entry that names its
command only by `argv` is served with that as `cmd` and `cmd_from: "argv"`, keeping
`argv`; this is done when the run records an ops reply and when a saved record is read. A malformed command in an ops reply is recorded as an
`unreadable` placeholder that keeps the original as `raw`. A file that fails is left on disk untouched,
outside retention: pruning never deletes it, and the history lists it as `unreadable`, with
why, and the store names it in `bad_files`. It never stops the lab starting.

**Saved verdicts reassessed.** A saved verdict's text is kept as it was saved: it is the
historical output. When a run is served (`/api/runs` and `/api/runs/<id>`), its loss and
processing claims are checked again against the evidence the record keeps, under the
current rules (`reassessed`, contract C39). A loss claim ("were not delivered", "were never
delivered", "were not stored", or an "acknowledged, never delivered" measurement row)
stands only when the retained report shows a complete drain, complete accounting and every
delivery identified, each explicitly (identity is not needed when the report counts 0
acknowledged messages missing), by the same rule as the live verdict (contract C41). The
number the claim states is checked too: "7 acknowledged messages … were not delivered"
against the retained window's count of acknowledged messages not observed delivered. It is
not supported when any of them is reported false, when the stated number differs from the
retained count, or when it says sends were not stored (never measured). It cannot be
checked when any is not reported, no report was kept, the report keeps no such count, or
the stated number cannot be read. Report inputs that contradict each other are named. A
report's "every received message was processed" stands only when identity is complete.

An order claim is reassessed too (contract C49). A saved "none first delivered after a
later message" over the whole window stands only when the record shows no hole in the
window, every delivery classified, and its first-delivery order counters known to be 0
(`reordered`, or `ooo` in older records, at 0, and `reordered_unread_s` at 0). The
evidence is combined, never chosen: the saved summary and the window rebuilt from the
retained series by the current rule (so a short hole an older record missed shows) both
count, and where they disagree the worse one stands. A count above 0, a count not
measured, or unread order counters in either makes the claim not supported; a record
that keeps no such counter, in its summary or its retained series, leaves it unknown. A
counter or unread duration that is not a usable value (a string, a bool, a negative or
fractional count) is never a known 0: it leaves the claim unknown and the reason names
it. Completeness follows contract C56: the holes include the hole fields that are above 0
or present as null, and `covered_s` short of the window's wall extent (`span_wall_s`) by
more than a tenth of a second beyond the uncounted time the record already states. An
older record without `span_wall_s` is compared with `span_s`, and its shortfall counts as
a hole only above max(0.1 s, 0.1% of `span_s`); a smaller one leaves completeness
unknown, since the two clocks can run at slightly different rates. "complete" needs
`edge_gap_s`, `between_gap_s` and `counter_gap_s` present, valid and 0. Hole fields that
are partly missing or invalid leave it unknown ("whole-window completeness is not known
…"). A claim scoped to the counted intervals ignores only the window's ends; a shortfall
the hole fields do not place may lie anywhere, so it always counts, even beside other
holes. Most unscoped "none" verdicts saved before this rule are not supported, since
nearly every real window has uncounted ends.

A count claim ("with a Shared subscription N of M deliveries were …") is checked against
the record's own window count and the window rebuilt from its series. It is not supported
when the record contradicts it, and unknown when it cannot be checked. An order-anomaly
row saved as exact (or saved before rows had an exactness flag) while the window has
holes, unread order counters or unclassified deliveries, or whose completeness is not
known, is listed in `reassessed.rows` and shown as "≥N" with why; an old `lower_bound:
false` never overrides that evidence. An order-judge row whose own window counter
contradicts it is listed as disputed (`lower_bound` null, `disputed` true, `counted` the
window's count), and one whose counter is not usable as not established
(`completeness` "unknown"). The page shows either as "N? (not established: …)", never as
exact and never as "≥N": a contradicted number is no lower bound. A "duplicate
deliveries" row written by the reconciliation is exempt from the ordering window's
reassessment and keeps its saved value: it counts the reconciliation's deliveries, not
the window. `reassessed.rules` is "C56".

The page shows the result next to the saved verdict and in the
history row ("This saved verdict's loss claim is not supported under the current rules:
…", or "cannot be checked", and the same for an order claim), with the saved text under
"As saved:". A run without the field is said to be not reassessed.

## Delivery contract

The workload is a chat: conversations with Zipf-skewed activity from a seed, one writer
each, keyed by conversation id. Every message is tracked as attempted, then acked,
rejected (refused by the client before it left) or ambiguous (failed after it may have
reached the broker), then received and processed (acknowledged by the consumer). Ordering
is checked per conversation. Producers do not batch (`meta.producer_config`): each message
is its own entry.

The only evidence is what the clients saw: send answers and deliveries. So a message is
"delivered" or "not observed delivered", never "stored" or "not stored": whether the broker
stored a message the consumers did not get is not measured. An ambiguous send that was
never delivered may or may not be in the topic.

**Epochs.** Changing the subscription type, mode, conversations or seed restarts the
client apps: every old app is stopped and joined (up to 45 s) before the new epoch starts,
and a late callback from an old app is not counted (`fenced`). An app that does not stop in
time, or whose client close failed, is left behind (`left_behind`) and fenced: a consumer
counts and acknowledges a delivery only under its gate, after checking it was not stopped,
so once the lab has taken that gate after the stop, every later delivery is refused
(negatively acknowledged, so the broker redelivers it to a current consumer) and counted
(`fenced_deliveries`). If a left-behind consumer's gate cannot be taken (it is busy with a
delivery and may still acknowledge it), the restart is refused (502), no app runs, and it
can be tried again (its reply says `mutated: true`: the old apps were stopped). Changing
the producer count pauses the producers, and every producer must acknowledge the pause
(else the change is refused with 409 and the count is not changed; the producers were
paused and released again, so the reply says `mutated: true`); then it
waits up to 40 s for their in-flight sends, so a conversation never has two writers; if
sends were still in flight, the epoch carries a caveat that an ordering finding may come
from the handover (an epoch keeps its newest 20 caveats and counts the rest,
`caveats_dropped`). A reconciliation report from an earlier epoch is kept as `previous`,
labelled as another epoch, never shown as the current one.

**One lifecycle at a time.** A workload change, a reconciliation and adding a partition
share one lock. A workload change waits for it (up to 140 s); a reconciliation or a
partition add is refused at once while it is held, and a workload change is refused while
a reconciliation drains (409 in each case). Adding a partition reads the topic's
partition count from its partitioned metadata just before and asks for one more.

**Drain and reconcile.** The producers are asked to pause, and each must acknowledge the
pause (it is between two sends; 5 s each). Then the lab waits until every send is answered and every
acked message is received and processed, or nothing moves for 20 s, at most 120 s, and
classifies every message of the epoch. The drain is complete, and loss can be claimed,
only when:

- every producer acknowledged the pause (so sending has stopped) and no send is
  unanswered, and accounting is within its limit;
- the old epoch's consumers are fenced (a new epoch does not start otherwise, above);
- if acked messages are missing: every current consumer is alive and shown connected by
  an observation taken after the drain began and no older than 6 s, both on the lab's
  monotonic clock (otherwise the drain is inconclusive, naming the consumer), and the
  subscription backlog is 0, read in an admin pass that began after
  the drain (the second cluster reading published after it; pass order, not clocks), with
  a fresh, complete partition inventory (the partition count read successfully in that
  pass, every partition that acknowledged a send of the epoch within it, and every
  partition's backlog read from its owner in that pass) and a precise backlog: every
  broker that reported one says `exposePreciseBacklogInPrometheus` is `"true"` in its own
  runtime configuration (`GET admin/v2/brokers/configuration/runtime`). With the default,
  `false`, Pulsar's Prometheus backlog is an estimate, so it cannot establish 0; compose
  sets it to `true`. The consumers are checked again after the backlog is verified, since
  that read waits for later admin passes: a consumer that disconnected or whose
  observation went stale meanwhile leaves the drain inconclusive ("after the backlog was
  verified: …"). Each check reads a consumer's connection observation as one snapshot.

An unread, stale, incomplete or estimated backlog is not 0. Processing that did not finish
is reported on its own.

A complete drain is not enough to claim loss. Loss ("were never delivered") and `lost`
records also need complete accounting and every delivery of the epoch identified
(`identity_complete`). A delivery whose payload could not be read may be any message not
observed delivered. With such deliveries, missing messages are reported as "not observed
delivered; N deliveries could not be identified, so they may be any of these", and their
records are `unresolved` with that reason. A delivery of an earlier epoch or an unknown
conversation is identified, as foreign, so it does not count against this. With an
unidentified delivery, "every received message was processed" is not established either
(`processing.complete` is null) unless an identified message is known to be unprocessed.

The lab, the guided runs and the page apply one rule to a report (contract C41; the shared
cases are in `tests/c41_cases.json`):

- identity is false when any unreadable count (on the report, its `totals` or its
  `window`) is above 0, or when any `identity_complete` flag is false; true only when a
  flag says true and nothing says otherwise; else not known. Zero unreadable without a
  flag is not identity.
- loss needs a drain, `coverage.complete` and identity, each explicitly true. A missing or
  null value is a reason, never a pass.
- "held" needs a drain, `coverage.complete` true and the window's count of acknowledged
  messages not observed delivered exactly 0. Identity is not needed then: an unidentified
  delivery cannot hide a missing message when none is missing.
- "every received message was processed" needs `processing.complete` true, identity
  true, and accounting not reported incomplete.

Inputs that contradict each other are named, and each resolves to the side that
establishes nothing: an `identity_complete` true beside an unreadable count above 0, flags
that disagree, a report that says drained while its window says it did not, or processing
complete while accounting is incomplete. The window's `unreadable` is the epoch's count,
since which messages the unidentified deliveries were is not known.

On the page, a loss that is not established reads "not established as lost: …", and a
`violated` badge that rests only on that loss reads "? loss not established". A `held`
verdict that is not established reads "? held not established", with each reason, and
"every acked message was delivered" is not stated. The report also lists any
"Contradictory evidence: …".

Order is scored two ways, never mixed: `reordered` counts messages whose first delivery
came after a later message of the same conversation (the contract's order), and
`dup_reordered` repeat deliveries that arrived late; a series' `ooo` is their sum. A
reconciliation's window counts are of message identities, not deliveries (a message
delivered three times is one of `dup_messages`); `reordered`, `dup_messages`,
`dup_reordered_messages` and `dup_processed_messages` count messages attempted in the
window. The classification runs in chunks, releasing the lab's lock between them, even
inside one large conversation.

**Classification coverage.** The per-second anomaly counts (duplicates and out-of-order
deliveries) cover only the deliveries the lab's classifier checked. A delivery past the
accounting limit, of another epoch, of a conversation the epoch does not know, or whose
payload could not be read is received but not checked. Each series point counts those in
`counts.unclassified` (a count with no rate; null with a counter gap, when coverage is not
known), and sets `anomalies_lower_bound` when it is above 0. Then the point's duplicate and
order counts are lower bounds. Each client carries its own `unclassified` total, like its
other counters. The epoch's delivery totals carry the same coverage over its lifetime
(`delivery.unclassified`, `delivery.unreadable`, `delivery.classification_complete`).
A reconciliation then says "at least N" in its duplicate and order findings, adds a
`classification` finding with the breakdown, and is inconclusive when any payload could not
be read (which message it was is not known).

Every anomaly total the page shows follows one rule: the charts, the anomaly lane, the
clients table, the delivery card's tiles, a saved run's window totals and verdict
measurements, and the reconciliation's findings and run-window counts. For a run saved
before verdict measurements carried their coverage, the page gives each of the seven kinds
of anomaly row (and their older names) the coverage of the judge that made it: the
reconciliation's coverage for the reconciliation's rows, and the `during` window's
classification coverage for the order judge's three. When the record lacks that evidence
(no reconciliation, a skipped one, no `during` window), the row shows "≥N (coverage not
reported)". An older "duplicate deliveries" row, a name both judges used, is placed by
where it stands in the record. Directly after "out-of-order deliveries" it is the
reconciliation's, which always wrote its row there. After one of the order judge's rows in
an `order` run, or in a record with no reconciliation (none, or a skipped one), it is the
order judge's. Otherwise which judge wrote it is not clear, and the row gets the less
complete of the two coverages, saying so. Unless coverage is complete, a total shows
as "≥N (M deliveries not checked)", or says that whether every delivery was checked is not
known, or that the lab did not report coverage. It never shows a bare 0 then. A saved
run's totals also count the seconds whose coverage is unknown, and its order totals the
seconds whose order counters were not read. Every count of a saved run's window, anomaly
or not, is "at least" when the window has holes (contract C42): uncounted time between
counter intervals or at the window's ends (C44), points placed in no window, or
clock-stepped intervals. A hole whose field is present but null is of unknown size.

The contract is "held", "violated" (loss, a rejected message delivered, or a first
delivery out of order) or "inconclusive" (the drain did not complete, and why; or the
accounting limit was reached; or nothing was sent; or a delivery could not be identified).
Without a complete drain, acked messages not received are "not received yet", not lost.
After a complete drain with an unidentified delivery, they are "not observed delivered",
not established as lost. The page shows why the verdict is inconclusive whether or not the
drain completed, and marks a `loss` finding that lacks any of these conditions as "not
established as lost".

**Accounting limit.** Sequence numbers are kept as ranges, so in-order traffic costs
almost nothing and each gap costs one range. One epoch may hold at most 250,000 ranges;
past that the lab stops tracking message identities, says from which attempt on, and
every reconciliation of that epoch is inconclusive (`delivery.coverage`).

**Message records** keep every message that had a delivery finding, each finding as its
own flag with its own time (a message can be redelivered, duplicated and out of order at
once; `out_of_order` says whether it was the first delivery or a repeat): `duplicate`,
`out_of_order`, `redelivered`, `send_error`, `rejected_send`,
`ambiguous_send`, `unresolved`, `lost`. `lost` is set only after a complete drain with
complete accounting in which every delivery was identified; otherwise a message not
received is `unresolved`, with the report's reason. The store is bounded (20,000 records, 64
timed findings and 8 notes each); when full, the oldest goes and a counter says how many. A
reconciliation hands at most 1,000 message ids per finding to the records. The drill-down
searches by flag, message id or conversation and time window, newest first, up to 1,000 at
a time. A time window matches by the time of each finding, not a record's lifetime, and
says how many matched, how many might (findings past the per-record limit), and how many
were dropped.

## Internals cards

**Ledgers.** Per partition, from BookKeeper's ledger metadata, read from a bookie's HTTP
API (never from a broker): every ledger whose metadata names the partition's managed
ledger, the newest 4 shown, each with its metadata state (OPEN, IN_RECOVERY, CLOSED), its
E/Qw/Qa and its ensembles in ensemble order; entries and size only once it is CLOSED. The
cursor ledgers are listed by cursor name with their state. The ledger count is the ledgers
BookKeeper still lists, which includes trimmed ones not deleted yet. The ledgers are kept
in a catalog read incrementally: every pass lists the ledger ids, forgets deleted ones and
reads metadata only for ledgers not yet classified (newest first) and for this topic's
ledgers not yet CLOSED, at most 400 reads a pass, keeping the newest 50,000. A ledger
left unplaced by either limit, by a failed read or by metadata that does not say what it
belongs to is counted as unresolved; while any is, a partition's ledger count is unknown
and its current ledger says why, since the missing one could be its newest. Not shown, because
only the owning broker has them and asking it for a topic's internal stats can make it
take ownership: the last confirmed entry, the open ledger's entries and size, and every
cursor position (read, mark-delete, acknowledged-ahead ranges, entries consumed). Each
ledger carries its read time and error. Both completion clocks of a metadata read, wall
and monotonic, are taken in the worker that read it, when the server's answer returns, so
a read collected late is never made to look younger. From round 16 the catalog carries
lab-monotonic ages (contract C54): each chain entry's and cursor's `read_age_s`, a
partition's `read_age_s` (its listing) and `current_ledger_read_age_s`, and the coverage's
`listed_age_s`. A ledger whose metadata could not be read makes
its partition say that its membership is unknown. From round 17, when no bookie answers
the ledger listing, the lab keeps the last good catalog and marks it with the failure:
the coverage carries `listing_error`, `listing_failed_at` and `listing_failed_age_s`, and
each partition's detail `listing_error`. The catalog keeps its last good listing's times,
so it shows its real age. Frames also carry the ledger metadata source's error as
`source_error` on the coverage and on each partition's detail.

**ZooKeeper: who holds what.** From `dump` on the leader, which lists every session with
its ephemeral nodes and its recorded expiry time, and `cons` on every serving member,
which says whether a session still has a connection: broker registrations
(`/loadbalance/brokers`), bookie registrations (`/ledgers/available` and `.../readonly`)
and the namespace's bundle ownership znodes, each with its session, expiry and connection.
A bundle's owner is the broker whose registration is held by the same session. An
ephemeral node cannot outlive its session; it can be deleted earlier.

The registrations are dated by the dump (`regs_at`, its completion). Connection state has
its own times, since `cons` is read after the dump, one member after another:
`conns_read_at` (the earliest successful `cons` completion), `conns_started_at`,
`conns_from` and `conns_to` (the start of the earliest successful `cons` read and the
completion of the latest: the span the lists were read over), `conns_member` (the members
read) and `conns_err`. The view, the registry and each registration carry the span. A
session listed by a member is connected, with `connected_by` and `connected_at` (that
member and its own read's completion), so each session keeps its own time. From round 16
each of these stamps has a lab-monotonic age at the frame's capture (contract C54): a
registration's `connected_age_s`, `conns_from_age_s` and `conns_to_age_s`, and the view's
and registry's `conns_started_age_s`, `conns_from_age_s` and `conns_to_age_s`; the page
dates them by these ages, never by wall differences. `connected` is
false only when every member's list was read and none listed it. That means only "not
listed in the lists read over that span". It does not establish a disconnection: the lists
are read one after another, so a session that moves from a member not read yet to one
already read is in none of them while connected throughout. Where any member's list was not
read, for any reason, connected is unknown, not false: its `cons` failed, it could not be
asked, or it said it is not serving (an answer about serving, not a connection list).

The page follows the same evidence. A connected session is dated by its own
`connected_at` and `connected_by`. A session no list named reads "not listed in the
connection lists read over [from–to]; whether it is connected now is not established"; the
page never says "disconnected" from this evidence. Those lists count as recent only while
`conns_from` is within the source's limit and `conns_err` is null. When a session's
evidence is not current, the page says "connection unknown now; last observed connected"
or "…; last read: not listed", never "connected", on the ring of a silent broker too. The
event for a registration that left the dump says the same: last seen not listed over that
span, which does not establish it was disconnected.

A reply that is a whitelist denial or truncated is an error, never an empty list, and so is
a `dump` whose sessions or ephemeral-node sections do not match the sizes they state. The
dump's own connections section is a separate evidence path from `cons`: it may list fewer
lines than its header states, for reasons not established here, and is then accepted, but
it is only checked, never used for `connected`. A session's `connected` comes only from the
`cons` reads above. The expiry is the
server's clock, read with its printed time zone (an ambiguous zone leaves it unknown). The
lab reads ZooKeeper only with four-letter words. It opens no ZooKeeper session itself. The
bookies' HTTP service, enabled for observation, holds its own ZooKeeper connection from
bookie startup (see [What the observer reads](#what-the-observer-reads)), so the setup is
not claimed to add no session.

**ZooKeeper members and quorum** are three separate facts: whether the lab could reach a
member, whether the member said it serves, and whether there is a quorum (true when a
member answered as leader or standalone; false when so many said they are not serving that no majority
is left; unknown otherwise). A member the lab cannot reach is never taken as down: the
fault may be between the lab and it. The leader's znode count, sessions, latency and
outstanding requests are unknown when there is no leader or the metric is missing or
invalid (a count that is not a non-negative integer, a negative latency, or two
conflicting values for one key). A
member the lab cannot reach while the ops helper's fault list has it stopped or killed,
read back as not running at most 25 s ago (by the age above), is shown as down by that fault
(`process_down`), and only then counts toward "no quorum". A guided run does not take the
lab's combined quorum: it works the quorum out again from each member's own evidence, fresh
at the reading and without error (or current `process_down` evidence), and inside the window
it judges: true when one member answered as leader or standalone, or a majority answered
serving; false when so many were seen not serving that no majority is left; unknown
otherwise. When the lab first sees no quorum, or an unknown one, it dates that from the
completion of the member reads that showed it, not from before them, and keeps the span of
those reads (`members_read_from`, `members_read_to`).

Each member is asked `mntr`, then `srvr`. The later reply is the answer: when `srvr` says
the member is not serving, or names another role, after `mntr` said it serves, the member
takes `srvr`'s answer and `inconsistent` keeps both replies with their times. A `srvr`
role the lab does not know leaves the member "unreadable", serving unknown. `read_at` dates
the answer the member's serving comes from; `mntr_read_at` and `srvr_read_at` date each
command's own reply, and `stats_read_at` the numbers `srvr` gave (role, zxid, connections,
znodes). The ephemeral-node count comes from the earlier `mntr` and has its own time,
`ephemerals_read_at`. The leader's znodes, sessions, latency and outstanding requests are
dated by `leader_stats_read_at` (the leader's `mntr`). The page dates a member's serving
only by its own `read_at` (never by the time of the whole pass, and it shows the member's
error). In the member table each number is dated by the read that gave it: role, zxid,
connections and znodes by `stats_read_at`, ephemerals by `ephemerals_read_at`. A number that
is not current is greyed, with its own age beside it. The "Answer read" column is dated by
the serving answer's `read_at` and carries that answer's error.

**Node readings**, each with its own read time and error, keeping the last good value
when a read fails:

- each bookie's two facts, each from its own source and with its own read time and error:
  registered writable (the bookie registry, read through ZooKeeper), and its data port (a
  TCP connect from the lab, every second). The port is "refused" only when the connection
  attempt was refused. That is an outcome only: whether anything listens is not
  established, since an iptables REJECT rule refuses too. A timeout, a DNS failure or an
  unreachable network leaves it unknown, with the error (`reachable_err`), since the fault
  may be between the lab and the bookie. `port_err` is the port source's own read error
  only. A probe older than its source's limit is unknown. The page checks each fact
  against its own error and its own source's age limit: an errored or stale fact is shown
  as unknown, with its last value as history. A frame's bookie facts are built from the
  registry and port readings that frame captured. After a failed registry read,
  `registered` is unknown; after a failed port read, `reachable` is unknown, with
  `reachable_err` saying the probe shown is the one kept. A bookie is drawn unless it is both
  not registered and refused, each from a current, error-free read: a failed read never
  hides a bookie or shows it as gone.
- each bookie: its mode, RW or RO (`/api/v1/bookie/state`); entries added and adds per
  second (the successful `bookkeeper_server_ADD_ENTRY_count` in its `/metrics`, a rate
  between two readings of the same process, by `process_start_time_seconds`, over a
  monotonic interval; none across a restart); disk free and total (`/api/v1/bookie/info`).
  The disk is the bookie's ledger directories, a container volume on the one host disk all
  containers share, so it is not a per-bookie disk.
- each ZooKeeper member: its role, zxid (epoch and counter), client connections, znodes
  (`srvr`) and ephemeral nodes (`mntr`).

## Charts, fault bands, anomaly lane

The four charts share a time axis, a crosshair and a tooltip with nearby events; a click
replays the whole lab from the frame of the point clicked. Fault intervals are drawn as red bands on every
chart: ended faults from the ops helper's history, active ones from the newest reading,
drawn up to now only while the fault list is fresh, one band per fault instance
(`instance`). A light band is the fault's requested lifetime (injected to reverted), not
proof that it held throughout. Inside it, the solid part follows the runner's per-fault
read-back rules. A band is one fault's historical coverage, from the fault record it is
drawn from. It is not the run's eligibility: a run also joins read-backs across listings by
instance, ends coverage when a listing no longer shows the fault, needs history saying a
timed fault expired, and intersects several faults. So a band can show coverage a run
would not count. The rules:

- a read-back is admitted only when both ends of its span lie inside the lifetime, and
  neither is later than the fault list that showed it;
- none before a gap that says older read-backs were dropped;
- at least 2 read-backs that found it in place, no more than 25 s apart, with no gap the
  helper reported between them;
- only the first such run of read-backs is drawn;
- the solid part runs from the first one's completion to the last one's start.

That the fault stayed in place between those read-backs is assumed, not observed, and the
band's tooltip says so. An ended fault's band is built once, and the list of bands once per
frame. The anomaly lane marks, per second,
publish errors, receive errors, duplicates, out-of-order deliveries, redeliveries and
publish stalls (sends pending, none acknowledged), plus the fault intervals and the
seconds with no measurement at all. Without full classification coverage (see the delivery
contract), a duplicate or out-of-order hit in the lane says "≥N (M deliveries not checked)"
in its tooltip, and a second that found none is outlined, not empty, since that 0 is not
established. The charts follow the same rule (a dashed line, "≥" in tooltips and the
legend), and so do the clients table ("≥N", with why), the delivery card's tiles and the
reconciliation (see the delivery contract). On the map, a client's gauge (a producer's pending
sends, a consumer's permits) is one bar scaled with `transform: scaleX`, so updating it
causes no layout. Labels that must be squeezed to fit are measured together once per
animation frame, and only when their text or room changed. The charts take their widths
from a `ResizeObserver`, so drawing them reads no layout once it has reported. Charts and
the lane place each point over its own interval, `t_from` to `t_to` (an older point without
them, `t − dt` to `t`). A point with neither endpoints nor a measured `dt` has no known
interval: it is not drawn, and its time stays uncovered. No point is given a nominal
one-second interval. A point whose wall clock stepped by more than 0.5 s over its interval
(`clock_step_s`, or recomputed from its endpoints and `dt`), or whose step cannot be worked
out, is not placed (the runner's rule): lines break there, its time shows as uncovered, and a red
mark's tooltip says why: the step as worked out, with its direction and size, or that it
cannot be worked out, with no direction. Frames and points are admitted by the lab's
delivery cursor (its incarnation and a per-tick number), never by wall time, so a backward
step never drops a frame; a new incarnation (the lab restarted) resets the lists. A second with no reading, or with a counter gap
(rates null), is a break in the line and grey in the lane, never zero. A nonzero measured
value never prints as 0:

- counts and rates keep two significant digits below 1, and print "<0.01" below 0.01;
- durations in milliseconds (latencies, trace offsets) keep two significant digits below
  10, and print "<0.01" below 0.01 ("0.1 ms", not "0 ms");
- ages and other durations in seconds are rounded, and one that rounds to 0 prints as a
  bound ("<1s", or "<0.1s" where tenths are shown).

An event's tooltip gives its count and interval with the rate ("1 in 201 s (<0.01/s)").
Each backlog point keeps its own precision: a stretch touching a point whose backlog was
not precise is dashed, and its tooltip and the legend mark it "~". The backlog's tooltip
also says when it was read, from its own `backlog_to`, not from the point's own time (its
measurement, `t`; `published_at` is when it was published), with the span when its partitions were read at different times and the admin
generation it came from. The legend gives that read's age when it is more than 2.5 s old.

A broker that dies takes only its partitions' traffic with it: the others keep acknowledging,
so no second has zero acks and the whole-workload stall reads 0 s. Run verdicts therefore
also give the longest silence on one partition, and the peak of sends in flight. A run
keeps, per partition and second, across all of that partition's ledgers
(`ack_seconds_partition`), the first and last acknowledgement and the longest time between
two consecutive ones inside that second. When an ack arrives out of time order, that
second's longest gap is only an upper bound. An older record has only per-ledger seconds;
where two ledgers' spans of one partition overlap, an ack on one may split the other's gap,
so those gaps give only bounds. So the silence is reported as what is
established (`s`, a lower bound) and the longest it can be (`s_max`); the verdict says "at
least `s` (up to `s_max`)" unless the two are equal. Sends are not recorded per partition,
so a partition's silence means no ack arrived on it, not that a send was waiting on it. A
partition acknowledged within 5 s before the window is judged from the window's start; one
first acknowledged inside the window is judged only from that first ack, and the verdict
lists it as not judged before then. The silence is unknown when some ack times were not
kept.

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `LAB_CLUSTER` | `lab` | Pulsar cluster name (tenant `allowedClusters`, `brokers/<cluster>`) |
| `PULSAR_ADMIN_URL` | `http://localhost:8080` | admin REST base; reads fall back to live brokers directly |
| `LAB_DIRECT_URL` | `pulsar://broker:6650` | service URL for "direct to owner broker" mode |
| `LAB_PROXY_URL` | `pulsar://proxy:6650` | service URL for "proxy" mode; its host is also asked for the proxy's metrics on :8080 |
| `BOOKIE_HOST` | `bookie` | first bookie to ask for the bookie list and ledger metadata (bookie HTTP API on :8000) |
| `ZK_HOSTS` | `zk1:2181,zk2:2181,zk3:2181` | ZooKeeper members, read with four-letter words only |
| `SESSION_TIMEOUT` | `30` | seconds; the session ring's scale only while no broker's runtime configuration gave its session timeout. Shown as assumed, never as read from the cluster |
| `LAB_SAMPLES_PER_SEC` | `8` | real messages followed end to end and drawn on the map, at most this many a second (0: none) |
| `LAB_OPS_URL` | (empty) | the ops helper; compose sets it. Without it there is no fault bench and fault experiments stop at their preconditions |
| `LAB_ALLOWED_HOSTS` | (empty) | host names besides IPs and localhost the page may be reached by (`name` exact, `.suffix`) |
| `LAB_DATA_DIR` | `/data/runs` | where guided runs are saved, one JSON file each |
| `LAB_PROJECT` | `pulsar-crashlab` | the compose project name, stripped from container names to get node names |
| `WEB_HOST`, `WEB_PORT` | `127.0.0.1`, `8091` | where the UI listens |
| `LAB_CLIENT_LOG_FIFO` | `/run/lab/pulsar-client.fifo` | the FIFO the Pulsar client library's native logger writes into |

The ops helper reads `OPS_PROJECT` (default `pulsar-crashlab`: the containers it may act on
are `<project>-<what>-<n>`), `OPS_TC_IMAGE` (default `<project>-ops`, its own image, which
has `tc` and `iptables`) and `OPS_STATE_DIR` (default `/state`, where it keeps
`faults.json`) and `OPS_BROKERS` (default 2: the base broker count that Reset
infrastructure scales back to). Compose reads `PULSAR_VERSION`, `BROKERS`, `LAB_WEB_PORT`
and `LAB_ALLOWED_HOSTS`, passes `PULSAR_VERSION` on to the ops helper for the compose
commands it runs, and passes `BROKERS` on as `OPS_BROKERS`. `./crashlab down` reads `OPS_STOP_POLLS` (default 120: how many one-second
polls it waits for the ops container to stop).

`GET /healthz` returns 200 with a small JSON body once the HTTP server is up (whether or
not the cluster answers; `cluster_error` says). It suits liveness and readiness probes.
The image runs as UID 65532 with a read-only root filesystem; only `/data/runs` is
writable, plus `/run/lab`, a 1 MB in-memory tmpfs that holds the client library's log
FIFO (see [Measured](#measured-read-from-pulsar-or-counted-by-the-client-apps)). The image
sets `PYTHONFAULTHANDLER=1`, so if the process crashes in native code (for example in the
Pulsar client library), every thread's Python stack is printed to the container log
(`./crashlab logs lab`) before it dies.

**Health checks are passive.** Compose's own health checks read state and write nothing to
the cluster being measured: ZooKeeper `ruok`; a bookie's `GET /api/v1/bookie/state`; a
broker's `GET /admin/v2/brokers/ready`; the proxy forwarding a read of the broker list. A
bookie's `bookiesanity` (which creates a ledger and writes entries) and a broker's
`/brokers/health` (which produces and consumes a message) would add sessions, ledgers and
traffic to what the lab measures, so neither is used.

The lab creates tenant `lab`, namespace `lab/demo` (created with 16 bundles; they can
split) and the partitioned topic `lab/demo/orders` (4 partitions) if they are missing.

## Versions running

The **Versions running** panel (and `./crashlab up` and `status`) shows what each server
really runs, read every 10 s:

- what the process reports: each registered broker's `pulsar_version_info` (version and
  git commit) and `jvm_info` metrics, each ZooKeeper member's `srvr`, the proxy's metrics;
- what is installed in the running container: the Pulsar, BookKeeper and ZooKeeper jars
  in `/pulsar/lib` (bookies and the proxy report no version themselves, so this is the
  evidence for them);
- the container's image reference, digest and start time, and the Docker engine version;
- the lab's own `pulsar-client` and Python versions.

A part that could not be read is shown as unknown with its error (a jar listing, a digest,
the engine version), never as empty. `./crashlab` prints how many brokers and members
report a version out of how many are registered or configured, and how old the reading
is. It reads one lab endpoint, `GET /api/versions`, which returns the versions together
with their own source's provenance (`{versions, source}`, both from one generation), and
prints that generation's number. If that read fails, it says "unknown: the versions read
failed: …". The summary line warns when brokers report different versions, or report a version
other than the one installed (a container upgraded but not restarted).

## What is measured

Nothing on the page is simulated. Everything drawn is read from Pulsar, ZooKeeper, the
bookies, Docker (through the ops helper) or the lab's own clients. Where something could
not be read, the page says "unknown", with the error and the age of the last good
reading, instead of a default or an estimate.

Every reading is held to its own read time, on the newest frame and on older ones alike: the
page ages it from when it was read (the source's `read_at`, a partition's `ledger_read_at`, a
ZooKeeper member's own answer, a fault read-back's monotonic age), never from when the frame
that carried it was sent, and keeps ageing it while no new frame arrives. The page's
present is the newest frame's time (the lab's wall clock), plus that frame's age when the
lab sent the message (`age_s`, on the lab's monotonic clock, any delay before publication
included), plus the browser's own monotonic time since that message arrived. The newest
frame is the newest by the lab's delivery cursor, not by wall time: after a backward step
of the lab's clock, a newer frame re-anchors the present at its own time. The age is that
of the frame the message names (`age_seq`), measured after the message was serialized, so
a tick published meanwhile never lends it its age. The same frame sent again only adds age:
the page never shows less age than a message's `age_s`, and a retained frame sent again on
reconnect carries its true age. The network delay from the lab to the page is not measured,
so every age is a lower bound by that much. A message without `age_s` (an older lab, or a
null) makes freshness unknown: the mode pill says the frame is at least N s old and that
nothing is shown as current, with the stream's connection stated apart; no reading is
admitted as current, and nothing animates. When freshness becomes unknown or stale, live
animation work already scheduled is cancelled, the dots, effects and flashes on the map are
cleared, and no animation callback runs. Only a trace schematic you asked for keeps playing;
it is labelled as drawn, not observed. A source's age is the lab's monotonic age at the
frame's capture plus that browser interval. Every other reading's age follows one rule
(contract C45), and the same age decides its label, its colour and whether it is admitted
as current. Where the lab sends a monotonic age for a reading (a field named like the
stamp, with `_age_s`: `read_at` gives `read_age_s`, `conn_read_at` gives `conn_read_age_s`,
`down_since` gives `down_since_age_s`; a bookie's facts use `rw_age_s` and `port_age_s`;
contracts C32 and C51), that age wins: the age is it plus the frame's age at the present.
The lab sends one for a partition's stats, consumer snapshot, ownership pass, claim, lock,
bundle lookup and mapping, and newest ledger read (`stats_read_age_s`, `subs_read_age_s`,
`ownership_read_age_s`, `claim_read_age_s`, `lock_read_age_s`, `bundle_lookup_age_s`,
`bundle_read_age_s`, `ledger_read_age_s`), for a bundle's claim and lock, for each
ZooKeeper member's reads, the leader's stats and the connection lists, for the admin
sub-readings and the inventory, and for the bookie nodes. From round 16 (contract C54)
it also sends one for each ZooKeeper registration (`connected_age_s`, and
`conns_from_age_s`/`conns_to_age_s` for the span of connection lists), for the ledger
catalog (a partition's `read_age_s` and `current_ledger_read_age_s`, each chain entry's
and cursor's `read_age_s`, and the coverage's `listed_age_s`), for a ledger's quorum
(`read_age_s`), and for the client-log health (`client_log.age_s`). Once a registration
or a ledger detail carries any of these ages, a missing one is unknown, never a wall
difference. The ZooKeeper box on the map ages its znode count by the leader statistic's
own age (`leader_stats_read_age_s`), not by the newer member answers; when that read is
not current it reads "N znodes (last read X ago; not current)". Without the frame's time
an age is only a lower bound, and the reading is never shown as current. An age the lab
sends as null, negative or invalid makes the age unknown: the reading is not current, and
its age is never rebuilt from the wall stamps. Only when the field is absent (an older lab
or record) is the age the present minus the wall stamp, a difference of two of the lab's
wall-clock stamps. A negative difference is never shown as 0: the page shows the time and
says the clocks disagree, so the age is not known and the reading is not current. The
owner recorded for a sampled or traced message is judged by the ages its constituents had
at the message's receipt (`at_receipt`; see Trace in the contract), on the lab's monotonic clock; only
an older record without them compares two lab wall stamps. Some times stay on the wall
clock: a backlog point's read time, the session timeout's read time, the ops helper's
own stamps (obligations, and a fault's read-back when its `check.age_s` is absent), a
container's read-back time, and the versions' read time. A guided run's phase time and
deadline are not among them: they come from the runner's monotonic clock (contract C53).
From round 17 elapsed durations are monotonic too, or shown as start times (contract
C57). A silent broker reads "silent for N.N s" from the frame's `cluster.down_age_s`
(or, for a broker that left, its orphans entry's `since_age_s` less `left_age_s`), plus
the frame's age. The drain reads "draining for N.N s" from `recon.since_age_s` plus the
frame's age. Without those ages the page shows when it started ("silent since HH:MM:SS",
"draining since HH:MM:SS") and says how long is not known. An ended fault shows its start
and end times only: its length is not measured. Times that have no monotonic counterpart (a container's Docker
start time, a fault's `verified_at`) are shown as times. A reading past its
source's limit is shown as history ("as read N s ago, not current"), never as the state
now: a ZooKeeper member that last answered "serving" is unknown now, an open ledger whose
latest re-read failed is "not established now", and a consumer's assignment past its limit
is "unknown now" with what it was. A list that was never read is unknown, not empty: with
the partition inventory unknown the page shows "?" rather than 0 partitions, and the
backlog total is unknown, or "partial: sum of N known of M partitions" with the errors of
the rest. A replayed frame uses its own time and data; state read only for the present
(containers' process state) is not shown for past frames, and switching to a past frame
cancels the live message animations still pending, so no message of another time is drawn
over it. A replay selects a frame by its delivery cursor (incarnation and sequence), never
by the nearest wall time; so do chart clicks, the chart legend during a replay, and the
map's recently seen nodes. A chart or lane click picks a point first. Points whose wall
times fall within half a pixel of each other share a position, and they are taken in
delivery order: a click picks the one after the replayed frame's own point, so repeated
clicks step through them; otherwise it picks the earliest delivered. The tooltip says how
many points share the position and which one a click replays. Wall time only labels the
frame and places it on the charts. A broker or bookie that left its list reads "not in the
brokers list; last listed at <clock>": no time since it left is worked out, since the last
listing is not when it left. A chart or lane tooltip gives no age for a point after which
a series point reports a wall-clock step, or whose wall time is after the present ("time
since not known"). If
the replayed frame is no longer kept, the replay moves to the earliest kept later frame of
the same incarnation, else to the oldest kept frame.

The same rule holds for the readings these are built from:

- **Ownership.** One check decides every ownership statement (a chip's text and position,
  the ring's colours and legend, the broker boxes' counts): the admin source must be
  current, the ownership pass no older than the admin limit, the owner's own claim no
  older than 6 s, and for an owned bundle ZooKeeper's lock must have been read in a dump no older than 6 s. A
  partition is owned only through its bundle, so its partition-to-bundle mapping must also
  be current: read without error (`bundle_err`) and no older than the admin limit
  (`bundle_read_at`); otherwise which bundle it is in now, and so its owner, is unknown.
  Failing any of these, the partition sits in the pen marked "ownership NOT current", with
  why and the last reading as history; it is not counted for, or coloured as, any broker.
  The same check, with each part aged at the message's receipt, decides the owner recorded
  for a sampled or traced message.
- **Ledgers.** A partition's ledger count is exact, and "no open ledger" is said, only when
  BookKeeper's ledger list it came from is complete and current. A current list that is
  incomplete (some listed ledgers could not be placed) gives "at least N". A list that is
  not current gives "N at the last listing; current count unknown": BookKeeper deletes
  ledgers, so an old count is no lower bound now (the same for "+N older ledgers" and the
  catalog line). A CLOSED ledger stays CLOSED, but an old list cannot rule out a newer
  ledger, so then the open ledger is unknown. A list whose latest listing failed is never
  current, whatever its age: the open ledger, a current count and "No cursor ledger found
  in the metadata" are not said from it. A fresh OPEN entry then reads "not established
  now: ledger N is OPEN in its metadata (…), but whether a newer ledger exists is not
  known". The map's newest-ledger ensemble and its "Open ledger N" tooltip follow the same
  rule. A ledger shown OPEN from metadata that is not current loses
  its open styling and says "OPEN as last read, not current".
- **Faults.** When the fault list is not current (stale, or its latest read failed), each
  fault's "in effect" is shown as history: what the helper's latest read-back said when the
  list was last read, how old that read-back is now, and the list's error. The map's fault
  tags say the list is not current. A fault's time left is the helper's exact monotonic
  distance to the timer's end, `deadline_in_s`, less the list's age: the frame's
  `faults_age_s` (how long ago the lab received the list, on its monotonic clock) plus the
  frame's age, or the faults source's own age from an older lab. Without these, the time
  left is unknown. A distance is never shown as exact whole seconds (contract C52): it
  reads "<1 s" below a second and with one decimal otherwise ("4.3 s left", "<1 s left",
  "next try in <1 s", "timer due 2.5 s ago"), and "at most" or "at least" when the list's
  age is only a lower bound. A bound is rounded in its own direction (contract C52b): "at
  most" rounds up to a tenth ("at most 4.4 s" for 4.34, and never less than "at most 0.1
  s"), "at least" rounds down ("at least 4.3 s" for 4.36). A lower bound under 0.1 s is
  said as a time not known, never "at least <1 s". The same holds for the "at least … ago"
  ages of readings. A ZooKeeper session's recorded expiry reads the same way
  ("expires in 4.3 s", "recorded expiry in <1 s"), and the session ring on the map shows
  "<1" or "≤N", an upper bound. The fault's `until` is shown only as a clock time, never
  counted down.
  Once the time is up, the bench says the timer was due N s ago and the removal is not
  listed yet; N is the list's age less `deadline_in_s`, or, from an older helper, its
  `overdue_s` plus the list's age. An older helper's `left` is whole seconds rounded up, so
  it is never aged: the bench says "at most N s left as listed", and a `left` of 0 without
  `overdue_s` reads "timer due; how long ago is not known". The fault's tag reads "overdue
  about N.N s when listed" (`overdue_s` is already rounded by ops). A revert that failed is retried after a backoff: the bench says "next
  try in N s" from the helper's monotonic `next_try_in_s` less the list's age, or "no
  retry scheduled by this ops helper process" when it is null (after an ops restart a saved
  `next_try` may still be listed; it is not a schedule). An older helper's `next_try` is
  shown only as a clock time. A count the helper saturated (its `*_saturated` mark: failed
  rounds, dropped commands, errors, read-backs, history and journal entries, closed
  obligations) is shown as "at least N". The transit from the helper to the lab is not
  measured, so the time left can be high by that much.
- **Fault history.** The page ages the history answer on its own monotonic clock from when
  it arrived, added to the lab's age of it, and recomputes whether it is current against
  the faults source's limit plus 9 s. One request is in flight at a time; one with no
  answer within 4 s is abandoned, the page says so, and a late answer is ignored.
- **Consumers.** A consumer's totals on the map (permits, unacked) and "in no partition's
  snapshot" need every partition's consumer list current and every listed consumer named.
  One listed consumer without a usable name could be any client, so then no client's
  total, zero or absence is shown; the page says which consumer was not identified. The
  same rule decides a consumer's assigned partitions.
- **Backlog precision.** A backlog shown while the lab has not established that it is
  precise (`backlog_precise` not true) is marked "~" and qualified in words: "an estimate"
  when a broker it came from is known to report an estimate, "precision unknown"
  otherwise. A chip uses its partition's own precision, and a chart point its own, never
  the latest reading's. The run evidence table says "about N, estimated by the broker",
  "(precision unknown)", or "(precision not recorded)" for an older record, and gives the
  start and end values' read times when the record has them.
- **Stalls in the evidence table.** The longest stall is shown with its span, and
  "ongoing" only when that stall itself reaches the last counted second of its own path
  (`publish_counted_to` or `consume_counted_to`). An older record's shared `counted_to`
  dates the publish path only; for a consume stall the page says the receive cutoff is not
  recorded. A stall still
  going there is shown apart. It is called "different" or "separate" only when the record
  says measured progress or no pending work lies between them (`_stall_tail_separate`);
  when only unknown intervals lie between them, it may be the same stall continuing, and
  the page says so. A record from before that field says it does not record whether the
  two are separate. Intervals of unmeasured length are named by count ("N intervals of
  unmeasured length whose … is not known"). A tail that is a lower bound reads "at least N s", and
  when either stall is a lower bound the two lengths are not compared. A record from before this split says that a stall was
  ongoing without tying it to the longest one. Where some intervals' pending work was not
  read, or their acknowledgement count (publish) or receive count (consume) is not known,
  the stall reads "≥N (a lower bound: …)" naming both, or "not known (…)" when none was
  established, and an ongoing or tail stall that is not known is said to be not known.
- **Bookie facts.** Each of a bookie's two facts is checked against its own error and its
  own source's age limit. An errored or stale fact is shown as unknown, with its last value
  as history. A refused data port reads "the connection attempt was refused".
- **Durations.** Every latency, the order of acknowledgements and the timing of the drawn
  messages come from the lab's monotonic durations (`ack_ms`, `recv_ms`, `cack_ms`, and a
  redelivery's own). From round 17 the send is stamped after the lab's lock and
  bookkeeping, immediately before `send_async`. The answer and a receipt are stamped on
  entry to the client's callback, before any lab lock, and the consumer's acknowledgement
  right after the `acknowledge()` call returns. The sampler records these stamps, not its
  own clock. So no duration counts the lab's lock waits or bookkeeping around its own two
  stamps. What delayed an event before its stamp is counted, because the event really was
  that late: `cack_ms` includes the lab's handling of the delivery before `acknowledge()`
  (its lock waits and bookkeeping) and the workload's `work_ms`, and since the client
  hands each producer's answers and each consumer's messages to one thread in turn, an
  answer or receipt can be stamped late while the lab still handles an earlier one. The
  wall times beside them only correlate a message with other
  readings; a duration that was not recorded is "not measured", never a difference of
  wall times. Messages the lab could not time end to end are counted per reason the lab
  gives (`foreign_process`: another lab process sent it, so its send stamp is another
  process's clock; `no_monotonic_stamp`; `clock_went_backwards`), and no other cause is
  stated.
- **Failed requests.** Whether a failed change did anything comes from its error reply's
  own `mutated`, never from the HTTP status: `false` reads "nothing was changed", `true` "it
  changed something, then failed", and `null` or missing "whether anything changed is not
  known". A request that got no reply (the fetch was rejected: it may still have reached
  the lab) and a success whose reply cannot be read both leave `mutated` unknown, and say
  so. A 409 is not read as "nothing done" or "another change in progress": the reply's
  error says which, and an instance mismatch is named as one. An intervention says
  "nothing done" only when its record kept `mutated: false`; an older refused record
  without it says "refused (whether anything changed is not recorded)".

### Node changes in the event log

Every 10 s the lab reads every container of the project from the ops helper (`docker inspect`).
Between two successful reads, a container that stopped, started, was paused or unpaused,
restarted, was recreated, appeared or went becomes an event. The event gives Docker's state,
exit code and its own start or finish time, says whether the kernel killed it for running out
of memory. For a stopped container it summarises the end of its log: the exception types its
last 200 lines name, with counts, and its last log record (the ops helper reads the log once per
run that ended). It also says whether the ops helper's fault list had a fault on that node,
whether one on it ended since the previous read, or that the list was not read. So a node that stops on its own is named as
such. For example, a bookie paused for longer than its ZooKeeper session finds the session
expired when it is unpaused, and shuts itself down with exit code 0. A change is seen up to 10 s
after it happened; Docker's own time says when it did.

Bookies joining, leaving, or switching between writable and read-only in ZooKeeper's bookie
registry (`/ledgers/available` and its `readonly` child) are events too, read from each
ZooKeeper dump.

### What the observer reads

The observer only reads, and changes nothing in the cluster. Each read is one that cannot
assign a bundle or write anything:

- **Brokers and ownership.** The broker list is `brokers/<cluster>` (admin API, through
  the proxy, falling back to any answering broker). Ownership comes from asking every
  registered broker which bundles it owns (`ownedNamespaces`, asked of that broker
  itself); the namespace's bundle boundaries come from `namespaces/lab/demo/bundles`, the
  partition count from the topic's partitioned metadata, and each partition is mapped to
  its bundle with `/lookup/v2/topic/.../bundle`, which only computes the hash range. Each
  of these sub-readings has its own read time and error (`cluster.readings`), and each
  partition's mapping carries its own (`bundle_read_at`, `bundle_err`). The lab also reads
  each broker's own runtime configuration (`brokers/configuration/runtime`, broker-local
  and read-only) to learn whether its backlog metric is precise: again during a drain, and
  otherwise once a minute per broker process (by the process start time in its `/metrics`),
  retried after 5 s when the read failed.
- **Per-partition stats** come from the owner's Prometheus `/metrics` (rates, backlog,
  producer and consumer counts, unacked messages, blocked), which lists only topics the
  broker has loaded, and the consumer list (permits, unacked, blocked) from the owner's
  `broker-stats/topics` snapshot. Neither looks a topic up. The snapshot carries no time
  stamp: the broker rebuilds it on its own timer, `statsUpdateFrequencyInSecs` (set to 5 s
  in compose, from a default of 60 s). That setting is a schedule, not a bound the lab has
  verified: a stalled broker may serve an older snapshot. A `/metrics` field is invalid when
  any sample is non-finite, two samples disagree (identical duplicates are fine), a count is
  not a non-negative integer, `blocked` is not 0 or 1, or a rate is negative. Any invalid
  field makes the partition's stats not fresh, with the reason in `stats_error`, and keeps
  its backlog out of the totals and the drain's admission; the parsed metrics list each
  reason (`invalid_why`). ZooKeeper and bookie counters are checked the same way.
  BookKeeper's ADD_ENTRY_count series are identified by their normalized labels: an
  identical duplicate counts once, a conflicting one makes the counter unknown, then the
  distinct threads are summed. A conflicting `process_start_time_seconds` makes the
  process unknown. The lab bounds a list's age only
  once its content was seen to change (`subs_generated_after`); until then its age is
  unknown. A consumer's
  partitions come from these lists, by consumer name. If any listed consumer has a missing,
  empty or non-text name, it could be any client, so no client's assignment is known
  (`assigned` null, with `assigned_error`).
- **Never called:** topic lookup, a topic's `stats`, `internalStats` or `internal-info`. In
  Pulsar 4.0.14 the first three validate ownership in a way that can make the asked broker
  acquire an unowned bundle, and `internal-info` can open a reader on the namespace's
  policy topic.
- **Ledgers** come from the bookies' HTTP API (ledger list and metadata), grouped by the
  managed ledger each ledger's custom metadata names. No broker is asked.
- **ZooKeeper.** The lab reads ZooKeeper only with four-letter words (`mntr`, `srvr`,
  `dump`, `cons`) and opens no ZooKeeper session of its own. The bookies' HTTP service,
  which the compose file enables so the lab can read them, is not session-free: in
  BookKeeper 4.17.4 (the version Pulsar 4.0.14 declares) it builds an admin client at
  bookie startup whose metadata driver holds its own ZooKeeper connection. That happens
  once per bookie start, not per poll. It has not been verified against the running image,
  so the observation setup is not claimed to add no session to what the ZooKeeper view
  shows. The bookies are read through their HTTP API (`list_bookies`, state,
  info, `/metrics`) and a TCP connect to their data port.
- **No redirects.** No request the lab makes follows a redirect (admin API, brokers,
  bookies, the ops helper): a redirect would reach a server the lab did not choose, and a
  redirect into a lookup can assign a bundle. A 3xx is an error for that read.
- **Replies are checked before they are used.** A reply of the wrong shape (a broker
  list that is not a list of strings, a bundle boundary list that is not ascending hex, a
  partition count that is not a non-negative integer, a ledger id list, a bookie mode or
  disk reading, ledger metadata for another ledger id, with an ensemble that is not E distinct
  bookies, or whose first ensemble does not start at entry 0, ...) is an error for that
  reading, never an empty or zero value. JSON with
  `NaN` or `Infinity` is rejected, both read and served.
- **Names.** A node is named from evidence that carries its time: a DNS name is kept for
  15 s; a container that lost its DNS record keeps its last name for 120 s, labelled
  "<name> (last known)"; two names for one address are ambiguous and show the raw address.
  Raw ids (`host:port`) are kept beside every name, so two nodes are never merged by name.
  Brokers and bookies are tracked by id, so a broker or bookie whose label gains or loses
  "(last known)" has not left, joined or moved. The page and the guided runs key, compare
  and look up nodes by the name without the suffix, so the page keeps the same box, fault
  tag and ensemble membership for it.
- Every source is its own collector on its own thread, with its own interval and a
  staleness limit; a source that hangs only ages its own readings, and the page greys
  what came from it. Each read is published as one generation: its value, the start and
  completion of the read, and its error, replaced together. A frame and a guided run's
  reading take one generation of every source at once and name them (`generation`). What
  is derived from a source is built from that same generation. In a frame: the cluster
  reading, the ZooKeeper view, the internals (ledgers, the ZooKeeper registry and members,
  the bookie nodes), the clients' assigned partitions, and the bookie facts from the
  registry and port generations. In a run's reading: the bookie facts likewise, and the
  containers' Docker identity from the versions generation it belongs to. The header shows
  each source's age, and a page that stops getting new frames says the stream stopped
  rather than showing the last frame as live.
- **One measurement a second.** Under one hold of the lab's lock it takes the client
  counters, both clocks (monotonic for `dt`, wall for `t`), the generations and the backlog
  with its read times. Only then does it name the bookies, which can wait on DNS, and
  publish the point and frame. Slow naming can delay publication, but never moves a count
  into another interval. Each point states its interval: `t_from` to `t_to` (wall; `t`
  equals `t_to`, the measurement time), `dt` on the monotonic clock, `clock_step_s` (the
  wall length minus `dt`: about 0 unless the wall clock stepped), and `published_at`. Each
  point and frame also carries the delivery cursor: `inc`, this lab process's incarnation,
  and `seq`, which rises by one per tick and is shared by the tick's point and frame.
  Anything that follows the series (the stream, the runner, the page) follows `seq`, never
  wall time. Every stream message and `/api/state` reply carries `age_s`: the lab-monotonic
  seconds from the measurement of the frame the message carries last (`age_seq`) to when
  the message was written, measured after serializing (for `/api/state`, from its own
  capture, with its `t`).
- **Partition-to-bundle lookups** are each dated by their own completion, stamped where
  the lookup ran, never by when the result was collected. The `part_bundle` sub-reading is
  dated separately, as the whole pass.
- **ZooKeeper locks.** After a failed dump read the lock is not known (`lock_known` false,
  with `lock_err`), even when the dump kept from before is young. That dump stays as
  history in `lock_last` (`listed`, `owner`, `owner_id`, `read_at`). Ledger metadata kept
  after a failed read says so in its partition's `ledger_error`.

**What is therefore unknown, and why.** Some things only a topic's stats or internal stats
carry, and asking for them could move ownership, so the lab shows them as unknown rather
than read them:

- the Key_Shared hash ranges each consumer is assigned (and its draining hashes): the
  wheel can place keys by hash and show which consumer last received each, but not the
  ranges;
- the active consumer of a Failover subscription, and so which partitions a Failover
  consumer is assigned;
- the last confirmed entry (LAC) and the open ledger's entry count and size;
- cursor positions: read position, mark-delete position, acknowledged-ahead ranges,
  entries consumed.

So ownership changes you see were caused by clients or by you, not by the lab. Events say
"observed owner change" because the lab samples once a second and sees results, not the
handover.

### Measured (read from Pulsar or counted by the client apps)

- Ownership. A partition is **owned** by the one answering broker that reports it;
  **unlocked** when one answering broker reports it but a ZooKeeper dump at most 6 s old
  shows the bundle's ownership lock held by another broker's session, or by none (the
  claimant is `claimed_by`, there is no owner); **conflict** when more than one answering
  broker reports it (each is listed, none is taken as the owner); **silent** when its last
  observed owner is still registered but stopped answering: last seen there, whether it
  still holds it (or holds it alone) is not readable; **unowned** when every registered
  broker answered and none has it; **unknown** when the observer could not ask.
- **Split brain: claim versus lock.** What a broker says it owns (its claim, from its
  broker cache) and who holds the bundle's ownership znode in ZooKeeper (the lock) are read
  separately, each with its time, and compared only when the lock reading is at most 6 s
  old. A broker that lost its ZooKeeper session can go on claiming, and serving, bundles
  another broker has since locked: the partition then shows `unlocked`, with the claimant,
  the lock's owner and how far apart the two reads were. With an older lock reading the
  lock is unknown and the state stays as claimed. A guided run counts ownership only where
  the owner holds the lock, and the isolation experiment's fencing verdict fails if the
  isolated broker is seen claiming without it. See [docs/findings.md](findings.md)
  for what this showed on this lab.
- Per-partition rates, backlog, producer and consumer counts, unacked and blocked (the
  owner's `/metrics`); each consumer's permits and unacked (the owner's snapshot); ledgers
  and ensembles (ledger metadata). A partition whose stats were not read this second shows
  them as unknown, with why; the backlog keeps its last reading with its time.
- Client side: sent, acked, publish and receive errors, received, duplicates and
  out-of-order (per conversation, within one workload epoch), publish latency and
  end-to-end latency, divided by the time that actually passed.
- "Outages seen" samples each client's `is_connected()` once a second, so a fast
  reconnect is missed; the client library's own log lines in the event log show
  partition reattachments. Every `pulsar.Client` is built with the library's native
  logger, so no Python code runs on the library's threads: a Python logger callback
  crashed the lab with SIGSEGV during workload changes. The native `FileLogger` writes into
  a FIFO on the `/run/lab` tmpfs. One thread reads it and only queues lines (a full queue,
  1000 lines, drops the line and counts it), and another hands the lines to the event log.
  The library can still wait: its write into the FIFO blocks while the 64 KiB pipe buffer
  is full, which happens when the reader is alive but slower than the writes. If reading
  fails, the reader stops visibly, records the error and closes the FIFO; the library's
  later writes then fail (EPIPE) and those lines are lost without a count. Before closing
  it, the reader stops offering the FIFO, so clients created after that use the native
  `ConsoleLogger` and their lines reach only the container log (`new_clients_log_to`). A
  client created in the instant before can still open the dead FIFO, and how the native
  library behaves then was not tested. A line over 64 KiB is passed on in 64 KiB pieces at
  fixed offsets, each marked as a partial line ("cut", then "continuation"), whether its
  newline came in the same read or later. The reader's
  health is published as `client_log` in every stream message and in `/api/state`:
  whether the reader and the hand-on thread run, lines read, dropped, queued, failed in
  handling (with the last error), partial pieces, filtered, suppressed as repeats and
  shown, where new clients log to, and any error. The page shows it above the event log,
  and warns that client lib lines may be missing or cut short whenever a loss count is
  above 0 or not known, and when new clients log to the container log. The note is dated:
  its age is the lab's `client_log.age_s` (the health view's age from its capture to the
  end of the reply's serialization, on the lab's monotonic clock) plus the time since the
  page received it; an age the lab sends as null or invalid makes it not current ("the lab
  reports its age as unknown"). It is not current when the stream stalls (or its message is more than 3 s old), or the polled copy is more
  than 14 s old; then it says "at its last report … as of N ago, not current". If the FIFO cannot be
  made, the native `ConsoleLogger` is used and the lines reach only the container log; the
  event log says which at start, and `client_log` gives the reason with null counts. The library
  has one logger per process, so a line cannot be tied to one lab app. A connection that could not be read is unknown, not
  disconnected, and an app that died says so (`crashed`). A removed app's client close is
  recorded (`close`: whether it succeeded, its error, when); a failed close leaves the app
  listed as left behind, and it is tried again every 10 s.
- The ring on a silent broker counts down to the session expiry time ZooKeeper's last
  `dump` recorded. Its scale is the session timeout the brokers request, read from each
  broker's runtime configuration (`metadataStoreSessionTimeoutMillis`, or
  `zooKeeperSessionTimeoutMillis` when that is above 0, as Pulsar 4.0.14 decides). It is
  labelled "configured session timeout (broker config KEY, read AGE)". When no broker gave
  it, or the brokers disagree, the lab's `SESSION_TIMEOUT` is used, labelled "assumed (lab
  setting), not read from the cluster". ZooKeeper negotiates the actual timeout and decides
  when a session expires; neither is observed, and the page says so. When that time passes, the ring says the recorded expiry has passed,
  not that the session expired: a heartbeat could have renewed it, or ZooKeeper could be
  paused. The registration is shown as absent only when a later `dump` no longer lists it;
  that is not shown as the session ending, which a registration's absence does not prove. When ZooKeeper's session list cannot be read the ring shows "?" and the
  session as unknown; it does not estimate.
- Trace one message: real timestamps of send, broker ack, receive and the app's
  `acknowledge()` call (and its error, if it failed), and the mode and subscription type
  the send ran under. A message is matched by its identity (epoch, conversation, sequence),
  so a redelivery is kept with its own times and acknowledgement (up to 8, then counted),
  never mixed into the first delivery. The route says when its owner was read, how old that
  reading was, its error, and the claim, lock and bundle mapping as read then, each with its
  own time and error; an owner whose evidence is not current by the ownership check above
  is shown as unknown, with the last owner seen beside it. The bookies
  shown are the entry's ensemble and write set (the Qw bookies the entry is placed on)
  from that ledger's metadata: placement, not a record of which bookies acknowledged or
  stored it. A send that failed shows where it failed and claims no storage.
- The bookie lane's quorum (E, Qw, Qa) is read from the last ledger metadata the sampler
  fetched, with its read time, not configured in the page.
- Guided experiments judge only from the run's own readings (see above); the hints shown
  during a run are teaching text, kept separate from what was measured.

### Drawn, not measured

- Dots on the map are real messages. Up to `LAB_SAMPLES_PER_SEC` are picked a second as
  they are sent and followed to the end: send, the producer's receipt, first delivery and
  the consumer's `acknowledge()` are timestamped, the partition, ledger and entry come
  from the receipt, and the bookies are that entry's write set from the ledger's metadata
  (placement). A sample is replayed about a second after it finished, in slow motion x100
  (each leg drawn between 0.25 and 6 s, amber when it was slower than drawn). Two things
  are drawn, not measured: inside a leg the time is spread evenly over the hops, and the
  delivery leaves the broker when the bookie writes land. A failed send shows its result
  where it failed. A sample whose metadata could not be read has no bookies, never an
  empty set, and carries the error. Without traffic there are no dots.
- The owner shown for a sampled or traced message is the partition's owner at the
  observer's last reading before its receipt, not at the instant of the send, and only if
  that reading was fresh; the dot is drawn through that recorded owner, not wherever the
  partition is now.

### Not shown

- Catch-up reads from bookies are not drawn.
- History frames older than the page load keep no ledger chains; the ledgers card says so
  when you scrub back to one.
- Load-shedder unloads are not visible; only unloads requested from the lab are counted.
  They are counted from each event's structured `action` (`kind: "unload"`, `accepted`,
  `status`); records from before that field are read by their message text and taken as
  accepted. The scale verdict counts them from the new broker's joining to its first
  observed ownership ("in between"), or to the end of observation when it owned none, and
  its row names that interval. When the lab's event log dropped events during the run, the
  count is "at least N" and the item's value is null.
- Anything faster than the sampling: readings are once a second (bookie nodes every 5 s,
  ledger metadata every 3 s, versions every 10 s), and consumer lists are as old as the
  broker's last snapshot (rebuilt every 5 s as configured in compose, which the lab does
  not verify).

## Tests

```sh
python3 -I -m unittest discover -v
```

The tests need neither a cluster, Docker nor `pulsar-client`; the page tests run under
`node` when it is installed and are skipped otherwise:

- `tests/test_logic.py`: node naming, the Key_Shared hash (against an independent murmur3
  and, with `node`, against the page's own `keyHash()`, and that the page's script
  parses), producer incarnations, ownership states and conflicting reports, observed owner
  changes, ensembles and write sets, ZooKeeper four-letter word parsing and reply
  validation (`mntr`, `srvr`, `dump`, `cons`), quorum, leader metrics and printed time
  zones, the "who holds what" tree, versions and jars, ledger metadata and the per-partition
  ledger view, `/metrics` and broker-stats parsing, the observer's read paths, the producer
  configuration, bookie node readings and counter rates, the Host and Origin check, claim
  versus lock (`unlocked`), reply validation, strict JSON both ways, and dated names.
- `tests/test_ops.py`: the ops helper's fault validation, delay jitter, partition plans
  (peer groups, DROP and REJECT rules, read-back matching), netem read-back, revert
  read-back for network and process faults, strict netem and partition read-backs (an
  earlier RETURN or ACCEPT, reordered rules, a missing jump, a netem correlation), faults
  bound to a container id and never acting on a namesake, the state file across a restart,
  the ZooKeeper outage as tracked faults, the watchdog, periodic checks and their bounds,
  the command journal, the barrier (renewed and sealed) and the `crashlab down` and `status` wrapper, the
  image check for created containers, versions and the audit's consistency.
- `tests/test_ops_reset.py`: the ops helper's reset of the base containers.
- `tests/test_client_logger.py`: every Pulsar client built with a native logger, and the
  FIFO reader.
- `tests/c41_cases.json`, `tests/c42_cases.json` and `tests/c55_cases.json`: the
  delivery-evidence cases (contract C41), the hole cases (C42) and the coverage-completeness
  cases (C56; the file keeps its round-16 name) that both the runs tests and the page
  tests check.
- `tests/test_runs.py`: whole guided runs against a scripted fake lab and clock: a broker
  kill, unverified recovery, a stop by request, failed preconditions, a refused injection,
  the isolation fencing verdict and its windows, bookie ensembles, a slow bookie, a
  workload experiment, interventions, recovery freshness, the evidence chain of commands,
  delivery wording, persistence and interrupted runs, lock evidence in preconditions,
  recovery and fencing, window edges and the fault's verified lifetime; plus message
  records and their windows, and the experiment catalog.
- `tests/test_convo.py` and `tests/test_samples.py`: delivery accounting, its limit and
  reconciliation windows, first-delivery versus repeat order, the producer barrier,
  epochs, fencing and the lifecycle lock, the drain's inventory and backlog-precision
  conditions, and the message sampler.
- `tests/test_page.py`: the page's pure helpers under `node`: stream freshness, session
  wording, ownership text, recorded routes, traces, topology, version coverage, fault
  state, chart coverage and run persistence.
- `tests/test_obs4.py` to `test_obs11.py` and `test_obs13.py` to `test_obs17.py`,
  `tests/test_ops_round4.py` to `_round16.py`, `tests/test_runs_round3.py` to `_round5.py`,
  `tests/test_runs_round7.py` to `_round17.py`, `tests/test_identity_round7.py` and
  `tests/test_merge16.py`: regression
  tests for defects found in earlier reviews of the observer, the ops helper and the runs.
