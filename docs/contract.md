# pulsar-crashlab: the HTTP and stream contract

What the lab (`pulsarlab/lab.py`, `runs.py`, `convo.py`, `samples.py`, `logic.py`) and the ops
helper (`ops/ops.py`) serve, precisely enough to reimplement either backend in another
language. Read from the code; the code is the source of truth, and the page
(`pulsarlab/static/lab.html`) reads what is written here.

## Conventions

- Every body is JSON (`Content-Type: application/json`), except the page itself and the
  event stream. The lab adds `Cache-Control: no-store` to its JSON replies.
- JSON is strict both ways: the lab refuses `NaN`, `Infinity` and numbers that overflow to
  infinity (such as `1e999`) in every reply it reads (admin API, bookies, ops helper), and
  never sends one. A non-finite value that got into a kept series point or frame is replaced
  by `null` where it is, and that point or frame lists the places in `invalid: ["<path>"]`. A reply of its own that would hold
  a non-finite number is not sent: the request gets `500 {"error": "reply not sent:
  non-finite number at $.<path>"}`, and the stream sends a `lab-error` event instead (see
  [GET /api/stream](#get-apistream)).
- Times are Unix epoch **seconds** as floats (`t`, `since`, `read_at`, ...) unless a field
  says otherwise. They are wall-clock times, for display and correlation. Durations
  (`*_s`, `*_ms`, `took_s`, `dt`), a source's `age`, the ops helper's timers, deadlines and
  read-back ages, and the lab's own staleness limits are measured on the monotonic clock of
  the process that measures them. Some freshness checks compare wall-clock stamps, and say
  so where they are described:
  - a guided run judges a reading's fields (a ZooKeeper member's `read_at`, a client's
    `conn_read_at`, a bookie fact's read times, a partition's `lock_read_at`, ...) by their
    age at the reading's `t`, both stamps of the lab's own wall clock. The runner compares
    wall and monotonic time only between its own marks (a step of more than 1 s between two
    marks makes the run inconclusive) and over each counter interval
    ([C33](#c33-interval-endpoints-and-clock-steps)). A step that occurs and reverses
    between two marks is detected only where it falls inside a counter interval;
  - the page ages a field that has no lab-monotonic `*_age_s` to its "present", the newest
    frame's `t` advanced by the browser's monotonic clock since that frame arrived, so that
    age is a difference of two of the lab's wall-clock stamps. A field with a `*_age_s`, and
    a source's `age`, are aged by the lab's monotonic age plus the browser's
    ([C45](#c45-one-age-and-freshness-rule-on-the-page));
  - after a restart the ops helper resumes a fault's timer from its recorded wall-clock
    start.

  A wall timestamp in the future is never fresh. Durations are seconds (`*_s`, `seconds`,
  `age`) or milliseconds (`*_ms`). Rates are per second.
- **`null` means unknown, failed or not read**, never zero, false or empty. A reading that
  failed keeps its last good value with an `error` (or `err`) string and the time it was
  last read successfully (`read_at`, or a source's `age`); `read_at: null` means never read.
  A value the lab has no way to read without changing the cluster is always `null` (see
  [Not read, and why](#not-read-and-why)).
- **A successful reply is validated before it counts.** A reply that is `null`, of the
  wrong type or missing a required field is an error, never an empty answer: a broker
  list that is not a list of ids, an `ownedNamespaces` reply that is not an object or has
  an entry without a boolean `is_active`, a bundles reply without a `boundaries` list (or
  whose `numBundles` disagrees with it), a partition count that is not a non-negative
  integer, a bookie list or ledger list not keyed by id, a bookie state without a boolean
  `readOnly`, bookie disk numbers that are not non-negative integers, a ZooKeeper `dump`
  whose sessions or ephemerals sections do not list the sizes they state (its connections
  section may list fewer, see [Zk](#zk)), a broker-stats snapshot whose
  namespace or `persistent` part is not an object, bundle boundaries that are not 32-bit hex
  strictly ascending from `0x00000000` to `0xffffffff`, ledger metadata whose `ledgerId` is
  not the ledger asked for, whose quorum sizes are not `0 < Qa <= Qw <= E`, with an ensemble
  that is not exactly E distinct bookies, or whose first ensemble does not start at entry 0.
- Ages are exact (not rounded; round them for display), and latencies are measured on the
  monotonic clock. `read_at` is when a read completed; a `*_read_started` is when its
  request began.
- Errors are `{"error": "<why>"}` with a 4xx/5xx status, sometimes with more keys (below).
- **Node names** are short: `broker-1`, `bookie-2`, `zookeeper-1`, `proxy` in the cluster
  readings; fault labels are `broker-N`, `bookie-N`, `zkN` and `proxy-1` (the ops helper
  knows one proxy). A name comes only from current evidence (see
  [Node names](#node-names)); where none is current and unambiguous the raw host is shown
  instead, and every list that renames ids also keeps the raw id.
- Partition numbers are integers in JSON arrays and values, but **strings when they are
  object keys** (JSON has no integer keys): `flow`, `acks`, `ack_seconds`, `stale_acks`,
  `stale_ack_times`.

### Node names

Broker and bookie ids are `host:port`; on compose the host is an IP address. A DNS host
gives its name directly. An IP address is named from evidence with a time: forward
resolution of the known DNS ids and reverse DNS of the known IP ids on every admin pass,
or reverse DNS when it is first used. Evidence younger than 15 s is used as is; older
evidence is resolved again. A newer binding replaces every older one for the same address
or the same name, so an address reused by another container never keeps its old name. An
address that resolves to two names in one pass is ambiguous and shown raw. With no current
record (a stopped compose container loses its DNS record) the last name is kept for at most
120 s, then the raw address is shown. In one list (the brokers, the bookies, ZooKeeper's
registrations, the versions) ids that would share a name keep their raw host, so two nodes
are never merged under one name. Raw ids stay alongside: `broker_ids`, `bookie_ids`,
`bookie_facts[].id`, `regs[].id`, the registry's `id` and `owner_id`, a ledger segment's
`bookie_ids`, a trace's `ensemble_ids`. A guided run picks its target by the number in a
name, so a raw address is never chosen as a target.

## Not read, and why

The observer only uses reads that cannot move ownership or write to the cluster (see the
README, "What the observer reads"). In Pulsar 4.0.14 a topic's `stats` and `internalStats`
validate topic ownership with `readOnly(false)`, which can make the asked broker acquire an
unowned bundle, and `internal-info` reads topic policies, which can open a reader on the
namespace's `__change_events` topic. So none of the three is ever called, and what only
they carry is always `null`:

| field | where | why it is null |
|---|---|---|
| `subs[].ranges`, `subs[].draining` | Partition | Key_Shared hash ranges are only in topic stats |
| `active` | Partition | Failover's active consumer is only in topic stats |
| `assigned` (Failover) | Client | needs the active consumer |
| `state`, `lac`, `entries_added`, `entries`, `size` | LedgerDetail | only the owning broker knows them (internalStats) |
| `entries`, `size` of a ledger that is not `CLOSED` | LedgerDetail ledgers | an open ledger's progress lives in its writer |
| cursor `read_position`, `mark_delete_position`, `acked_ahead`, `acked_ahead_ranges`, `acked_ahead_error`, `non_contiguous_ranges`, `messages_consumed`, `state`, `active` | LedgerDetail cursors | internalStats |

## The lab's HTTP API

The lab listens on `WEB_HOST:WEB_PORT`. Every POST first passes the framing check
(below), then the Host and Origin check: `Host` must be an IP address, `localhost`, or a name in `LAB_ALLOWED_HOSTS` (exact,
or a suffix starting with `.`); a browser `Origin`, when sent, must have exactly the
`Host` header as its `host[:port]`. Otherwise `403 {"error": "..."}`. There is no
authentication.

Every request: the request line, its headers and its body must all arrive within
`REQUEST_TIMEOUT_S` (15 s) of when the lab starts waiting for the request line. That is an
absolute deadline, not a limit per read: each read waits only for the time left. A request
line or header that misses it ends the connection without a reply; a body that misses it
is 408. Replies, the event stream included, are not bound by this deadline. A query
parameter that is not what it should be is 400: `after` of `/api/state` and
`/api/journal`, `limit` of `/api/journal` and `/api/records`, a non-numeric or non-finite
`since` or `until`.

Every POST's framing is checked first, before the Host and Origin check (a header line
the parser dropped could be `Host` or `Origin`) and before anything is dispatched
(`Handler.framing_error`, the same rule as the ops helper's): any `Transfer-Encoding`
header, even an empty one; `Content-Length` given more than once, even with equal values;
a `Content-Length` that is not 0 to 65536 in plain ASCII digits; or a header line the
stdlib parser could not read (it then drops that line and every header after it). Each is
400 `{"error"}`, the body is not read, and the connection is closed. The body is then
decoded strictly: a `Content-Length` of digits, 0 to 65536 (64 KiB), or none; exactly that
many bytes; strict JSON (no `NaN`, `Infinity`, number that overflows, or duplicate key), an
object, nested at most 16 levels deep. An empty body is `{}`. A body shorter than its
`Content-Length` is 400. Otherwise 400 `{"error"}`, and 408 `{"error"}` when the body did
not arrive by the deadline above. After such a refusal, after a framing refusal, and
after a 403, the connection is closed, so an unread body is never taken as the next
request. Nothing is done for any of these.

Common POST errors:

- `400 {"error"}`: invalid input (also a body refused as above), or a refusal by the ops
  helper (its 400).
- `408 {"error"}`: the body did not arrive in time. (A 408 from the ops helper is
  forwarded as 502.)
- `409 {"error"}`: busy. A guided run is already in progress; another lifecycle change
  holds the [delivery lifecycle](#the-delivery-lifecycle); a reconciliation is draining;
  the producers did not all acknowledge a handover pause; or the ops helper refused with
  409: it is running another request, holds a barrier, the request named a container
  that is no longer there (`expect_id`), or a restore named a fault instance that is no
  longer there (`instance`).
- `502 {"error"}`: Pulsar's admin API or the ops helper failed or could not be reached; a
  workload restart was refused because a left-behind consumer could not be fenced; the
  partition count could not be read before adding a partition.
- `500 {"error"}`: the reply would have held a non-finite number (see Conventions), or a
  change failed with any other error.

An error forwarded from the ops helper (400, 409 or 502) also carries what the helper sent
of `commands`, `results`, `instance`, `instances`, `restored`, `ended_how`, `ended_at` and
`active_instance` (see [POST /api/restore](#post-apirestore)).

Every error reply of a change (`/api/workload`, `/api/action`, `/api/ops`, `/api/fault`,
`/api/restore`, `/api/reset`, `/api/unresolved/ack`) whose body was accepted carries `mutated`
([C29](#c29-lab-side-mutation-outcome)): `false` when nothing was changed, `true` when it
changed something and then failed, `null` when that is not known. The status is chosen by
the kind of error only (409 for busy, 400 for invalid input, 502 for a failed call, 500 for
anything else), never by whether anything changed. A body refused before the change runs
(403, 408, or 400 for the body itself) carries no `mutated`: nothing was done.

### GET /, GET /lab.html

The page, `text/html; charset=utf-8`.

### GET /healthz

200 as soon as the HTTP server is up, whatever the cluster's state.

```json
{"ok": true, "observed_s_ago": 0.4, "cluster_error": null, "apps": 4,
 "sources": {"<source name>": Source}}
```

`observed_s_ago`: seconds since the admin source last published a reading (monotonic),
`null` before the first. `cluster_error`: the admin read's error, or `null`. `apps`: client
apps running.

### GET /api/stream

Server-Sent Events, `text/event-stream`. Each message is one line `data: <json>` followed
by a blank line; no `id:` field. The first message has `"full": true` and carries the
whole history; then one message follows each tick (about one a second), or after 5 s
without a tick, with `"full": false`. Such a message carries every frame and series point
whose `seq` is above the last one sent ([C35](#c35-delivery-cursors)), oldest first, all
but the newest frame lite, and the events after the last one sent. A message sent without
a new tick repeats the newest frame and point with the same `seq`: a client must judge
liveness by the cursor advancing, not by messages arriving. Every message carries `age_s`
([C32](#c32-frame-age-at-send)), and `inc`, `seq` and `age_seq` (C35). See
[Stream message](#stream-message).

A message that cannot be serialized as strict JSON (a non-finite number somewhere) is not
sent. In its place the stream sends a named event:

```
event: lab-error
data: {"error": "non-finite number at $.frames[0].cluster...", "age_s": 1.2, "age_seq": 812}
```

`age_s` is the age, when the event is written, of the frame the unsent message carried last
(`age_seq`, its `seq`), as on a message; both null before the first frame.

then waits for the next tick (at most 5 s) and builds the message again; if the full first
message failed, the next attempt is full again. The event log also gets one `cluster` event
"stream message not sent: ..." per distinct error.

### GET /api/state?after=N

One snapshot. `after`: only events with `id > N` (default 0; an integer from 0, else
400).

```json
{...Meta, "t": t, "cluster": Cluster (without "zk", "sources", "faults"; with "internals"),
 "clients": [Client], "series": [SeriesPoint], "events": [Event],
 "fault_history": [FaultHistoryEntry] | null, "inc": "<lab incarnation>", "seq": 812,
 "age_s": 0.01}
```

`fault_history` is `null` without an ops helper or before its first read. `t`: when the
reply's generations were captured (wall). `age_s`: lab-monotonic seconds from that capture
to when the reply was written, measured after it was serialized
([C32](#c32-frame-age-at-send)). `inc` and `seq`: the lab's incarnation and its newest
`seq` ([C35](#c35-delivery-cursors)); the series points carry theirs.

### GET /api/fault_history

The ended faults alone, light enough to poll:

```json
{"history": [FaultHistoryEntry] | null, "read_at": t | null, "error": string | null,
 "history_dropped": int | null, "history_dropped_saturated": bool | null,
 "journal_dropped": int | null, "journal_dropped_saturated": bool | null,
 "age": float | null, "stale": bool | null}
```

Without an ops helper every field is `null` except `error: "no ops helper here"`.
`read_at` is the last successful read of the ops helper's `/faults`; `age` is seconds since
then (monotonic) and `stale` whether that is older than the `faults` source's limit (4 s).
`history_dropped`: ended faults the helper's bounded history has dropped. `journal_dropped`:
the helper's journal entries dropped. Each `*_saturated` is the helper's own mark, passed on
unchanged: true means the count stopped at its bound, so the true count is at least that.
The page shows such a count as "at least N".

The page polls it every 5 s, one request at a time. A request with no answer within 4 s is
abandoned and said ("the lab did not answer the history request: no answer within 4s"), and
a late answer is ignored. The page ages the answer itself: `age` plus its own monotonic time
since the answer arrived (only without `age`, the wall difference of `read_at`, never
negative). It recomputes whether the list is current against the faults source's
`stale_after` plus 9 s, so an old answer does not stay current while the next request
hangs.

### GET /api/versions

One generation of the `versions` source with its own provenance, both taken under one
acquisition of the lab's lock, so the versions are never dated by another generation:

```json
{"versions": Versions | null, "source": Source}
```

`versions`: that generation's value without the Docker identities (`null`: never read).
`source`: the same generation's [Sources](#sources) entry (`read_at`, `age`, `stale`,
`err`, `generation`, ...). The versions part of `./crashlab up` and `status` reads only
this endpoint, prints the generation, and says "unknown: the versions read failed: …" when the read fails or the
reply lacks either part.

### GET /api/journal?after=N&limit=M

The ops helper's numbered command journal (its `GET /journal`), passed through unchanged:
`{entries: [Command], first_kept, last, dropped, dropped_through_rev, incarnation, store, read_at}`;
`after` is a `rev` cursor (see [GET /journal](#get-journalafternlimitm)). `after` and `limit` must be
integers (400 otherwise). 404 without an ops helper; 502 with `{error, entries: null}` when the
helper could not be read.

### POST /api/workload

Changes the client workload. Body: any subset of

| key | type | range |
|---|---|---|
| `mode` | string | `direct` or `proxy` |
| `sub_type` | string | `Shared`, `Key_Shared`, `Failover`, `Exclusive` |
| `producers`, `consumers` | int | 0 to 8 |
| `rate` | int | 1 to 2000, msgs/s per producer |
| `work_ms` | int | 0 to 1000, per message per consumer |
| `conversations` | int | 1 to 200000 |
| `seed` | int | 0 to 999999 |

200: the whole workload after the change (`Workload`). It is a lifecycle change (see
[The delivery lifecycle](#the-delivery-lifecycle)): refused at once (409) while a
reconciliation drains, and it waits up to 140 s for another lifecycle change to finish
before it is refused (409).

- Changing `mode`, `sub_type`, `conversations` or `seed` **restarts** the apps: every app is
  stopped and joined (up to 45 s); an app still running then is left behind and fenced. If
  a left-behind consumer cannot be fenced (it is busy with a delivery for more than 5 s),
  the new epoch is not started, no app runs, and the request fails (502, `mutated: true`:
  the old apps were stopped); try again. Then a new epoch and new apps start.
- Changing the producer count pauses the producers; every one must acknowledge the pause
  within 5 s, or the count is not changed (409, `mutated: true`: the producers were paused
  and released again). Then it waits up to 40 s for their
  in-flight sends before the new count starts; sends still unanswered then become a caveat
  on the epoch.
- Changing the consumer count stops and joins the removed consumers (left behind and fenced
  if they do not stop within 45 s).

So the request can take minutes in the worst case.

### POST /api/action

| body | effect | 200 |
|---|---|---|
| `{"action": "unload_namespace"}` | unload every bundle of `lab/demo` | `{"message"}` |
| `{"action": "unload_partition", "partition": n}` | unload one partition | `{"message"}` |
| `{"action": "add_partition"}` | one more partition: reads the count from the topic's partitioned metadata, then sets it one higher | `{"message"}` (says the count before and after); 409 while another lifecycle change runs; 502 if the count cannot be read |
| `{"action": "reconcile"}` | start a drain and reconciliation in the background | `{"message"}`; 409 while draining or while another lifecycle change runs |

A message, and the `action` event logged with it, says only what the admin API answered:
"unload of namespace lab/demo accepted by the admin API (HTTP 204)", "unload of partition
N accepted …", "partition count change A -> B accepted by the admin API (HTTP …; A is the
count read from the topic's partitioned metadata just before)". Whether bundles were
released, the topic reloaded, who owns it now, and whether clients use a new partition are
said only from the lab's later readings. A reconciliation says the producers are asked to
pause; whether each acknowledged, and whether the drain completed, are in its result.

Each of these events also carries a structured `action` ([C46](#c46-structured-action-events)).
A request the admin API refused, or that got no answer, is logged too: "… refused by the
admin API (HTTP n): …" with `accepted: false`, or "…: no answer from the admin API (…);
whether the request arrived, and what it did, is unknown" with `accepted: null`. An unload
accepted with a 2xx whose reply could not be read is logged as accepted, and its message
says the reply could not be read. The status and acceptance are recorded as soon as the
status line and headers arrive, before the body is read, so a body that then fails
(`IncompleteRead`, a reset connection) keeps the known status.

### POST /api/ops

Forwards an operation to the ops helper's `POST /op` (body keys as there). 200: the
helper's whole reply, `{"message", "commands": [Command]}`, plus `"faults": [Fault]` for a
ZooKeeper outage. Without an ops helper: 400.

Every request the lab forwards to the ops helper (`/api/ops`, `/api/fault`, `/api/restore`,
`/api/reset`, `/api/unresolved/ack`) is logged as an `action` event with its structured
`action` ([C46](#c46-structured-action-events)): the helper's message when it accepted,
"ops helper refused <kind> (HTTP n): …" with `accepted: false`, or "…; whether the request
arrived, and what it did, is unknown" with `accepted: null` when no answer came (a protocol
error before the status line included). The status is known once the headers arrive. A
reply whose body then fails to arrive (`IncompleteRead`) is still logged, with its status,
`accepted: true` for a 2xx, `mutated: null` and the error ("the ops helper answered HTTP n,
but its reply could not be read …; what it did is unknown"). A refusal whose error body
cannot be read keeps its status.

### POST /api/fault

Forwards to the ops helper's `POST /fault`, `expect_id` included. 200: the helper's whole
reply, `{"message", "fault": Fault, "commands": [Command]}`.

### POST /api/restore

Forwards to the ops helper's `POST /restore`. Body `{"what", "n", "instance"?}` or
`{"all": true}`. 200: the helper's whole reply, passed through unchanged, `restored: false`
included (see [POST /restore](#post-restore)). A restore of all that fails for any fault:
502 `{"error", "results", "commands", "mutated"}`.

### POST /api/reset

Forwards to the ops helper's [POST /reset](#post-reset). The page sends `{}`. Only the keys
listed below are forwarded, and the helper takes none, so any of them in the body is a 400. 200: the helper's whole reply,
`{"message", "steps", "states", "commands"}`. A failure is forwarded like any other error
(below): `error` (which names the containers not read back running and the failed steps),
`commands`, `results` when a restore failed, `steps` and `states` (what the reset did and
read back before it failed), and `mutated`. It is a change: kept as an intervention in an
active guided run, with [C29](#c29-lab-side-mutation-outcome) error replies. The page's
**Reset infrastructure** button sends it, after asking.

### POST /api/unresolved/ack

Forwards to the ops helper's `POST /unresolved/ack` (see
[POST /unresolved/ack](#post-unresolvedack)). Body `{"id", "note"?}`: closes an unresolved
cleanup obligation by acknowledgement. Nothing is done to any container. 200: the helper's
whole reply, `acknowledged: false` included (the obligation was already resolved). An id
that is neither open nor among the resolved ones kept is 400 with `mutated: false`. It is a change like the others: it is kept
as an intervention in an active guided run, and its error replies follow
[C29](#c29-lab-side-mutation-outcome).

The lab forwards only these keys to the ops helper: `op, what, n, count, seconds, members,
kind, delay_ms, jitter_ms, loss_pct, peers, action, all, expect_id, instance, id, note`. It never
follows a redirect from the helper (a 3xx is an error). It maps the helper's 400 to 400,
409 to 409, and anything else (a 408 included, and an unreachable helper) to 502. Of an
error reply it passes on `error` and, when present, `commands`, `results`, `steps`, `states`, `instance`,
`instances`, `mutated`, `restored`, `ended_how`, `ended_at` and `active_instance`.
`mutated` is always present on a forwarded error. It is the lab's outcome
([C29](#c29-lab-side-mutation-outcome)), which takes the helper's [C22](#c22-mutated)
`true` or `false` into account: `true` when the helper said `true`; `false` when the helper
said `false` and the lab changed nothing itself; `null` when the helper was unreachable,
its reply was not valid JSON, or the reply carried no `true`/`false`. A successful forward logs an
`action` event with `origin: "a request to the lab's API (the page or a script)"`. The
lab does not forward `/barrier`.

**Interventions.** Every request to `/api/workload`, `/api/action`, `/api/ops`,
`/api/fault`, `/api/restore`, `/api/reset` or `/api/unresolved/ack` is kept in the active guided run **before** it is carried out
(outcome `pending`), and completed with its outcome when it returns; one begun before a run
starts and still running then is kept in that run too (`began_before_run`). A failed request
keeps its error reply's `mutated` ([C29](#c29-lab-side-mutation-outcome)) and is `refused`
only when that is `false`; otherwise it is `failed`. It is never judged by the exception
or the HTTP status. See [Run records](#run-records).

### POST /api/trace

Arms the trace: the next message any producer sends is followed. The body is decoded like
any other (above), then ignored. 200
`{"message"}`; 400 if no producer runs.

### POST /api/runs

Starts a guided run. Body:

```json
{"experiment": "<id from meta.experiments>", "prediction": "<at most 2000 chars, optional>",
 "params": {"<name>": int}}
```

`params` may only name the experiment's own parameters, each an integer in its range;
missing ones take their default. 200 `{"id": "<run id>"}`; 400 for an unknown experiment
or bad params; 409 while another run is in progress. Run ids match
`^\d{8}-\d{6}-[0-9a-f]{4}$` (UTC start time and 4 hex digits).

### POST /api/runs/{id}/stop

Asks the run in progress to stop, and loss is not assessed. Restoring anything injected and
verifying its recovery will then be attempted; the run reports the result when done. 200
`{"message"}` (it says the same); 400 if that run is not in progress.

### GET /api/runs

```json
{"runs": [RunSummary],
 "store": {"dir": "/data/runs", "error": "", "init_error": null | "...", "unsaved": {"<run id>": "<why>"},
           "bad_files": {"<file name>": "<why>"}}}
```

Newest first: the run in progress (if any), then the history (at most 200). `store.error`
is `""` when every run is saved; otherwise why not: the directory could not be written at
start (`init_error`; runs are then kept in memory only), or some runs' last save failed
(`unsaved`, cleared for a run once it is saved). `bad_files`: run files that are not valid
JSON or not shaped as a run record (an object whose `id` is the file's run id, with a
`state` and fields of the expected types). Such a file is left on disk untouched, listed in
`runs` as `unreadable` with why, and never stops the lab starting.

### GET /api/runs/{id}

The full `RunRecord` with `reassessed` ([C39](#c39-saved-verdict-reassessment)), or 404
`{"error": "no such run"}`. Served from the run in progress,
the last 20 finished runs in memory, or the store. The run in progress also carries
`phase_elapsed_s` and `deadline_in_s` as of one capture, and `snap_age_s`: from round 17,
the seconds from that capture to the end of the reply's serialization
([C53](#c53-run-phase-distances-are-monotonic), C53b; null when the capture time is not
known). They are never saved. `reassessed` is worked out when the
record is served and is not saved in the record. A record the store holds as `running`
(the lab stopped mid-run) is served as `interrupted`; the store also rewrites such files at
start.

### GET /api/records

The message records, newest first (by insertion). Query parameters, all optional:

| param | meaning |
|---|---|
| `flag` | one of the flags below; others: 400 |
| `key` | a message id `conv-000001#12` or a whole conversation `conv-000001` |
| `since`, `until` | epoch seconds: a record matches by the time of each of its findings, not its lifetime |
| `limit` | 1 to 1000, default 100; another value is 400 |

A non-numeric `since`, `until` or `limit` is 400, and so is a `since` or `until` that is not
finite (`nan`, `inf`) and a `limit` outside 1 to 1000.

```json
{"records": [Record], "matched": 12, "uncertain": 0, "returned": 12, "dropped": 0, "stored": 340,
 "capacity": 20000, "window": {"since": t | null, "until": t | null, "by": "<how a record matches>"}}
```

`matched`: records with a matching finding (inside the window, when one is given);
`uncertain`: records that only might match (only findings beyond the per-record limit,
kept as a span, could fall inside); `returned`: how many are in `records` (matched and
uncertain together, up to `limit`); `dropped`: records evicted from the bounded store
since the lab started; `stored`: records held now. `window` is present only with `since`
or `until`.

`Record`:

```json
{"key": "conv-000001#12", "epoch": "<epoch id>", "conv": "conv-000001", "seq": 12,
 "flags": {"duplicate": false, "out_of_order": true, "redelivered": false, "send_error": false,
           "rejected_send": false, "ambiguous_send": false, "unresolved": false, "lost": false},
 "first": 1700000000.1, "last": 1700000003.2,
 "findings": [{"t": 1700000000.1, "flag": "out_of_order"}],
 "findings_dropped": {"<flag>": {"from": t, "to": t, "n": 3}},
 "notes": [{"t": 1700000000.1, "flag": "out_of_order", ...detail}], "notes_dropped": 0}
```

Without a window, `flags` are every flag the message ever earned (none is cleared) and
`findings` and `notes` are all kept. With a window, `flags`, `findings` and `notes` are only
those timed inside it, and a flag is `null` where only dropped findings could fall in it.
At most 64 findings per record are kept with their times; beyond that only each flag's
span and count (`findings_dropped`). At most 8 notes are kept, then `notes_dropped`
counts. Note detail by flag: `send_error` `{producer, result}`; `ambiguous_send`,
`rejected_send` `{producer}`; `redelivered` `{consumer, partition, redelivery_count}`;
`duplicate` `{consumer, partition}`; `out_of_order` `{consumer, partition, delivery}`,
where `delivery` is `"first"` (its first delivery came after a later message of the
conversation: the contract's order) or `"repeat"` (a repeated delivery came after a later
message); `lost`, `unresolved` `{why}`. `lost` is set only by a reconciliation whose drain
completed and that establishes loss ([C41](#c41-one-delivery-evidence-rule)); otherwise a
message not received is `unresolved`.

## The delivery lifecycle

Three changes to the workload's lifecycle exclude each other through one lock: a workload
change (`/api/workload`, and the lab's own default workload at start), a reconciliation
(`/api/action` `reconcile`, or a guided run's drain) and adding a partition. A workload
change waits up to 140 s for the lock; a reconciliation and an added partition are refused
at once while another holds it (409). While a reconciliation drains, a workload change is
refused (409).

Fencing, so that no message is counted or acknowledged by an app of an earlier epoch:

- A consumer checks, under its own gate, that it is neither stopped nor of an earlier epoch
  before it counts, processes and acknowledges a delivery. A delivery it refuses is neither
  counted nor acknowledged: it is negatively acknowledged, so the broker redelivers it, and
  counted in `delivery.fenced_deliveries`.
- An app stopped by a change is joined for up to 45 s. One still running then is left
  behind (`delivery.left_behind`) and fenced: the lab takes its gate after the stop (within
  5 s), so nothing is between its check and an acknowledgement, and every later delivery is
  refused. A restart refuses to start the new epoch while a left-behind consumer could not
  be fenced.
- A producer sends only while it holds its gate and checks the pause and the epoch under
  it, so taking every producer's gate proves no send is in progress.
- A late callback from an app of an earlier epoch is not counted (`delivery.fenced`).

## The ops helper's HTTP API

Listens on port 8099 on the compose network; no published port, no authentication. The
lab is its only client (and `./crashlab`, from inside the ops container).

**Startup order.** On start the helper loads its state file, holds a startup barrier,
picks its faults' timers up again (a fault caught injecting or reverting, or after a failed
revert, is due at once), and starts the watchdog, the periodic read-backs and the HTTP
service; only then does it check every lab container for leftovers of an earlier run, one
container at a time under that container's lock. Until that check is done new faults and
operations are refused (409, the startup barrier); restores, reverts and reads go on.

### GET /healthz

`{"ok": true, "startup_done": bool, "incarnation": "<id>"}` (`startup_done`: the leftover
check has finished). `incarnation` identifies this run of the ops process: it changes on
every restart, so a client can tell that barriers it held and journal cursors it kept
belong to an earlier one.

### GET /faults[?commands=1]

```json
{"faults": [Fault], "history": [FaultHistoryEntry], "history_dropped": 0, "history_dropped_saturated": false,
 "store": {"path": "/state/faults.json", "loaded_at": t|null, "load_error": null|"...",
           "saved_at": t|null, "save_error": null|"...",
           "kept_aside": [{"tag": "unreadable"|"malformed"|"unloaded", "how": "moved"|"copied", "aside": "<path>"}],
           "unresolved": [Obligation],
           "unresolved_resolved": [ResolvedObligation], "unresolved_resolved_dropped": 0,
           "unresolved_resolved_dropped_saturated": false},
 "startup": {"at": t, "done_at": t|null,
             "recovered": [{"label", "kind", "phase", "until", "left_s", "note"}],
             "notes": [string], "errors": [string], "commands_dropped": 0, "n_commands": 4,
             "previous": {...the previous start's record} | absent},
 "barrier": [{"id", "reason", "since": t, "until": t | null, "until_in_s": float | null, "renewed": 0,
              "sealed": t | null}],
 "check_every": 10, "stale_after": 25, "read_at": t, "journal_seq": 812, "journal_dropped": 0,
 "journal_dropped_saturated": false, "journal_store": JournalStore, "incarnation": "<id>",
 "kinds": ["stop", "kill", "pause", "delay", "loss", "isolate", "partition"],
 "max_seconds": 300, "peers": ["zookeeper", "bookies", "brokers", "proxy", "clients"],
 "actions": ["DROP", "REJECT"]}
```

`history` is oldest first, at most 200; `history_dropped` counts entries that fell off.
`store`: the state file on the `ops-state` volume (`OPS_STATE_DIR`); `load_error` means a
file found at start could not be used, and says which case applied (see
[The state file](#the-state-file)); `save_error` that the last write failed, or that
nothing was saved because the file an earlier run left could not be kept aside ("not saved:
… could not be kept aside …"). `kept_aside`: each copy of that file kept beside it at this
start, with how (moved or copied) and its path.

`unresolved`: the open cleanup obligations. Each is a fault an earlier run recorded that
this one does not carry on with, so nothing reverts it or reads it back as a fault:

```json
{"id": "u-<hex>", "name": "<container>"|null, "label": "broker-1"|null,
 "kind": "stop"|...|"leftover"|null, "container_id": "<id>"|null, "problem": "...",
 "cleanup": "...", "since": t, "recorded_by": "<ops incarnation>",
 "last_check": {"at": t, "ok": false|null, "detail": "...", "by": "..."} | null}
```

`cleanup` says what the leftover check still does and what would resolve it. With `name`
and `label` null, which container it concerns is not known. `container_id`: the id of the
container the fault was recorded on, or null when none was recorded (or the recorded one
was not a container id). `kind` is the recorded kind
only when the record's kind agrees with what it records, else null (not known). `since`:
when it was opened (wall); `recorded_by`: the incarnation that opened it. `last_check`: the
latest read-back that did not resolve it (`ok: false`: it did not show what is needed;
`ok: null`: it could not be read), or null before one. Each obligation is saved in the
state file apart from the faults and stays open across restarts until one of these:

- **A read-back** of the container recorded with it, by its `container_id`, shows what its
  kind needs: running (stop, kill, pause); no netem qdisc and no partition chain in its
  network namespace, or Docker reporting no namespace (delay, loss, isolate, partition,
  leftover); both (kind not known). Docker's answer must be for exactly that id. The
  container now under the obligation's name is inspected too, and when it is another one
  the read-back says so; what it shows is never used. A network kind whose recorded
  container no longer exists is resolved; a process kind or an unknown kind is not (only an
  acknowledgement clears it). An obligation with `container_id` null is never resolved by a
  read-back: its `last_check` (`ok: null`) says that no container id was recorded, and only
  an acknowledgement closes it. The read-backs run at the end of
  the startup leftover check and then every 30 s, one obligation at a time. Each runs a
  helper container in the target's namespace when one is needed.
- **An acknowledgement**, [POST /unresolved/ack](#post-unresolvedack). One that names no
  container can only be acknowledged.

Each open one also appears in `startup.errors` as "unresolved cleanup: …", and
`./crashlab status` and `down` print its id, its last read-back and an `ack` hint and exit
3.

`unresolved_resolved`: the closed obligations, oldest first, at most 200; older ones are
dropped and counted in `unresolved_resolved_dropped`. Each is the obligation as it was,
plus `resolved_at` (wall), `resolved_how` (`"read back"` or `"acknowledged"`),
`resolved_by`, `resolution` (what the read-back saw, or "acknowledged: no read-back showed
it resolved"), `note` (the acknowledgement's, or null) and `n_commands`, or `commands` with
`?commands=1`. A read-back's commands include the inspect of the recorded id and, when it
got that far, of the name.

`startup`: what the helper did when it started: faults
`recovered` from the state file (with the seconds left on each timer and why one is
reverted at once), leftovers cleared (`notes`) or not (`errors`); `done_at` is null while the
leftover check runs; `previous` is the record of the start before, read from the state file.
`barrier`: the barriers held now (startup's has `until: null`), each with a public `id` and
how many times it was `renewed`, without their tokens. `sealed` is the wall time it was
sealed ([POST /barrier](#post-barrier)), else null; a sealed barrier has `until: null`. `until` is
the helper's wall clock, for display only. `until_in_s` ([C50](#c50-monotonic-deadline-distances))
is the seconds left on the hold by the helper's monotonic clock when it built the reply,
unrounded and above 0 (an expired hold is dropped); null for a hold with no end (sealed,
or the startup hold). `journal_seq`: the newest number given
from the journal's shared `seq`/`rev` counter (a command takes one for its `seq` when it starts
and another for its `rev` when it ends, so it rises by 2 per command). `journal_store`: the
journal file's state (see [GET /journal](#get-journalafternlimitm)). With `commands=1` every fault, its
`check`, every history entry and `startup` carry `commands: [Command]` instead of
`n_commands`; without it history entries carry `n_commands`. History entries always carry
their `checks` (at most 100). A history entry's `n_commands` and `n_checks` are null when
the ops that saved it did not record its commands or checks.

### GET /journal?after=N&limit=M

Every command the helper ran (for a request, the watchdog, a read-back or startup), in
order:

```json
{"entries": [Command], "first_kept": 17 | null, "last": 812, "dropped": 0, "dropped_saturated": false,
 "dropped_through_rev": 0,
 "incarnation": "<id>", "store": JournalStore, "read_at": t}
```

`entries`: those whose `rev` is above `after` (default 0), in `rev` order, at most `limit` (1
to 1000, default 200). `after` is a `rev` cursor: an entry is written when its command starts
and again when it ends, each time with a new `rev`, so a reader that saw it `running` gets it
again with its result. The journal keeps the newest 1000; `dropped` counts every one evicted
and `dropped_through_rev` is the highest `rev` among them (a reader whose `after` is below it
missed entries); `first_kept` is the oldest `seq` still held, `last` the newest number given.
400 when `after` or `limit` is not an integer. Also `incarnation` (see
[GET /healthz](#get-healthz)) and `store`, a JournalStore:

```json
{"path": "/state/journal.jsonl", "error": null | "...", "error_at": t | null, "failures": 0,
 "load_error": null | "...", "loaded_from": "..." | null,
 "kept_aside": "<path>" | null, "keep_error": null | "..."}
```

The journal is durable: every entry is appended with fsync to `journal.jsonl` in the ops
state volume. `error`: the latest write failure (null after a later write succeeds);
`failures`: how many writes failed in all; `load_error`: the file could not be read at start,
or some of its lines were skipped. A line is skipped, and named there, when it does not
parse (one torn by a crash mid-write) or when its entry is not a command record as
[Command](#command) describes (`cmd` null or a list of strings, `t` a wall-clock time,
and so on). Every `*_m` field of an entry read back is dropped. Besides entry lines, the
file holds `reserve` lines (journal numbers reserved before use) and a `dropped` line
(`n`, `through_rev`, and `saturated`, true when `n` stopped at 2^62). The `/journal` reply's
`dropped_saturated` is that mark.

An earlier run's journal file that was not fully read is kept before it is changed, the
same way as the state file (see [The state file](#the-state-file)): one with skipped lines
is copied aside as `journal.jsonl.malformed-…` before it is compacted, and one that cannot
be read at all is moved aside as `journal.jsonl.unreadable-…`. `kept_aside`: the copy's
path. `keep_error`: why it could not be kept; until a later try succeeds (one is made
before each compaction), the file is only appended to and never rewritten.

`./crashlab` keeps a journal of its own commands apart from this one, in
`.crashlab/journal.jsonl` beside the script (see the README).

### GET /audit[?commands=1]

A read-back of every Pulsar container's actual state (several seconds; read only):

```json
{"started_at": t, "read_at": t,
 "containers": [{"name": "pulsar-crashlab-broker-1", "label": "broker-1",
                 "state": "running"|"paused"|"exited"|...|"missing"|null,
                 "netem": bool|null, "partition": bool|null, "error": null|"..."}],
 "incarnation": "<id>",
 "helpers": [{"name", "state", "run", "accounted": bool}] | null, "helpers_error": null | "...",
 "active_faults": ["broker-1"], "consistent": true, "inconsistent": [],
 "barrier": [{"id", "reason", "since", "until", "renewed", "sealed"}],
 "leftovers": ["bookie-2: netem"], "unreadable": ["zk1: ..."], "stopped": ["bookie-4"],
 "clean": true}
```

`netem`: a netem qdisc at the root of `eth0`; `partition`: the lab's partition chain in
iptables; both `null` when the container's network namespace was not examined, and `false`
without examination only when Docker reports no process and no network sandbox for a
stopped container. `active_faults`: the faults listed both before and after the read-back.
`consistent`: the fault list did not change while the containers were read, no operation
that changes containers (a request, a revert) was under way when the read-back started or
ran during it, and the startup leftover check was not running; otherwise `inconsistent`
says why. `leftovers`:
paused, netem or partition rules on a container no fault listed throughout accounts for.
`unreadable`: containers whose state could not be read back, and any container that still
exists whose network namespace was not examined (never counted clean). `helpers`: the
short-lived helper containers the ops helper starts inside a container's network namespace;
one it does not account for is listed in `leftovers`, and when they cannot be listed
(`helpers: null`, `helpers_error`) that is listed in `unreadable`. `clean`: no
leftovers, nothing unreadable, and consistent. With `commands=1` each container carries its
`commands`. 502 `{"error", "read_at"}` when the container list cannot be read.

### GET /versions

```json
{"containers": [{"name": "pulsar-crashlab-broker-1", "service": "broker",
                 "ref": "apachepulsar/pulsar:4.0.14", "image_id": "sha256:...",
                 "digests": ["apachepulsar/pulsar@sha256:..."] | null, "digests_error": null | "...",
                 "status": "running", "started": "<ISO 8601 from Docker>",
                 "id": "<full container id>", "ips": ["<IPv4>"] | null, "ips_error": null | "...",
                 "inspected_at": t, "inspect_age_s": 0.42,
                 "lib": "<ls /pulsar/lib output>" | null, "lib_error": null | "..."}],
 "engine": "<Docker server version>" | null, "engine_error": null | "...",
 "started_at": t, "read_at": t}
```

Every container of the project, stopped ones included. `id` is the full container id,
`ips` the IPv4 addresses Docker's inspect lists for it (`[]` when it is not running; `null`
with `ips_error` when Docker reported an address that is not IPv4), `inspected_at` the
wall time that inspect completed (display and correlation only), and `inspect_age_s` the
seconds from that inspect's completion to when the reply was built, on the helper's
monotonic clock: together they bind a broker's advertised address to one container, aged
by its inspection (see [C9](#c9-docker-identity) and [C20](#c20-docker-identity-aged-by-its-inspection)). `lib` is read only for Pulsar
containers (`lib_error` says why it is `null`: the container is not running, or the listing
failed; `null` with no error for the lab and ops containers). A failed container list or
inspect is 502 `{"error", "read_at"}`.

### POST /op

| body | effect |
|---|---|
| `{"what": "broker"\|"bookie"\|"zookeeper", "op": "stop"\|"kill"\|"pause"\|"unpause"\|"start", "n": 1..max}` | `docker <op>` on that container; `start` of a bookie that does not exist brings up the spare by its compose profile. max: broker 4, bookie 4, zookeeper 3 |
| `{"what": "zookeeper", "op": "outage", "members": [1..3, ...], "seconds": 5..20}` | one `stop` fault per member, sharing a `group`, on a `seconds` timer (see below) |
| `{"what": "broker", "op": "scale", "count": 1..4}` | scale the broker service |

A stop, kill, pause, unpause or start may carry `expect_id`, the full id (64 lowercase hex
digits) of the container the caller means. The helper then inspects the container by name
first and refuses with 409 `{"error": "container changed: expected <short id>, found <short
id|missing>", "commands"}`, doing nothing, if it has another id or is gone; otherwise it runs
`docker <op>` on that id. A `start` with `expect_id` never brings up the spare. An outage and
`scale` take no `expect_id`.

200 `{"message", "commands": [Command]}`; an outage adds `"faults": [Fault]`, and `scale`
adds `"brokers": [{"name", "id", "state"}]`. The message of a stop, kill, pause, unpause or
start says only what ran: "docker <verb> <name>: exit 0; its state after it was not read
back". Refused (400) on a target that has an active
fault, and `scale` while any broker has one. `start` of the spare and `scale` create
containers from the image the running Pulsar containers use (`PULSAR_VERSION` derived from
it and checked against what compose resolves); a mismatch is 502. The spare bookie must
read back running from that image. After `scale` the helper lists every broker container,
stopped ones included (`docker ps -a`), and inspects each (id, name, image, state). It
succeeds only with exactly `count` distinct containers, each running from the lab's image.
Otherwise it is 502 with an error beginning "docker compose scaled broker to N (exit 0),
but …" that says what was and was not verified, and `mutated: true`. A plain
`stop`/`kill`/`pause`/`unpause`/`start` is not tracked as a fault and has no timer.

**ZooKeeper outage**: each member is stopped with `docker stop -t 2` (by container id) as a
tracked `stop` fault (`group: "zookeeper outage <t>"`, timer `seconds`), so the watchdog
starts it again when the timer ends, reads back that it runs, keeps it listed and retries
if not, and the state file carries it across an ops restart. Every member must be running
and without a fault, or the whole outage is refused. If injecting it fails, the reply is 502
`{"error", "instances": [the instance id of each member's fault], "commands"}`. Its
message says the members were stopped (`docker stop -t 2`, exit 0) and read back exited,
and that the watchdog is set to start them again after the timer and read back whether
they run.

### POST /fault

```json
{"what": "broker"|"bookie"|"zookeeper"|"proxy", "n": 1, "kind": "<kind>", "seconds": 5..300,
 "delay_ms": 1..5000, "jitter_ms": 0..delay_ms, "loss_pct": 1..99,
 "peers": ["zookeeper", ...] | ["all"], "action": "DROP"|"REJECT",
 "expect_id": "<full container id, optional>"}
```

`n` defaults to 1 (proxy: 1 only). `delay_ms` and optional `jitter_ms` for `delay`;
`loss_pct` for `loss`; `peers` (non-empty, `"all"` alone) and `action` for `partition`.
`expect_id`: as for [POST /op](#post-op); the target is inspected first, and a container
with another id, or none, is 409 `{"error": "container changed: ...", "commands"}` before
anything is recorded or done. Refused (400) when the target is not running or already has a
fault. The fault is written to the state file before the target is touched (refused, 502, if
that write fails). 200 `{"message", "fault": Fault, "commands": [Command]}`; the fault
carries its `instance` from here on. If applying or reading back fails, the fault is undone
and read back: 502 `{"error", "instance", "commands"}`; if undoing fails too, the fault stays
listed with its error and the watchdog retries it.

What "read back" means per kind:

- `stop`/`kill`: the container `exited`; `pause`: `paused` (`docker inspect`).
- `delay`/`loss`/`isolate`: the root qdisc of `eth0` is netem and its delay, jitter and loss
  each equal what was asked; anything else on the device is refused: a delay or loss
  correlation, any other netem setting, a queue limit other than tc's default 1000,
  another qdisc.
- `partition`: chain `LAB-PARTITION` declared and holding exactly the rules asked, in order
  (an extra `RETURN` or `ACCEPT` ahead of a `DROP` would let packets through), and the jump
  to it the first rule of `INPUT` and of `OUTPUT`, so no earlier rule accepts packets before
  they reach it.

Network faults also check the container is the same one (id and start time) afterwards.

### POST /restore

`{"what", "n", "instance"?}` ([C23](#c23-restore-by-instance)):

- 200 `{"message", "instance", "restored": true, "commands"}` when the target's fault was
  reverted (`instance`: the restored fault's). With `instance`, only if the active fault
  there is that instance.
- 200 `{"message", "instance", "restored": false, "ended_how", "ended_at",
  "active_instance", "commands"}` when the named instance has already ended: nothing is
  done. `ended_how` and `ended_at` come from its history entry; `active_instance` is the
  instance active on the label now, or `null`.
- 409 `{"error": "fault instance changed: expected <i>, found <j|none>", "commands",
  "mutated": false}` when another instance (or none) is there and the history does not hold
  the named one. Nothing is done.
- 400 if that target has no fault and no `instance` is given; a malformed `instance` (not an
  id of up to 100 letters, digits and `:._-`) is 400 too.
- 502 when the target's fault is still being reverted or read back after 120 s, or the
  revert failed.

`{"all": true}`: 200 `{"message", "results": [RestoreResult], "commands"}`; when any
fails, 502 `{"error", "results", "commands", "mutated"}`. `instance` together with `all` is
a 400. Restore-all binds each fault to the instance listed when the restore began, so a
fault injected meanwhile on the same label is not touched. Restores are allowed while a
barrier is held.

`RestoreResult`: `{"label", "instance", "ok": true, "restored": true|false, "ended_how"?,
"message", "commands"}` or `{"label", "instance", "ok": false, "error", "mutated",
"commands"}`. A failed result carries its own `mutated`, judged only from what ran for
that fault.

A fault leaves the list only when a read-back shows it gone:

- process faults: the container the fault was put on (by id) `running` again;
- network faults: no netem or no partition chain in its namespace, or Docker reporting no
  network namespace (no process and no sandbox) for it;
- either: Docker reporting no such container. The fault then ends with `removed: true`, and
  `replacement` says what container has its name now (`{"id", "state", "started",
  "error"}`, or `null` when none). A recreated namesake is read, never started, unpaused or
  changed.

A paused target, a stopped one whose namespace Docker still reports, or a failed
`docker inspect` keeps the fault listed and retried.

### POST /reset

Body `{}` (any option is a 400). Brings the containers back to the lab's base topology, in
three steps, each reported:

1. restore every active fault, as `{"all": true}` above; when any fails, the reset stops
   there with that restore's 502 (`results`);
2. start each base container (`zookeeper-1..3`, `bookie-1..3`, `broker-1..B`) that Docker
   reports `exited` or `created`, and unpause each it reports `paused`;
3. when Docker lists a number of broker containers other than B, scale brokers to B (as
   `scale` above, with its read-back).

B is `OPS_BROKERS` (compose passes its `BROKERS`, default 2), from 1 to 4. Then every base
container is inspected, and so is the spare `bookie-4`. 200 `{"message", "steps": [{"step",
"ok", "message"}], "states": {"<label>": "<state>" | "unreadable: …"}, "commands"}` only
when every base container reads back `running` and every step succeeded. The message lists
each base container's state as read back. The spare bookie is left as it was (stopping it
could take ledger copies offline); its state is in `states` and the message. Data is kept:
no volume is touched. Otherwise 502 `{"error": "reset incomplete: read back not running: …;
failed steps: …", "steps", "states", "commands", "mutated"}`.

It is in the same group as `/op` and `/fault`: refused with 409 while a barrier is held,
and one request at a time. A start or unpause on a target with an active fault is refused
(400), as for `/op`. `./crashlab reset` is a different thing: it stops everything, deletes
ZooKeeper's and the bookies' volumes and starts again.

### POST /barrier

Holds or releases a barrier: while one is held, `/op` and `/fault` are refused (409
`{"error": "refused while a barrier is held (<reason>)", "commands", "barrier"}`); restores,
reverts, read-backs and reads go on.

- `{"hold": 1..900, "reason": "<text>"}`: waits for a running request to finish (up to
  330 s; else 409), so none is under way once it is held. 200 `{"message", "token", "id",
  "incarnation", "since", "until", "hold_s", "generation"}`; `generation` numbers the fault list's state, so a later read-back can tell
  whether it changed. The barrier expires after `hold` seconds (monotonic).
- `{"renew": "<token>", "hold": 1..900}`: extends a barrier still held, from now: 200
  `{"message", "id", "incarnation", "since", "until", "hold_s", "renewed", "generation"}`; 409
  `{"error", "incarnation"}` when it is not held (it expired, was released, or ops restarted
  since it was taken: new faults and operations may have been admitted meanwhile).
- `{"seal": "<token>"}`: checks, by the helper's monotonic clock alone, that the barrier is
  still held (so it was held without a break since it was taken), then holds it with no end
  until the ops process exits (or it is released): 200 `{"message", "id", "incarnation",
  "sealed": true, "since", "sealed_at": t, "until": null, "renewed", "generation"}`. Sealing a
  sealed barrier gives the same reply again, and so does a `renew` of it (no end is put
  back). 409 `{"error", "incarnation"}` when it is not held; the startup barrier and an
  unknown token are refused the same way.
- `{"release": "<token>"}`: 200 `{"message", "barrier"}`; 400 for an unknown token. The
  startup barrier cannot be released this way.

`./crashlab down` holds one for 900 s, renews it before each step, and exits 3 if a renewal
is refused (a lapse or an ops restart). It releases the barrier only if the read-back
afterwards is not clean. After a clean one it seals the barrier, and requires the reply to
say `sealed: true` for the same `id` and `incarnation`; otherwise it releases the barrier
and exits 3. Then it stops the ops container first, waiting at most `OPS_STOP_POLLS`
one-second polls (default 120), and stops the rest only when Docker shows that the ops
container is the one it identified before the restore (the only one, same id), that it
`exited`, and that its `StartedAt` is unchanged (not restarted). ops.py is the container's
only process, so the process that sealed the barrier ran until the exit. `FinishedAt` is
shown only, never compared: no wall clock is compared across processes. With ops gone
nothing can admit a fault. Any failure there exits 3 without stopping the rest (unless
`--force`). If the stop fails or times out while ops still runs, the sealed barrier keeps
refusing new faults and operations until ops exits or is restarted. When
the ops helper is not running, `down` exits 3 without stopping if any container of the
project exists, stopped ones included, or any helper container labelled
`crashlab.ops-helper`, since nothing can restore or check what they may hold; `--force`
stops anyway.

### POST /unresolved/ack

`{"id": "u-<hex>", "note"?: "<text>"}`: closes an open cleanup obligation (see
[GET /faults](#get-faultscommands1)) by acknowledgement. Nothing is done to any container.
It takes neither the request lock nor a barrier, so it is not refused while another
request runs or a barrier is held. The obligation moves to `unresolved_resolved` with
`resolved_how: "acknowledged"`, the note (non-printable characters removed, at most 300)
and no commands, and the state file is saved.

- 200 `{"acknowledged": true, "id", "message", "resolved"}`.
- 200 `{"acknowledged": false, "id", "message"}` when that obligation was already resolved
  (the message says how); nothing changes.
- 400 `{"error", "commands", "mutated": false}` for an id that is neither open nor among the resolved ones kept,
  an id that is not an obligation id, or a note that is not a string.
- When the save fails, the change is undone and the reply is 409 `{"error", "commands",
  "mutated": false}`.

`./crashlab ack ID [note]` sends it; it exits 0 only when `acknowledged` is true, else 3.

### Errors

Every POST's framing is checked first, before the handler is looked up, so nothing is
dispatched (`Handler.framing_error`): any `Transfer-Encoding` header, even an empty one;
`Content-Length` given more than once, even with equal values; a `Content-Length` that is
not 0 to 65536 in plain ASCII digits; or a header line the stdlib parser could not read
(it then drops that line and every header after it, so a framing header there would be
lost silently). Each is 400 `{"error", "mutated": false}`, the body is not read, and the
connection is closed. So a chunked body is never read as an empty one (`{}` is a valid
`/reset`). A POST to an unknown path is 404 `{"error", "mutated": false}`, with its body
not read and the connection closed.

Every POST body is decoded strictly: a `Content-Length` of 0 to 65536 bytes (64 KiB), a JSON
object nested at most 32 levels deep (`MAX_DEPTH`), with no `NaN`, `Infinity`, number that
overflows to infinity or duplicate key; every number is checked for type and range before
it is used (an integer, or a float with no fractional part, never a bool). A body shorter
than its `Content-Length` is 400, and the connection is closed. Anything else is 400 `{"error", "commands"}`.

A request's line, headers and body must all arrive within `REQUEST_DEADLINE_S` (15 s) of
the connection being accepted. That is an absolute deadline; no single read waits more
than `REQUEST_IDLE_S` (15 s) either. Either limit makes the read itself fail
(`DeadlineReader`); it never ends the stream, so a partly received request is never taken
for a complete one. The reply is then 408 and the connection is closed:
`{"error", "commands", "mutated": false}` when the body was late, `{"error", "mutated":
false}` when the request line or headers were. An incomplete request is never acted on.
Neither limit bounds the work a request then does, or the writing of its reply.

Every POST: 400 `{"error", "commands"}` for invalid input or a refusal; 409 `{"error"}`
while another request runs (one at a time), or `{"error", "commands", "barrier"}` while a
barrier is held; 502 `{"error", "commands"}` when a command failed. Reverts and read-backs
do not take the request lock: they run per target.

Every error reply to a POST carries `mutated` ([C22](#c22-mutated)): whether the request
changed anything.

### Fault

```json
{"label": "broker-1", "instance": "<incarnation>:<n>" | null, "kind": "partition",
 "what": "<what it does, in words; for a partition, the peers and addresses cut>",
 "params": {"delay_ms": 200, "jitter_ms": 50} | {"loss_pct": 20} | {"peers": [...], "action": "DROP"} | {},
 "netem": ["delay", "200ms", "50ms"] | ["loss", "20%"] | null,
 "seconds": 60, "since": t, "until": t, "left": 42, "overdue_s": null | 12.5,
 "deadline_in_s": 41.3, "next_try_in_s": null | 1.6,
 "phase": "injecting"|"active"|"reverting"|"failed",
 "target": {"id": "<container id>", "started": "<ISO 8601>"} | null, "container_id": "<container id>" | null,
 "group": null | "zookeeper outage 1700000000",
 "verified": "<what the read-back after injection showed>" | null, "verified_at": t | null,
 "check": Check | null, "checks": [Check], "checks_dropped": 0, "check_gaps": [CheckGap],
 "effective": {"ok": true|false|null, "at": t | null, "age_s": 3.1 | null, "why": "..."},
 "restore": {"state": "not_due"|"reverting"|"retry_wait"|"overdue", "overdue_s": null | 12.5,
             "target_held_by": null | "<what holds the target's lock>", "target_held_s": null | 3.0},
 "checking": null | {"started_at": t, "age_s": 4.0, "abandoned": false},
 "errors": ["inject: ...", "revert attempt 1: ..."], "errors_dropped": 0,
 "error": "" | "<why the last revert round failed>", "fails": 2 | null, "next_try": t | null,
 "recovered_at": t | null,
 "partition": {"action": "DROP", "groups": ["zookeeper"],
               "cut": {"zk1": ["192.0.2.11"]}, "skipped": {"zk3": "exited"}},
 "commands_dropped": 0, "n_commands": 6,
 "checks_dropped_saturated": null, "commands_dropped_saturated": null,
 "errors_dropped_saturated": null, "fails_saturated": null}
```

**Saved counts stay loadable.** Every count ops saves stays within the bound its loader
accepts: 2^62, and 1,000,000 for `fails`. These are a fault's `checks_dropped`,
`commands_dropped`, `errors_dropped` and `fails`; the same three `*_dropped` on a history
entry; and `history_dropped`, `journal_dropped` and `store.unresolved_resolved_dropped`. An
increment past the bound leaves the count at the bound and sets `<name>_saturated: true`:
the true count is at least that. Reaching the bound exactly is still an exact count and is
not marked. A fault shows its four marks (`null` when not saturated); a history entry
carries a mark only when it is true. `/faults` adds `history_dropped_saturated` and
`journal_dropped_saturated`, `store` adds `unresolved_resolved_dropped_saturated`, and
`/journal` adds `dropped_saturated`. Journal numbers are never held at the bound, since
they must be unique: once 2^62 is used, ops refuses to run a command ("no journal number is
left, so the command was not run: journal numbering exhausted …", also in
`journal_store.error`).

`what` says only what was configured or requested, never an outcome: "netem delay 200 ms
configured on the packets it sends (eth0)", "drop probability 20% configured (netem loss)
… how many are actually dropped is not measured", "drop probability 100% configured …"
(isolate), "docker stop requested (SIGTERM, then SIGKILL after 10 s)", "docker kill
requested (SIGKILL)", "docker pause requested (the cgroup freezer suspends its processes; no
signal is sent)". A partition's begins "partition rules between X and …" and says "DROP
rules installed matching packets from or to them (a matched packet is discarded, nothing is
sent back)" or "REJECT rules installed … (a matched TCP packet is answered with a TCP reset,
any other with ICMP port unreachable; whether either end receives or acts on that is not
observed)", and that no rule is installed for traffic among the peers themselves. Faults
saved by an older ops keep their older text. The [POST /fault](#post-fault) reply's
message adds what the read-back showed.

`instance`: the fault's immutable id, `<incarnation>:<n>` (the incarnation of the ops
process that injected it, and a number that process never reuses), given at injection and
kept, saved and shown unchanged until the fault ends and in its history entry; `null` only
for a fault loaded from a state file written without one. `container_id`: `target.id`.
`left`: whole seconds until the timer ends (monotonic), rounded up, never negative: 0
exactly when the timer is due (`overdue_s` not null). `overdue_s`: seconds past the timer
while the fault is still listed (`null` before; 0 or more from the deadline). How long ago
a due timer ended is `overdue_s`, never `left` ([C47](#c47-overdue-faults)). `left` is an
upper bound (up to 1 s over), for display: a reader must not age it by subtracting elapsed
time, since that would claim to know which side of the deadline the timer is on.
`deadline_in_s` ([C50](#c50-monotonic-deadline-distances)): the exact seconds from the
reply to the timer's end, on the helper's monotonic clock, unrounded, never null; above 0
exactly while `overdue_s` is null, 0 or below once due (negative past it). `next_try_in_s`
(C50): the seconds from the reply to the next revert try, on the same clock, unrounded; 0 or
below once due; null unless this ops process scheduled a retry after a failed revert (none
failed, or ops restarted since: a saved `next_try` then only says what an earlier process
planned, and the fault is reverted as soon as it is due). `phase`: `injecting`
(recorded, not yet verified), `active`, `reverting`, `failed` (a revert round failed;
retried with back-off: `fails` rounds so far, `next_try` when, by the wall clock, for
display; ops schedules the retry on its monotonic clock, and `next_try_in_s` is the
distance to it). The wait after `fails`
failed rounds is 2^`fails` s, at most 30 s; the cap is applied before the power is worked
out, so a large count waits 30 s. `fails` stops rising at 1,000,000
(`fails_saturated: true` once a round past it was not counted). `target`: the
container the fault was put on, by id and start time; actions use the id (only a fault
saved without an id falls back to the name). `recovered_at`: set when the fault was loaded
from the state file after an ops restart; its timer then keeps what was left of it by the
wall clock, never more than `seconds`, and a fault whose recorded start is in the future
(the clock went back) is reverted at once.

The watchdog binds each revert job to the fault instance it found due. Under the target's
lock the job checks again that the same instance is still there, that its timer is up, and
that it is not waiting out a failed revert's backoff; otherwise it reverts nothing. A
different instance on the same label is never reverted by an older job.

`restore`: where the fault's restore stands. `not_due`: time is left on its timer;
`reverting`: a revert is under way; `retry_wait`: a revert failed and the next try is
`next_try_in_s` from the reply (at `next_try` by the wall clock); `overdue`: its time is up and no revert is under way yet. `target_held_by` says
what holds the target's lock (and for how long, `target_held_s`), `null` when nothing does
and the watchdog starts the revert within a second. `checking`: the periodic read-back in
flight on the target, if any: when it started, how long it has run (monotonic), and whether
it was abandoned.

`Check`: one read-back, `{"started_at": t, "at": t, "dur_s": 0.8, "by":
"injection"|"periodic", "abandoned": false, "ok": true|false|null, "detail": "..." | null,
"error": null | "...", "age_s": 3.1 | null}` (`checks` items also carry `n_commands`; `check`
carries `commands` with `?commands=1`). `started_at` is when the read-back began and `at`
when it completed (wall clock); `dur_s` how long it took (monotonic). What it saw held at
some moment between the two. `ok` true: in place as asked; false: it no longer holds
(container restarted, recreated or stopped, settings changed, a partition peer's address
moved, a rule added ahead of the cut); `null`: it could not be read. `age_s` is the time
since its completion on the helper's monotonic clock (`null` for a read-back from before the
helper's restart).

Each periodic read-back runs in its own thread, one at a time per target, and never holds
the target's lock, so a revert never waits for one; each command it runs is capped at 20 s.
One that has not completed within 30 s, or whose fault starts being reverted while it runs,
is abandoned: it is recorded at once with `abandoned: true`, `ok: null` and an `error` saying
why, timed from its start to then, and its own result, if it comes, is not used. `check` is the latest periodic read-back (every
`check_every` s); `checks` keeps the injection's and every periodic one, the newest 100,
`checks_dropped` counting the rest. Each `checks` item carries `since_prev_s`: seconds from
the completion of the read-back before it to its own completion, on the helper's monotonic
clock (`null` when not timed on one clock,
because ops restarted between them).

`check_gaps` (on faults and history entries): `[{"from": t, "to": t | null, "s": seconds |
null, "why"}]`, where the kept read-backs do not cover the fault: older read-backs dropped,
two in a row more than `stale_after` apart, two not timed on one clock, and for an ended
fault the stretch from the last read-back to its end. `from` and `to` are wall times for
display; `s` is measured (`null` when not). A verified interval is never joined across a gap.

`effective`: whether the fault holds now, from the latest read-back: `ok` true or false only
when that read-back is at most `stale_after` (25) s old; `null` when the fault is not active,
was not read back since the helper started, the read-back failed, or it is older; `why` says
which.

`partition` is present only for partition faults; `cut` maps a peer label to the IPv4
addresses cut, `skipped` a peer label to its state when it was not running. `kind` may also
be `leftover` (or `pause`): something found at startup that could not be cleared or read,
tracked (phase `failed`, `seconds: 0`) so the watchdog keeps trying. `errors` keeps the
newest 50 (`errors_dropped` counts the rest). A fault keeps at most 300 commands (the first
100 and the latest 200); `commands_dropped` counts the rest.

### FaultHistoryEntry

```json
{"label", "instance", "container_id", "kind", "params", "what", "seconds", "since", "until", "ended_at": t,
 "ended": "expired"|"restored"|"failed", "overdue_s": null | 3.2,
 "note": "" | "<what the revert's read-back showed, and anything unusual>",
 "errors": [...], "errors_dropped": 0, "target": {...} | null, "group": null | "...",
 "verified": "..." | null, "verified_at": t | null, "check": Check | null,
 "checks": [Check], "checks_dropped": 0, "check_gaps": [CheckGap], "removed": false, "replacement": null,
 "restore_readback": null | {"started_at": t, "at": t, "dur_s": 0.3, "detail": "..."},
 "commands_dropped": 0, "n_commands": 9}
```

`restore_readback`: the read-back that showed the fault gone, from its start to its
completion, and what it showed (`null` when none was kept).

`expired`: reverted by the watchdog when its timer ended (`overdue_s`: how late);
`restored`: on request; `failed`: the injection failed and was undone. `check` is the last
periodic read-back before it ended; `checks` its read-backs (at most 100); with `?commands=1`
the entry has `commands` instead of `n_commands`. `removed` and `replacement`: see
[POST /restore](#post-restore).

### Command

```json
{"seq": 812, "cmd": ["docker", "run", "--rm", ...],
 "line": "PULSAR_VERSION=4.0.14 docker compose ...", "env": {"PULSAR_VERSION": "4.0.14"} | null,
 "state": "running"|"done"|"timeout"|"failed_to_start"|"interrupted", "rev": 813,
 "rc": 0 | null, "error": null | "...", "persist_error": null | "...",
 "out": "<stdout+stderr, at most 2000 chars>", "t": 1700000000.123, "dur_s": 0.41,
 "by": "POST /fault" | "watchdog <container>" | "read-back <container>" | "startup" | "startup leftovers" | ...,
 "stdin": "<only when there was one>"}
```

Every command is numbered (`seq`) in the journal and also kept in the record it belongs to
(a fault, a history entry, the startup record, a reply). `line` is the command as a shell
would take it, environment overrides first; `env` the extra environment (null without).
`state`: `running` (started, no exit code yet), `done` (it exited: `rc` is its exit code;
`rc` is non-null only in this state), `timeout` (killed at its time limit), `failed_to_start`
(it could not be run) or `interrupted` (it was running when the helper restarted: its outcome
is unknown); the last three carry `error`. `rev`: the journal revision of this version of the
entry (see [GET /journal](#get-journalafternlimitm)). `persist_error`: why writing this entry to the
journal file failed, else null. `dur_s` how long it ran.

### The state file

`/state/faults.json` (`OPS_STATE_DIR`), written atomically (a temporary file, fsync, rename)
before anything is done to a target and after every change:

```json
{"version": 4, "faults": {"<container name>": Fault without its monotonic fields},
 "history": [FaultHistoryEntry], "startup": {...this start's record}, "history_dropped": 0,
 "journal_dropped": 0, "journal_seq": 812, "journal_dropped_through_rev": 0,
 "unresolved": [Obligation], "unresolved_resolved": [ResolvedObligation],
 "unresolved_resolved_dropped": 0, "history_dropped_saturated": false,
 "journal_dropped_saturated": false, "unresolved_resolved_dropped_saturated": false}
```

The three `*_saturated` marks are optional, null or a boolean. Anything else makes the
file unreadable, the same as a bad top-level count. Faults and history entries carry their own marks (see
[Fault](#fault)): null or a boolean, anything else malformed.

It is written as strict JSON (no `NaN` or `Infinity`). The obligations are those of
[GET /faults](#get-faultscommands1)' `store`.

The command journal is not in this file: it is appended to `journal.jsonl` beside it (see
[GET /journal](#get-journalafternlimitm)). When `journal.jsonl` is absent, an older (version 2) file's `journal` is
read instead.

At start each fault, history record and obligation is checked before anything is
installed, for the fields the helper's recovery, read-backs, reverts and views read, nested
ones included (a check's `at`, `commands`, ...). That includes:

- a fault's `label` equal to the label of its container (its key); a history entry's
  `label` the label of a lab Pulsar container, and its `kind` a fault kind;
- `commands` (of a fault, a check, a history entry, a resolved obligation and the startup
  record) as lists of command records shaped as ops writes them ([Command](#command));
- every wall-clock time (`since`, `until`, a check's `at` and `started_at`, a check gap's
  `from` and `to`, `verified_at`, `next_try`, `recovered_at`, `ended_at`, an obligation's
  `since`, `resolved_at` and `last_check.at`, a command's `t`) between 1970-01-01 and
  2100-01-01 UTC, so displaying one never fails;
- an obligation's `container_id` null or a container id;
- a kind that agrees with what it records (delay, loss, isolate: a netem qdisc only,
  parsed as that kind; partition: its partition only, with its action and peer addresses;
  stop, kill, pause: neither; leftover: at least one).

A number read from the file is a finite float or an integer of magnitude at most 2^62.
Some are held to their own domain as well: a fault's `fails` at most 1,000,000 (ops never
counts past it), and a fault's or history entry's `seconds` at most 300.
An integer is checked against that bound and never converted to a float, so an oversized
one makes its record malformed instead of raising. Each record is checked on its own: an
exception while checking or normalizing one record makes only that record malformed
("could not be validated (…)" or "could not be normalized (…)").

Every field named `*_m` (a monotonic-clock reading) is dropped from what is read, at any
depth: it means nothing outside the process that took it. A fault's kept read-backs are
then "not read back since ops started" (`effective.why`) until this process reads it
back. The command journal is read even when the state file is not, or loading it failed. Some
bookkeeping fields are normalized instead: null `errors` or `checks` become empty lists,
null counts read as 0, and a history entry without `commands` has `commands: null` (not
recorded).

- A file that cannot be read or is not supported (not a JSON object, a version newer than
  4, `faults` not an object, `history` not a list) is moved aside as
  `faults.json.unreadable-…` and no fault or history in it is loaded. Every fault it
  listed, or one entry saying which faults is not known, goes to `store.unresolved`. The
  obligations it saved are still carried on when the file parses as an object.
- When some records are malformed, the well-formed ones are loaded, the file is copied
  aside as `faults.json.malformed-…` and then rewritten. Each malformed fault goes to
  `store.unresolved`; malformed history entries are dropped.
- A malformed saved obligation stays open, as a new obligation saying so (with its
  container when that can be read). A malformed resolved one is dropped and counted in
  `unresolved_resolved_dropped`.
- If loading stops part way for any other reason: the file is copied aside as
  `faults.json.unloaded-…`, `store.load_error` says "loading stopped part
  way (…)", the startup errors say "loading the earlier run's state failed: …", and each
  fault the file listed that was not installed becomes an obligation. The saved obligations
  are carried on if they were not yet; if they cannot be read, one obligation says so. A
  fault already installed gets no obligation. History not yet installed is only in the copy.
- `store.load_error` says which case applied, and what was wrong ("… and K saved
  unresolved cleanup record(s) malformed" when obligations were).

**Keeping the file aside.** Every such copy is named `faults.json.<tag>-<unix
seconds>-<8 hex digits>` and created exclusively (`O_EXCL`; a name clash is retried with
another suffix), so no earlier copy is ever replaced. A copy is written, fsynced, read back
byte for byte equal to the original, and then its directory is fsynced; a partial copy is
removed. A move is a hard link under the new name, the directory fsynced, then the old name
unlinked and the directory fsynced again; where hard links are not supported, it is a copy
as above. `store.kept_aside` lists each copy kept (`tag`, `how`, `aside`).

If the copy or move fails, the original is never replaced. The startup errors say "the
state file … was NOT kept aside (…): nothing is saved until it is (retried before each
save)". Each save first tries to keep it aside again; while that fails, nothing is written,
`store.save_error` says "not saved: the state file an earlier run left could not be kept
aside (…), so it is not replaced; faults and obligations are kept in memory only", and ops
goes on running. Once a later try succeeds, the startup notes say so and the save goes
ahead.

The service, the watchdog and HTTP start regardless.

## Stream message

```json
{"full": true, ...Meta, "frames": [Frame], "series": [SeriesPoint], "events": [Event],
 "inc": "<lab incarnation>", "seq": 812 | null, "age_seq": 812 | null, "age_s": 0.3 | null}
```

On a full message: up to 300 frames, oldest first, all but the newest stripped by
[lite](#lite-frames); up to 300 series points; every event the lab holds (at most 400).
Otherwise: every frame and series point with a `seq` above the last message's, in the same
shape (all but the newest frame lite), or the newest frame and point again when there is
none, and the new events. `inc`: the lab's incarnation; `seq`: the `seq` of the frame the
message carries last; `age_seq`: the frame `age_s` describes, the same one
([C35](#c35-delivery-cursors)). `age_s`: that frame's age when the message was written
([C32](#c32-frame-age-at-send)); null before the first frame.

### Meta

Sent in every stream message and in `/api/state`.

| key | type | meaning |
|---|---|---|
| `workload` | Workload | `{mode, producers, consumers, rate, sub_type, work_ms, conversations, seed}` |
| `limits` | object | `{"producers": [0, 8], "consumers": [0, 8], "rate": [1, 2000], "work_ms": [0, 1000], "conversations": [1, 200000], "seed": [0, 999999]}` |
| `sub_types` | [string] | `["Shared", "Key_Shared", "Failover", "Exclusive"]` |
| `url` | string | the service URL of the current mode |
| `cluster_name` | string | Pulsar cluster name |
| `receiver_queue` | int | consumers' receiver queue size (100) |
| `max_pending` | int | producers' max pending messages, per partition (2000) |
| `producer_config` | object | the producer settings as passed to the client: `{"send_timeout_millis": 30000, "block_if_queue_full": false, "max_pending_messages": 2000, "batching_enabled": false}`. Batching is off: each message is its own entry |
| `session_timeout` | number | seconds; the scale of the session ring ([C24](#c24-session-timeout)): the session timeout the brokers request, or the lab's `SESSION_TIMEOUT` when assumed |
| `session_timeout_source` | string | `"broker"`: read from the brokers' runtime configuration; `"assumed"`: the lab's own setting, used when no broker gave a value or the brokers disagree |
| `session_timeout_key` | string \| null | the configuration key that decided (`metadataStoreSessionTimeoutMillis` or `zooKeeperSessionTimeoutMillis`); null when assumed |
| `session_timeout_read_at` | t \| null | the oldest of the agreeing runtime-configuration reads; null when assumed |
| `session_timeout_err` | string \| null | why some or all brokers gave no value, or that they disagree; null when every listed broker gave it |
| `ops` | bool | an ops helper is configured |
| `samples_per_sec` | number | sampled messages per second at most |
| `samples_mismatched` | int | deliveries that named a followed message's id but whose identity disagreed with it (not applied to it) |
| `samples_mismatched_fields` | `{epoch, key, seq}` | of those, how many disagreed on each field (one delivery can count in several); which fields disagreed is measured, why is not |
| `versions` | Versions \| null | null until first read; sent without the `docker` identity kept with it (see [C20](#c20-docker-identity-aged-by-its-inspection)) |
| `delivery` | Delivery | the current epoch's totals, with its classification coverage ([C31b](#c31b-delivery-card-coverage)) |
| `recon` | Recon | the reconciliation state |
| `experiments` | [ExperimentSpec] | the guided experiments |
| `runs_store` | `{dir, error}` | as in `GET /api/runs` |
| `fault_options` | object \| null | from the ops helper's last `/faults` read: `{kinds, peers, actions, max_seconds, check_every, store, startup, history_dropped, read_at, barrier, stale_after, journal_seq, journal_dropped, journal_store, incarnation, history_dropped_saturated, journal_dropped_saturated}` (a `*_saturated` true: the count beside it is at least that); null without an ops helper or before the first read |
| `client_log` | ClientLogHealth | the client library log reader's health ([C48](#c48-client-log-health)) |

### Delivery

```json
{"epoch": "<id>", "draining": bool,
 "attempted", "acked", "rejected", "ambiguous", "received", "processed",
 "dup_deliveries", "dup_processed", "reordered", "dup_reordered", "foreign",
 "acked_received", "pending", "untracked", "unclassified", "unreadable", "conversations",
 "unreceived": int | null, "unprocessed": int | null, "classification_complete": bool,
 "identity_complete": bool,
 "coverage": {"complete": bool, "max_runs": 250000, "runs": int, "untracked_from_attempt": int | null},
 "producers_paused": ["reconcile"|"handover"], "fenced": int, "fenced_deliveries": int,
 "caveats_dropped": int,
 "e2e_unmeasured": {"foreign_process": int, "no_monotonic_stamp": int, "clock_went_backwards": int},
 "left_behind": [{"name", "role", "epoch", "alive", "ended", "crashed", "stopping",
                  "close", "unclosed", "fenced"}]}
```

All counts since the epoch began. Epoch ids are `<random per lab process>.<n>-epoch`, so
two lab starts never share one. `pending`: sends not answered yet. `acked_received`:
messages both acked and received (a delivery that beats its own send callback is counted
once both happened). `unreceived`: `acked - acked_received`, acked and not received yet;
`unprocessed`: received, not processed. Both are `null` past the accounting limit.

Order is scored two ways, never mixed: `reordered` counts messages whose **first**
delivery came after a later message of the same conversation (the contract's order, which
decides the verdict); `dup_reordered` counts **repeated** deliveries that also came after a
later message (at-least-once redelivery: reported, not part of the verdict). A delivery
can be both a duplicate and out of order. `foreign`: deliveries from an earlier epoch or of
a conversation the epoch does not know (not scored). `untracked`: deliveries not scored because the epoch is past the accounting
limit. `unreadable`: deliveries whose payload is not one the lab writes; they count in
`received` too. `unclassified`: every delivery of the epoch that was not checked for
duplicates or order (foreign, untracked and unreadable ones);
`classification_complete`: true only when it is 0. Otherwise `dup_deliveries`,
`reordered` and `dup_reordered` are lower bounds ([C31b](#c31b-delivery-card-coverage)).
`identity_complete`: true only when every delivery of the epoch was identified, that is
`unreadable` is 0 (a foreign delivery is identified, as foreign); see
[C37](#c37-identity-completeness-for-loss). `coverage`: delivery accounting keeps sequence numbers as ranges, at most
`max_runs` (250,000) per epoch; past that, identities are not tracked from attempt
`untracked_from_attempt` on and `complete` is false.

`e2e_unmeasured`: deliveries whose end-to-end time is not measured, counted per reason:
`foreign_process` (the message's epoch id is not this lab process's, so its monotonic send
stamp is another process's clock), `no_monotonic_stamp` (its payload carries no monotonic
send stamp), `clock_went_backwards` (receive minus send on the monotonic clock came out
negative). The page states these reasons and no other cause; a lab that sends a bare
number is shown without a reason. `e2e_p99` covers only the deliveries that were timed.
`producers_paused`: why producers are held now (empty: sending). `fenced`: callbacks from
apps of an earlier epoch that arrived late and were not counted. `fenced_deliveries`:
deliveries a stopped or earlier-epoch consumer refused (neither counted nor acknowledged).
`caveats_dropped`: caveats past the 20 an epoch keeps. `left_behind`: apps removed by a
change that are still running, or whose client close failed (each with its
[lifecycle fields](#client)); forgotten once they have ended and closed.

### Recon

Every state carries `epoch` (the current epoch) and `previous` (the last report of an
earlier epoch, or null):

- `{"state": "idle", "epoch", "report": null, "previous"}`: no reconciliation in this epoch
  yet; a workload restart returns to this, moving the report to `previous`;
- `{"state": "draining", "epoch", "since": t, "since_mono", "since_age_s", "report": Report | null,
  "previous"}` (`report`: this epoch's earlier one, if any). `since` is a wall time;
  `since_mono` is the drain's start on the lab's monotonic clock; `since_age_s` is the
  seconds from it to the message's reference (a state message's capture, or a stream
  message's last frame measurement). `since_age_s` is null when the drain began after
  that reference or either time is not known, and in every other state
  ([C57](#c57-elapsed-durations-are-monotonic-or-shown-as-start-times));
- `{"state": "done", "epoch", "report": Report, "previous"}`;
- `{"state": "failed", "epoch", "error", "report": Report | null, "previous"}`.

`Report`:

```json
{"epoch", "drained": bool, "identity_complete": bool,
 "why_not": "" | "<why the report cannot establish loss>",
 "verdict": "held"|"violated"|"inconclusive",
 "totals": {...the Delivery counts, conversations, unreceived, unprocessed, coverage,
            classification_complete, identity_complete},
 "coverage": {...as in Delivery},
 "caveats": ["<what weakens this epoch's findings, e.g. a producer handover with sends in flight>"],
 "caveats_dropped": 0,
 "processing": {"complete": bool | null, "unprocessed": int | null},
 "producers": {"at": t, "acknowledged": ["producer-1"], "unacknowledged": []},
 "findings": [{"kind": "coverage"|"loss"|"missing"|"order"|"anomaly"|"duplicates"|"ambiguous"|"unprocessed"|"classification",
               "text", "examples": ["conv-000001#12", ...]}],
 "window": {"from": "mark"|"epoch start", "drained": bool, "identity_complete": bool,
            "unreadable": int, "attempted", "unanswered", "acked_not_received",
            "ambiguous_delivered", "ambiguous_not_delivered", "rejected_delivered",
            "reordered", "dup_messages", "dup_reordered_messages", "dup_processed_messages",
            "keys": {"not_received": [...], "unanswered": [...]}, "keys_dropped": 0},
 "t": t, "took": 1.4, "workload": Workload}
```

**When the drain is complete.** The producers are asked to pause, and each must acknowledge the pause
within 5 s (`producers`). Then the lab waits until every send is answered and every acked
message is received and processed, or nothing moves for 20 s, at most 120 s (monotonic).
`drained` is true only when every producer acknowledged the pause, no send is unanswered,
accounting is within its limit, and, if any acked message is missing:

- every current consumer is alive and shown connected by an observation taken after the
  drain began and no older than 6 s (`DRAIN_CONN_FRESH_S`), both on the lab's monotonic
  clock. A cached observation from before the drain, a stale one (a stalled tick, a
  blocked connection check) or one whose monotonic time is not known leaves the drain
  inconclusive, with a reason that names the consumer;
- an admin pass that **began after** the drain (the second reading the admin source
  publishes after the call: pass order, not clocks) read a complete inventory: the topic's
  partition count read successfully in that pass, every partition that acknowledged a send
  of the epoch within that count, and every partition's backlog read from its owner's
  `/metrics` in that pass (fresh, no stats error);
- every broker whose `/metrics` gave one of those backlogs reports
  `exposePreciseBacklogInPrometheus=true` in its own `GET
  /admin/v2/brokers/configuration/runtime` (read then, from that broker). With the default
  `false` the broker's backlog is an estimate, and an estimate never establishes a drain;
  a setting that cannot be read is not `true`;
- the total of those backlogs is 0;
- the consumer rule above holds again once the backlog is verified, since that read waits
  for later admin passes. A consumer that disconnected, or whose observation went stale,
  meanwhile leaves the drain inconclusive, with the reason prefixed "after the backlog was
  verified: ". Each check reads one consumer's connection observation as one snapshot
  (`App.conn_obs`: connected, wall time, monotonic time and error together), never field
  by field.

Fenced old consumers are a precondition of the epoch itself (see
[The delivery lifecycle](#the-delivery-lifecycle)): a restart does not start an epoch while a
left-behind consumer could still acknowledge. `why_not` says which condition failed.

`verdict` is `inconclusive` whenever `drained` is false, the accounting limit was reached,
nothing was sent, or a delivery had an unreadable payload (which message it was is not
known; `why_not` says so); `violated` for loss, a rejected message delivered, or a first delivery
out of order (`reordered`); else `held`. `drained` means only that the transport drain
finished. `loss` ("were never delivered") is a finding only when `drained`,
`coverage.complete` and `identity_complete` are all true
([C37](#c37-identity-completeness-for-loss)). Otherwise the same messages are `missing`:
"not received yet" without a complete drain, "were not observed delivered" after one, and
with unidentified deliveries either text adds "; N deliveries could not be identified, so
they may be any of these". The lab's message records follow the same rule: `lost` only
when the report establishes loss, else `unresolved` with the report's `why_not`.
Delivery is the only evidence: `ambiguous_delivered` / `ambiguous_not_delivered` count
ambiguous sends that were / were not observed delivered; whether the broker stored a
message is never measured. `processing.complete` is `null` past the accounting limit, and
also when a delivery was unidentified, unless an identified message is known unprocessed
(then `false`).
`examples` holds at most 8 ids. `caveats`: the newest 20, `caveats_dropped` the rest.
When some deliveries were not checked (`totals.unclassified` above 0), the `order` and
`duplicates` findings say "at least N … (M deliveries not checked for duplicates or
order)", and a `classification` finding gives the breakdown: of an earlier epoch or an
unknown conversation, past the accounting limit, with an unreadable payload.

`window` counts **message identities attempted after a mark** (a guided run's baseline
start), or the whole epoch (`from: "epoch start"`) for a reconciliation from the page or
when the epoch changed after the mark; never deliveries that merely happened after it.
`reordered`: messages of the window first delivered after a later message;
`dup_messages`: messages delivered more than once; `dup_reordered_messages`: messages
delivered again after a later message; `dup_processed_messages`: messages processed more
than once (each a count of messages, not of deliveries: a message delivered three times is
one `dup_message`). Every window count is `null` past the accounting limit; `keys` lists at
most 1000 ids each, `keys_dropped` the rest. `window.unreadable` is the epoch's count of
deliveries whose payload could not be read, not a count for the window: which messages they
were is not known. With it, the window alone carries every input of
[C41](#c41-one-delivery-evidence-rule). The lab's `report_identity` and `loss_established`
(which decide `lost` records) call runs' `delivery_evidence`, the one Python
implementation of C41.

Classification holds the lab's lock for at most about 20,000 ranges at a time, within one
conversation too, so a large epoch never blocks traffic accounting for long; each chunk is
classified as it stands when it is read.

### ExperimentSpec

```json
{"id": "kill", "title": "kill -9 a broker", "question", "target", "fault",
 "baseline_s": 15, "observe_s": 90, "kind": "fault"|"workload",
 "params": {"<name>": {"min": 1, "max": 5000, "default": 200}}}
```

Ids: `graceful`, `kill`, `scale`, `bookie`, `zk`, `order`, `backlog`, `proxy`, `freeze`,
`isolation`, `slow-bookie`.

### Versions

```json
{"brokers": {"broker-1": {"addr": "<host:port>", "pulsar": "4.0.14", "commit": "...", "jvm": "...", "read_at": t}},
 "zookeeper": {"zookeeper-1": {"addr": "zk1:2181", "version": "3.9.x", "commit": "..."|null, "built": "..."|null,
                               "read_at": t}},
 "proxy": {"pulsar", "commit", "jvm", "read_at"},
 "client": {"pulsar-client": "3.13.0", "python": "3.12.x"},
 "containers": [Container] | null, "engine": "..." | null, "engine_error": null | "...",
 "containers_read_at": t | null, "containers_err": "<only when the ops helper's /versions failed>"}
```

Any broker, ZooKeeper or proxy entry may be `{"err": "...", "read_at": null}` instead (plus
`addr`). Each part carries its own `read_at`, the time it was read, so an earlier part of
one pass is never dated by the pass's end. `brokers` lists the registered brokers only.
`containers` is the ops helper's `/versions` list (validated: a list of objects with a
`name`) with `lib` replaced by `jars: {"pulsar": "4.0.14", "pulsar proxy": ..., "bookkeeper":
..., "zookeeper": ...}` (only the jars found), or `jars: null` when the listing was not read
(`lib_error` says why); `null` without an ops helper or when the read failed
(`containers_err`). `containers_read_at` is the helper's `read_at`. `engine_error` is
`"no engine in reply"` when the helper sent none, absent without an ops helper. The
`versions` source's age (in `sources`) says how old the newest pass is.

### Frame

What the map showed in one second.

| key | type | meaning |
|---|---|---|
| `t` | number | when the frame was taken: the same measurement as its series point's `t` |
| `inc`, `seq` | string, int | the delivery cursor ([C35](#c35-delivery-cursors)): the lab's incarnation and the tick's number, the same as its series point's |
| `mode`, `sub_type` | string | the workload's at that time |
| `cluster` | Cluster | the readings |
| `clients` | [Client] | |
| `keys` | object | `{"conv-000000": [partition, "consumer-1"]}`: for the first 64 conversation IDs (`WHEEL_KEYS`, a fixed choice, not a ranking), the partition and consumer of the latest delivery; an ID appears once a delivery of it is observed |
| `trace` | Trace \| null | |
| `samples` | [Sample] | messages whose sampling finished since the last frame |
| `quorum` | `{ledger, E, Qw, Qa, read_at, read_age_s}` \| null | from the last ledger metadata the sampler read, and when (`read_age_s`: see [C32](#c32-frame-age-at-send)) |
| `run` | LiveRun \| null | the guided run in progress |
| `generation` | `{source: int}` | the generation of each source's published reading this frame was built from (see [C11](#c11-atomic-generations)); every field derived from a source (the cluster, `zk`, `internals`, the bookie facts, the clients' `assigned`) comes from that generation; the page shows it in the source's tooltip |
| `ranges_dropped` | true | only on lite frames |

### Cluster

| key | type | meaning |
|---|---|---|
| `brokers` | [string] | registered brokers (`brokers/<cluster>`), by name |
| `broker_ids` | [string] | the same, as `host:port` |
| `broker_names` | object | `{"broker-1": "<host:port>"}`: label to id, as this pass named them. A label can gain or lose " (last known)" while the id stays; brokers are tracked by id |
| `broker_errors` | object | `{"broker-2": "<why its ownedNamespaces read failed>"}` for this pass |
| `bookies` | [string] | bookies drawn: every bookie known except one that is both not registered (`registered: false`) and refused (`reachable: false`); a fact left unknown by a failed or stale read never hides a bookie |
| `bookie_ids` | [string] | the same, as `host:port` |
| `bookie_names` | object | `{"bookie-1": "<host:port>"}`: label to id, like `broker_names` |
| `bookie_facts` | object | `{"bookie-1": BookieFact}`, below |
| `backlog_precise` | bool \| null | [C21](#c21-backlog-precision): over the partitions showing a backlog, `false` when any came from a broker known to report an estimate, `true` when every one came, this pass, from a broker known to report it precisely, else `null` (also with no backlog) |
| `backlog_precision` | object | `{"broker-1": {"precise": bool\|null, "error", "read_at", "process_start"}}` for each broker whose `/metrics` was read this pass: its `exposePreciseBacklogInPrometheus` from its own runtime configuration, kept for that broker process (its `process_start_time_seconds`), re-read after 60 s and retried 5 s after a failure; `null` with `error` when unread or when the process start is not in its `/metrics` |
| `down` | object | `{"broker-2": t}`: registered brokers whose ownership read stopped answering, since when (a wall time, for display) |
| `down_mono` | object | `{"broker-2": mono\|null}`: the same instants on the lab's monotonic clock ([C57](#c57-elapsed-durations-are-monotonic-or-shown-as-start-times)) |
| `down_age_s` | object | frames only: `{"broker-2": seconds\|null}`, how long each `down` broker has been silent, as lab-monotonic seconds at the frame's capture; null when not known (C57) |
| `orphans` | object | `{"broker-2": {since, why: "silent"\|"left", left_at, done_at, total, elsewhere, since_mono, left_mono, done_mono}}`: what happened to a gone broker's bundles (`total` of them, `elsewhere` reported owned by another broker, `done_at` when all were). `since`, `left_at` and `done_at` are wall times; the `*_mono` twins are the same instants on the lab's monotonic clock. Frames add `since_age_s`, `left_age_s` and `done_age_s` at the capture (C57) |
| `bundles` | [Bundle] \| null | `{range: "0x00000000_0x10000000", ...the ownership fields below}`; null until the bundles are first read (unread, not "no bundles") |
| `bundle_states` | object | the same keyed by range, without `range` |
| `partitions` | [Partition] | |
| `readings` | object | admin sub-readings, each `{read_at, error}`: `bundle_ranges` (the namespace's bundle boundaries), `partition_count` (the topic's partitioned metadata), `part_bundle` (partition to bundle; an answer that is not one of the namespace's bundles is an error). A value kept from an older read keeps that read's `read_at` |
| `inventory` | object | `{partitions_known: bool, count: int\|null, error: string\|null, read_at: t\|null}`: whether the partition list is the topic's whole list, from the latest partition-count read. `partitions_known` is true only when that read succeeded; then `count` is the topic's partition count. Otherwise `count` is null and `error` says why (never read, or the latest read failed). An empty `partitions` with an unknown inventory is not "no partitions" |
| `error` | string | `""`, `"starting"` before the first read, or why the broker list could not be read (then every state is `unknown` and every lock field null) |
| `zk` | Zk | frames only |
| `internals` | Internals | |
| `sources` | `{name: Source}` | frames only |
| `faults` | [Fault] \| null | frames only: the ops helper's active faults as last read; null without an ops helper or before the first read |
| `faults_age_s` | number \| null | frames only: lab-monotonic seconds from when the lab received that faults reply to the frame's capture ([C32](#c32-frame-age-at-send)); the helper's own ages and distances in it (`left`, `deadline_in_s`, `next_try_in_s`, `check.age_s`, `effective.age_s`) are as of its reply |
| `session_conf` | object | [C24](#c24-session-timeout): `{session_timeout, session_timeout_source, session_timeout_key, session_timeout_read_at, session_timeout_err}` from this pass's brokers; Meta carries the latest one |

`BookieFact` ([C17](#c17-tcp-probe-outcome), [C18](#c18-bookie-facts-from-their-own-generations)): two facts, each from
its own source's generation, with that generation's times and error:

```json
{"id": "<host:port>",
 "registered": true|false|null, "rw_read_at": t|null, "rw_err": null|"...", "rw_age_s": 1.2|null,
 "reachable": true|false|null, "reachable_err": null|"...", "port_read_at": t|null, "port_age_s": 0.4|null,
 "port_err": null|"..."}
```

`registered`: listed as writable by the bookie registry; `null` when that source is not a
current reading (stale), or its latest read failed (a failed read leaves membership
unknown, never "not registered"). `rw_read_at`: the wall completion of that registry read; `rw_err`:
the registry source's error; `rw_age_s`: its age on the lab's monotonic clock. `reachable`:
the latest TCP connect from the lab to its data port: `true` connected, `false` only when
the connection attempt was refused, `null` when it was not probed yet, when it failed
otherwise (a timeout, a DNS failure, an unreachable network; such a failure says nothing
about the port), or when the probe is older than the `bookie ports` source's `stale_after`
on the lab's monotonic clock, or when the port source's latest read failed (the probe kept
from before is then not current). A refusal is an outcome only: whether anything listens is not
established (an iptables REJECT refuses too). `reachable_err`: the probe's reason when
`reachable` is `null` (its error, its age, "not probed yet", or that the latest port read
failed and this probe is the one kept). `port_read_at`: the
probe's wall completion; `port_age_s`: its monotonic age. `port_err`: the port source's own
read error only, `null` when its latest read succeeded. A frame's facts are built from the
registry and port generations that frame captured. The page checks each fact against its
own error and its own source's age limit; an errored or stale fact is shown as unknown,
with its last value as history. It says "the connection attempt was refused" only for
`false`.

**Ownership fields** (each bundle, and each partition through its bundle). Two observations
are combined: what every registered broker reports owning when asked itself
(`ownedNamespaces`, the **claim**, from that broker's local cache), and which session holds
the bundle's ownership lock in the ZooKeeper leader's `dump` (the **lock**). After a broker
loses its ZooKeeper session its locks are deleted while its cache can still list them, so
the two can disagree (see [findings](findings.md)). Neither says whether a broker is
serving the bundle.

| key | type | meaning |
|---|---|---|
| `state` | string | see below |
| `owner` | string \| null | the single claimant of an `owned` bundle, the last owner of a `silent` one; else null |
| `last_owner` | string \| null | the last broker seen claiming it |
| `holders` | [string] | the answering brokers that claim it (sorted; `[]` unless `owned`, `conflict` or `unlocked`) |
| `claim_read_at` | t \| null | when the owner's `ownedNamespaces` reply was read (owned and unlocked only) |
| `claim_err` | string \| null | partitions only ([C26](#c26-ownership-evidence)): `null` when the latest claim read of the claimant (the owner, or an unlocked bundle's claimant) succeeded, else why there is no clean claim |
| `lock_err` | string \| null | partitions only ([C26](#c26-ownership-evidence)): why the lock is not known (no dump read, the latest dump read failed, the dump too old or from the future, no bundle state), `null` only when it is known. A failed latest read is kept here even when the dump kept from before is young |
| `lock_known` | bool | the latest read of the leader's dump succeeded and that dump is at most 6 s old by the lab's monotonic clock (not from the future); the other lock fields are null when false |
| `lock_last` | object \| null | the last dump that was read, as history with its own time, current or not: `{listed, owner, owner_id, read_at}`; null when no dump was ever read. It never decides the state |
| `lock_listed` | bool \| null | the dump lists a lock znode for the bundle |
| `lock_owner` | string \| null | the broker whose registration is held by the lock's session; null when no lock is listed or its session holds no broker registration |
| `lock_owner_id` | string \| null | the same, as its id |
| `lock_read_at` | t \| null | when that dump was read |
| `claimed_by` | string | `unlocked` only: the claimant |
| `claim_lock_gap_s` | number \| null | `unlocked` only: claim read time minus lock read time (monotonic), how far apart the two observations are |
| `claim_read_age_s`, `lock_read_age_s` | number \| null | frames and the lab's reading only ([C51](#c51-reading-ages)): the lab-monotonic ages at the capture of the claim and lock reads, from their twins `claim_read_mono` and `lock_read_mono` (kept with the lock fields, so a failed pass nulls them too); null when not known |

States:

- `owned`: exactly one answering broker claims it; `owner` is that broker. With
  `lock_known`, the lock is its session's (otherwise it would be `unlocked`); without, the
  lock was not compared.
- `unlocked`: exactly one answering broker claims it, and a dump at most 6 s old shows the
  bundle's lock not held by that broker's session (no lock, or another session's).
  `owner` is null, `claimed_by` the claimant.
- `conflict`: more than one answering broker claims it; every one is in `holders`, `owner`
  is null, and nothing may conclude a single owner.
- `silent`: its last observed owner is still registered but its ownership read failed;
  `owner` is that broker. It was last seen there; whether it still holds the bundle, or
  holds it alone, is not readable.
- `unowned`: every registered broker answered and none claims it; `owner` null.
- `unknown`: could not ask (broker list unreadable, or a silent broker might hold it);
  `owner` null.

The page judges each state again at render time, with one check for every ownership
statement it makes (text, chip position, ring colour, counts, legends): a state is current
only while the admin source is not stale, `ownership_read_at` is within the admin source's
`stale_after`, (owned, unlocked) `claim_read_at` is no older than 6 s, and (owned, unlocked) the lock
is `lock_known` with `lock_read_at` no older than 6 s, and, for a partition, its mapping to
its bundle is current: no `bundle_err` and `bundle_read_at` within the admin source's
`stale_after`. Otherwise the page shows it as history ("ownership NOT current", why, and the
last reading) and draws the partition in the pen; with the mapping not current, the owner is
unknown now and the ring's mark for the partition is dimmed.

Events: a bundle turning `unlocked` logs both dated observations and the gap between them
("Whether either broker is serving it is not measured"). "Agree again" is logged only when
it turns `owned` with `lock_known`; otherwise the event says what is known now (why the
lock is not known, from `lock_err`, or the new state and the lock holder), never that the
disagreement was resolved.

### Partition

| key | type | meaning |
|---|---|---|
| `n` | int | partition number |
| `bundle` | string \| null | its bundle range, from the last successful lookup |
| `bundle_lookup_at` | t \| null | when that lookup completed |
| `bundle_read_at` | t \| null | the mapping's evidence time: with no `bundle_err`, the later of the lookup and this pass's bundle-ranges read (a partition's hash never changes, so a range still listed still holds it); with an error, the lookup's time |
| `bundle_err` | string \| null | why the mapping is not current evidence: the latest lookup of this partition failed, it was never looked up, this pass could not read the namespace's bundles, or the bundle is no longer one of them. Then `state` is `unknown`, `owner` null and the lock fields null; `last_owner` keeps the last owner, for display only ([C19](#c19-partition-to-bundle-mapping-provenance)) |
| `ownership_read_at` | t | when this pass's ownership states were complete (every broker's answer or failure in) |
| `state`, `owner`, `last_owner`, `holders`, `claim_read_at`, `claim_err`, `lock_known`, `lock_listed`, `lock_owner`, `lock_owner_id`, `lock_read_at`, `lock_err`, `lock_last`, `claimed_by`, `claim_lock_gap_s` | | its bundle's [ownership fields](#cluster); with no known bundle `state` is `unknown` and the lock fields are null |
| `rate_in`, `rate_out` | number \| null | msgs/s from the owner's `/metrics` this tick |
| `publishers`, `consumers` | int \| null | counts from the owner's `/metrics` this tick |
| `unacked` | int \| null | the `lab` subscription's unacked messages (`/metrics`) |
| `blocked` | bool \| null | the subscription blocked on unacked messages (`/metrics`) |
| `backlog` | int \| null | the `lab` subscription's backlog (`pulsar_subscription_back_log`); when not read this tick, the last reading, with its `stats_read_at` |
| `backlog_precise` | bool \| null | the precision of the broker this pass's backlog came from (`backlog_precision`); `null` when the backlog was not read this pass or that broker's setting is unknown |
| `stats_read_at` | t \| null | when the backlog was last read from the owner |
| `stats_from` | string \| null | the broker this tick's stats came from |
| `stats_error` | string \| null | why stats were not read this tick (not owned, not in the owner's `/metrics`, a missing metric, an invalid field, ...) |
| `fresh` | bool | every required metric was in the owner's `/metrics` this tick, and no field was invalid |
| `subs` | [Sub] \| null | consumers on the `lab` subscription from the owner's broker-stats snapshot; the last one read (null: never read) |
| `subs_read_at` | t \| null | when that snapshot was read |
| `subs_generated_after` | t \| null | the snapshot was rebuilt after this time (null until a change between two reads is seen) |
| `subs_error` | string \| null | why it was not read this tick |
| `active` | null | always null: Failover's active consumer is only in topic stats |
| `ledger` | int \| null | the newest ledger placed in this partition, from ledger metadata |
| `ledger_state` | string \| null | its metadata state: `OPEN`, `IN_RECOVERY`, `CLOSED` |
| `ensemble` | [string] \| null | its latest ensemble, bookie names in ensemble order |
| `ensemble_changes` | int \| null | ensemble changes within that ledger |
| `ledger_read_started` | t \| null | when the read of that ledger's metadata began |
| `ledger_read_at` | t \| null | when that read completed (an observation spanning `ledger_read_started` to `ledger_read_at`) |
| `ledger_error` | string \| null | why it is not current: `"no ledger metadata read yet"`, a re-read that failed, doubt that it is the newest (a newer listed ledger could not be placed), or that the ledger metadata source's latest read failed and this is the reading kept from before |
| `current_ledger` | int \| null | the newest ledger when it is known to be the newest and its metadata says `OPEN` |
| `current_ledger_why` | string \| null | why `current_ledger` is null: the newest is explicitly `CLOSED` or `IN_RECOVERY`, its metadata is unreadable, its latest re-read failed (`"metadata of ledger N not re-read: <error>"`), a newer listed ledger could not be placed, or no ledger names this partition |
| `quorum` | object \| null | `{ledger, E, Qw, Qa, read_at, error}` of this partition's newest ledger, from that ledger's own metadata read; `error` is its read error or the doubt that it is the newest; null when not read. From round 16 frames add `read_age_s`, its lab-monotonic age at the capture, from the twin `read_mono` ([C54](#c54-registration-ledger-catalog-and-client-log-ages)) |
| `stats_read_age_s`, `subs_read_age_s`, `ownership_read_age_s`, `claim_read_age_s`, `lock_read_age_s`, `bundle_lookup_age_s`, `bundle_read_age_s`, `ledger_read_age_s` | number \| null | frames and the lab's reading only ([C51](#c51-reading-ages)): the age, on the lab's monotonic clock at the capture, of the read the stamp of the same name (`_at`) dates; null when that read's monotonic time is not known (`lock_read_age_s` is null unless `lock_known`) |

The lab keeps each of those reads' monotonic twin (`stats_read_mono`, `subs_read_mono`,
`ownership_read_mono`, `claim_read_mono`, `lock_read_mono`, `bundle_lookup_mono`,
`bundle_read_mono`, `ledger_read_mono`), carried forward with a kept reading so its age
stays its own. A partition's `quorum.read_at` is aged by `quorum.read_age_s` (round 16).
`ledger_read_mono` is taken in the worker that read the metadata, when the server's answer
returns, beside its wall twin, so a read collected late from the pool keeps its own age.

When the latest re-read of the newest ledger fails, `current_ledger` is null while the
partition keeps `ledger`, `ledger_state`, `ensemble`, `ledger_error` and `ledger_read_at` from
the last good read: that is history, as of `ledger_read_at`, not the open ledger now.

`Sub`: `{"name": "consumer-1", "permits": int|null, "unacked": int|null,
"blocked": bool|null, "ranges": null, "draining": null, "error": null|"..."}`. A field of the
wrong type in the snapshot is null, and `error` says which. `ranges` and `draining` are always
null (see [Not read, and why](#not-read-and-why)). The broker rebuilds the snapshot on its
own timer, `statsUpdateFrequencyInSecs` (5 s in compose). That is a schedule, not a bound
the lab verifies: a list's age is bounded only by `subs_generated_after`, once its content
was seen to change, and is unknown before.

A `/metrics` field is invalid when any of its samples is non-finite, two samples disagree
(identical duplicates are fine), a count (`publishers`, `backlog`, `consumers`, `unacked`)
is not a non-negative integer, `blocked` is not 0 or 1, or a rate is negative. An invalid
field is null, never 0 or truncated. Any invalid field, an optional one included, makes the
partition not `fresh`, with the reason in `stats_error`, and keeps its backlog out of the
total and out of the drain's admission. The parsed metrics list each reason as
`invalid_why` (field name: why).

The backlog is the broker's `msgBacklog` for the subscription. With
`exposePreciseBacklogInPrometheus=true` (set in compose) the broker counts it exactly at each
scrape; with the default `false` it is an estimate. Each partition's `backlog_precise`, the
cluster's `backlog_precise` and each series point's say which, and the page marks a backlog
"~" and qualifies it ("an estimate", or "precision unknown") whenever it is not `true`. The
drain reads each broker's setting again itself (see [Recon](#recon)).

### Zk

Before the first read: `{}`. Then:

```json
{"up": true|false|null, "quorum": true|false|null, "members": [ZkMember], "serving": 3,
 "down_since": t|null, "unknown_since": t|null, "leader": "zk1"|null,
 "members_read_from": t|null, "members_read_to": t|null,
 "znodes": int|null, "sessions": int|null, "latency_ms": float|null, "outstanding": int|null,
 "leader_stats_read_at": t|null, "stats_error": null | "<missing metrics, or no leader>",
 "regs": {"broker-1": {"id": "<host:port>", "expire": t|null, "expire_error": null|"...", "sid": "0x...",
                       "connected": true|false|null, "connected_by": "zk1"|null, "connected_at": t|null,
                       "conns_from": t|null, "conns_to": t|null, "bundles": ["0x..._0x..."],
                       "connected_age_s": s|null, "conns_from_age_s": s|null, "conns_to_age_s": s|null}},
 "regs_at": t|null, "conns_read_at": t|null, "conns_started_at": t|null, "conns_from": t|null,
 "conns_to": t|null, "conns_member": ["zk1", ...], "conns_err": null|"...", "registry": ZkRegistry,
 "conns_started_age_s": s|null, "conns_from_age_s": s|null, "conns_to_age_s": s|null}
```

`quorum` (and its alias `up`) is three-valued: `true` when a member answered as leader or
standalone; `false` when so many members are not serving that the rest cannot form a
majority, counting a member as not serving when it said so, or when the lab cannot reach it
and Docker read back that its process is stopped (`process_down`); `null` when these reads
do not establish it (members the lab cannot reach may be serving: a failed connection from
the lab never establishes a lost quorum). `serving`: members that said they serve.
`down_since`/`unknown_since`: since when the quorum has been `false`/`null`, dated from
the completion of the reads that first established it (the last member read of that pass),
never from before them. `members_read_from` and `members_read_to`: the span of this pass's
member reads, from the start of the first to the completion of the last (wall clock; the
lab keeps the monotonic twins `members_read_from_mono` and `members_read_to_mono`, and the
frame's view adds `members_read_age_s`). `znodes`,
`sessions`, `latency_ms`, `outstanding`: from the leader's `mntr`; `null` when there is no
leader or the metric is absent or invalid (a count that is not a non-negative integer, a
negative or non-finite latency, or conflicting duplicates of one key); `stats_error` names
the missing and the invalid ones. `leader_stats_read_at`: when that
`mntr` completed (`null` with no leader); the frame's view adds `leader_stats_read_age_s`
([C51](#c51-reading-ages)). `regs`: broker and bookie
registrations from the leader's `dump`, by name (the last good ones when `dump` fails):
the raw registration `id`, the session's recorded expiry (the server's clock; `null` with
`expire_error` when the printed time zone is ambiguous), its id, whether it has a live
connection, and the bundle ownership znodes it holds. `regs_at`: when `dump` was last read
successfully (its completion).

Connection state ([C25](#c25-zookeeper-connection-state)) comes from `cons` on every serving
member, read one after another after the dump, so it has its own times, never the dump's:
`conns_read_at` (the wall completion of the earliest successful `cons` read; `null` when
none succeeded), `conns_started_at` (the start of the first), `conns_from` and `conns_to`
(the start of the earliest successful `cons` read and the completion of the latest: the span
the lists were read over, [C34](#c34-connection-absence-over-a-span); `null` when none
succeeded), `conns_member` (the members whose `cons` was read, in order) and `conns_err` (why the state is incomplete: a member's
list was not read, for any reason: its `cons` failed, it could not be asked, or it said it
is not serving, which is an answer about serving, not a connection list; `null` when every
member's list was read). The frame's view, and its `registry`, add `conns_read_age_s` (the
age of `conns_read_at`, from the lab's monotonic twin `conns_read_mono`; C51). From round
16 ([C54](#c54-registration-ledger-catalog-and-client-log-ages)) the view and the registry
also add `conns_started_age_s`, `conns_from_age_s` and `conns_to_age_s`, and each
registration (in `regs` and in the registry's lists) `connected_age_s`, `conns_from_age_s`
and `conns_to_age_s`: lab-monotonic ages at the capture, from the internal twins
`conns_started_mono`, `conns_from_mono`, `conns_to_mono` and `connected_mono`; null when
not known. For `connected: false`, `connected_mono` is the earliest list's completion
(`conns_read_mono`); for `connected: null` it is null. `connected` is `true` when a member listed the session, with
`connected_by` (that member) and `connected_at` (that member's own read's completion, so
each registration keeps its own time); `false` only when every member's list was read and
none listed it (`connected_at` is then `conns_read_at`); otherwise `null`. Each
registration also carries the span, `conns_from` and `conns_to`. `false` means only "not
listed in the connection lists read over that span": the lists are read one after another,
so a session that moves from a member not read yet to one already read is in none of them
while connected throughout. It does not establish a disconnection. The fields kept with the
last good dump keep the connection reads made with it.

The page dates a `true` by the registration's own `connected_at` and `connected_by`, aged
by `connected_age_s` ([C45](#c45-one-age-and-freshness-rule-on-the-page)). Once a
registration carries any of its three ages, or its view any of the span's, a missing one is
unknown, never a wall difference; only a registration from an older lab, with none of
them, is aged by the wall difference. A
`false` reads "not listed in the connection lists read over [from–to]; whether it is
connected now is not established", never "disconnected"; it is recent only while
`conns_from` is within the source's limit and `conns_err` is `null`. When that evidence is
not current it says "connection unknown now; last observed connected (…)" or "connection
unknown now; last read: not listed …", never "connected".

A `dump` is accepted only when its sessions and ephemerals sections list exactly as many
entries as they state, its connections section lists no more than it states and at least
one (the observer's own), and the leader's `zk_ephemerals_count` was the same before and
after the read and equals the number of ephemeral paths listed (otherwise the error says
"changed while it was read" or "cut or incomplete"); headings without their bodies, a cut
listing or a whitelist denial is an error, never "no sessions". The connections section
has been seen to list fewer lines than its header states; why is not established (the
header's count and the listing are not one atomic census). That listing and the `cons`
reads are distinct evidence paths. The dump's listing is only checked (more lines than
stated, or none stated, is an error); it never sets `connected`. Every `connected` in
`regs` and the registry comes from the `cons` reads above, so a short dump listing leaves
nothing unknown that complete `cons` reads establish.

A registration is reported gone only when a later successful `dump` no longer lists its raw
id and it was last seen with `connected: false`. The event says it was last seen not listed
in the connection lists read between `conns_from` and `conns_to`, that this does not
establish it was disconnected, and that whether the session itself ended is not observed. A recorded
expiry time passing is not itself an observation of expiry. An ephemeral node cannot outlive its session; it can be deleted earlier.

### Internals

```json
{"ledgers": [LedgerDetail] | null, "zk_registry": ZkRegistry | null, "zk_members": [ZkMember] | null,
 "bookies": [BookieNode] | null, "disk_scope": "<what a bookie's disk numbers measure>"}
```

`null`: the source has not produced a reading yet. In a frame each field comes from the
generation that frame captured ([C11](#c11-atomic-generations)): `ledgers` from the ledger
metadata generation, `zk_registry` and `zk_members` from the zookeeper one, `bookies` from
the bookie nodes one. On lite frames `ledgers` is `null` and `ledgers_dropped: true` is added.

`LedgerDetail`, per partition, from BookKeeper's ledger metadata (a bookie's HTTP API: the
ledger list, then each ledger's metadata, grouped by the managed ledger its custom
metadata names):

```json
{"n": 0, "state": null, "lac": null, "entries_added": null, "entries": null, "size": null,
 "current_ledger": 15610 | null, "current_ledger_why": null | "...", "current_ledger_read_at": t | null,
 "ledger_count": 12 | null, "ledgers_seen": 12, "unresolved": 0,
 "ledgers": [{"id": 15610, "state": "OPEN"|"IN_RECOVERY"|"CLOSED"|null, "open": true|false|null,
              "entries": int|null, "size": bytes|null, "E": 2, "Qw": 2, "Qa": 2,
              "segments": [{"first_entry": 0, "bookies": ["bookie-1", "bookie-2"],
                            "bookie_ids": ["<host:port>", "<host:port>"]}] | null,
              "read_started": t | null, "read_at": t, "error": null | "...", "reread_error": null | "..."}],
 "cursors": [{"name": "lab", "ledger": 15612, "ledger_state": "OPEN"|...,
              "read_position": null, "mark_delete_position": null, "acked_ahead": null,
              "acked_ahead_ranges": null, "acked_ahead_error": null, "non_contiguous_ranges": null,
              "messages_consumed": null, "state": null, "active": null, "read_at": t, "error": null}],
 "unread": "<what is not read, and why>", "read_at": t, "error": null | "..."}
```

The catalog is incremental. Every pass (every 3 s) lists the ledger ids (one call),
forgets deleted ones, and reads metadata only for ledgers not classified yet (newest first)
and for this topic's ledgers not yet `CLOSED` (a closed ledger's metadata no longer
changes; what another component's ledger is never changes): at most 400 reads a pass, and
only the newest 50,000 ledgers are kept. A ledger is placed by its custom metadata: a data
or cursor ledger of the managed ledger it names, another component's (it names none), or
**unresolved**: not read yet (the per-pass budget), past the catalog's retention, its read
failed, or its metadata names nothing that places it (a missing or malformed tag). Any
unresolved ledger could belong to any partition, so it makes every partition's membership
incomplete.

A ledger's `read_started` and `read_at` are when its metadata read began and completed.
Both completion clocks, wall and monotonic (`read_mono`), are taken in the worker that ran
the read, when the server's answer returns, never when the pass collects it.
When a re-read fails, the ledger keeps what was last read, `reread_error` says why, and
`error` reads "metadata not re-read: <why>": it is history as of `read_at`, never the
ledger's state now.

`internals.ledger_coverage` summarizes the catalog for the page: listed, unresolved and
why (`unread`, `unclassified`, `pending`, `beyond_retention`), `listed_at`,
`read_this_pass`, `reads_per_pass`, `oldest_unresolved_s` (how long the oldest unresolved
ledger has waited), and `queues.{discovery, refresh, retry}`, each `{queued, read_this_pass,
waiting, oldest_wait_s}`.

`ledgers`: the newest 4 data ledgers placed here, oldest first. `entries` and `size` are set
only for a `CLOSED` ledger; `open` only for `OPEN` (true) and `CLOSED` (false). `segments`:
each ensemble with the first entry it took, bookies in ensemble order (`bookie_ids` raw). A
ledger whose metadata did not parse has `state`, `segments` and the rest `null` with
`error`; one whose re-read failed keeps its last metadata with `error: "metadata not
re-read: ..."`. The newest ledger is the highest placed id, and it is known to be the
newest only when no unresolved id is higher. `current_ledger`: the newest when known and
`OPEN`, else null with `current_ledger_why`; `current_ledger_read_at`: when the newest was
read (null when it may not be the newest). `ledger_count`: data ledgers BookKeeper still
lists for it (this includes trimmed ledgers not deleted yet), `null` while any ledger is
unresolved; `ledgers_seen`: the ones placed here; `unresolved`: how many listed ledgers
could not be placed. `cursors`: the cursor ledgers found, by cursor name; positions are not
read. `read_at`: when the ledger list was read. `error` at the partition level: how many
listed ledgers could not be placed and why (unreadable, metadata that names no owner, not
read yet, beyond the catalog's retention), so ledger counts are incomplete. The fields that
are always null are listed under [Not read, and why](#not-read-and-why).

From round 16 ([C54](#c54-registration-ledger-catalog-and-client-log-ages)) frames age
the catalog on the lab's monotonic clock at the capture, each reading from its own
completion: a partition's `read_age_s` (its listing, `read_at`) and
`current_ledger_read_age_s`, each `ledgers[]` and `cursors[]` entry's `read_age_s`, and
`ledger_coverage.listed_age_s`. Each is null when its monotonic time is not known. The
internal twins are `read_mono`, `current_ledger_read_mono` and `listed_mono`.

From round 17 a failed listing is reported. When no bookie lists the ledgers and an earlier
catalog exists, the lab keeps that catalog and marks it with the failure. Its coverage gets
`listing_error`, `listing_failed_at` and `listing_failed_mono`, and frames add
`listing_failed_age_s`. Each partition's detail gets `listing_error`. The last good
listing's own times (`listed_at`, `read_at` and their ages) stay, so the catalog shows its
real age. After a successful listing these fields are null. With no earlier catalog the
read fails as before. Frames also add `source_error` to `ledger_coverage` and to each
`ledgers[]` detail entry: the ledger metadata source's error, or null.

The page treats the list (`read_at`, aged by `read_age_s`) as the partition's membership: an exact count, "no open
ledger" (`none`) and "no cursor ledger found" need it complete (no `error`, `unresolved` 0)
and current (`read_at` within the ledger metadata source's `stale_after`). A current list
that is incomplete gives "at least N". A list that is not current gives "N at the last
listing; current count unknown", never a lower bound, since BookKeeper deletes ledgers; the
same holds for "+N older ledgers" and the catalog's line. A CLOSED ledger's metadata never
goes back to OPEN, so its own age does not matter; an old list cannot rule out a newer
ledger, so it makes the open ledger unknown.
From round 17 a failed latest listing (`listing_error` or `source_error` on the detail or
the coverage, else the frame's ledger metadata source error) makes the list neither
complete nor current, whatever its age. So the open ledger, a current count and "No cursor
ledger found in the metadata" need a current, complete listing whose latest attempt did not
fail. A fresh OPEN entry alone reads "not established now: ledger N is OPEN in its metadata
(…), but whether a newer ledger exists is not known (…)". The catalog line says the latest
listing failed. The map's newest-ledger ensemble and its "Open ledger N" tooltip follow the
same rule, per partition; a frame without that partition's detail cannot establish it.
An OPEN ledger whose metadata is not current (an `error`, or `read_at` too old) is drawn
without its open styling, as "OPEN as last read, not current".

`ZkRegistry`: from the last good `dump` on the leader.

```json
{"brokers": [{"path": "/loadbalance/brokers/<id>", "session": "0x...", "expire": t|null,
              "id": "<host:port>", "name": "broker-1", "connected": bool|null}],
 "bookies": [...same], "bookies_readonly": [...same],
 "bundles": [{"path", "session", "expire", "range": "0x..._0x...", "owner": "broker-1"|null,
              "owner_id": "<host:port>"|null, "connected"}],
 "from": "zk1", "read_at": t|null, "read_mono": number, "error": null | "...",
 "connected_error": null | "cons: ...", "conns_read_at": t|null, "conns_started_at": t|null,
 "conns_from": t|null, "conns_to": t|null, "conns_member": [string], "conns_err": null|"..."}
```

Each list is `null` when no dump was ever read. `owner`/`owner_id`: the broker whose
registration is held by the same session; `null` if none is listed. Every entry also
carries `connected_by`, `connected_at`, `conns_from` and `conns_to`, and in frames their
ages (`connected_age_s`, `conns_from_age_s`, `conns_to_age_s`), as in `regs` above; the
registry adds the span's `conns_started_age_s`, `conns_from_age_s` and `conns_to_age_s`.
`read_mono` is the lab's
monotonic clock at the read (only for ages inside the lab). `connected_error` (the same as
`conns_err`) set: some member's list was not read (see [Zk](#zk)), so `connected: null`
where unknown. The page dates connection state by each entry's `connected_at` (aged by
`connected_age_s`) and `connected_by` (connected) or `conns_read_at` (absent), never by
`read_at`.

`ZkMember`:

```json
{"name": "zk1", "reachable": true|false, "serving": true|false|null,
 "state": "leader"|"follower"|"observer"|"standalone"|"not serving"|"unreachable"|"unreadable",
 "role": "leader"|null, "zxid": "0x100000002"|null, "epoch": int|null, "counter": int|null,
 "connections": int|null, "ephemerals": int|null, "znodes": int|null, "read_at": t|null,
 "mntr_read_at": t|null, "srvr_read_at": t|null, "stats_read_at": t|null,
 "ephemerals_read_at": t|null, "error": null|"...",
 "read_age_s": float|null, "mntr_read_age_s": float|null, "srvr_read_age_s": float|null,
 "stats_read_age_s": float|null, "ephemerals_read_age_s": float|null,
 "inconsistent": null | {"mntr": "<role mntr said>", "mntr_read_at": t, "srvr": "<role>"|"not serving",
                         "srvr_read_at": t},
 "process_down": null | {"fault": "zk1", "instance": "<ops fault instance>" | null, "kind": "stop"|"kill",
                         "read_back_at": t, "age_s": 4.2, "age_from": "monotonic"|"wall", "max_age_s": 25,
                         "read_back_mono_age_s": 4.2 | null, "current": bool}}
```

`reachable`: the lab could connect to it. `serving`: the member's own answer; `null` when it
could not be asked (`unreachable`) or its reply was not valid (`unreadable`: a whitelist
denial, a truncated reply, or a role it does not know). `not serving`: it answered that it
is not serving requests.

Each member is asked `mntr`, then `srvr`, and the later reply is the answer. When `srvr`
says the member is not serving after `mntr` said it serves, the member is `not serving`;
when `srvr` names another role, the member takes that role; when that role is one the lab
does not know, the member is `unreadable` with `serving: null`. In each of these cases
`inconsistent` names both replies with their times; otherwise it is `null`. `read_at`: the
completion of the reply the member's serving comes from (`srvr` when it answered with a
role the lab knows or with "not serving", else `mntr`), so a serving answer is never dated by
another read. The page dates the serving answer only by this `read_at` (never by the
ZooKeeper pass's time, even when the member's latest read failed, whose `error` it shows). `mntr_read_at` and
`srvr_read_at`: each command's own latest reply, a not-serving one included.
`stats_read_at`: when the kept numbers `srvr` gave were read (role, zxid, epoch, counter,
connections, znodes). `ephemerals` comes from the earlier `mntr` and is dated by its own
`ephemerals_read_at` (that `mntr`'s completion), never by `srvr`. Failed reads keep the last
good values with their times. `ephemerals` is a non-negative integer or `null`, never a
truncated value. Each of the five wall stamps has a lab-monotonic age beside it, named
like it with `_age_s` ([C51](#c51-reading-ages)): its age at the frame's capture, null when
not known.

In the page's member table each cell is dated by the read that gave it: role, zxid,
connections and znodes by `stats_read_at`, ephemerals by `ephemerals_read_at`. A cell that is
not current is greyed, with its own age beside it, whatever the serving answer's age. The
"Answer read" column is dated by the serving answer's `read_at` and carries that answer's
`error`.

`process_down`: set only for a member whose `serving` is `null`, from the ops helper's
active `stop` or `kill` fault on it, when Docker read back its process stopped (at
injection, or its latest periodic check, which must say `ok: true`; a check that failed or
could not read makes it unknown) at most 25 s ago. That age is the helper's own monotonic
age of the read-back (the periodic check's `check.age_s`; before a check, the `age_s` of the
injection read-back's entry in `checks`) plus how long ago the lab received the list (the
lab's monotonic clock), with `age_from: "monotonic"`. The wall rule applies only to a
helper that predates the field: a check with no `age_s` key, or a fault with no `checks`
list. Then the age is the helper's read-back time against the list's own `read_at` (both
the helper's wall clock) plus that, with `age_from: "wall"`, and a read-back stamped after
the list is not evidence. An age the helper gives as null, negative or not a number is not
evidence, and neither is a `checks` list without the injection read-back's entry: such an
age is never rebuilt from wall stamps. A fault that carries the helper's `effective` is
evidence only when `effective.ok` is true: null (for example "not read back since ops
started", after a restart drops the monotonic stamps) or false is not evidence. With a monotonic age the wall times are for display only: a wall
step on the helper can neither admit an old read-back nor refuse a young one.
`read_back_at` is the wall time of the read-back used (the check's `at` when a check
exists, else `verified_at`). Only a fault list that is fresh is used. `read_back_mono_age_s`: the read-back's
age on the lab's monotonic clock, recomputed for every frame (`null` when not known);
`current`: whether that is within `max_age_s`. A consumer showing an older frame ages it by
the time since that frame; without `read_back_mono_age_s` the age is unknown.

`BookieNode`:

```json
{"id": "<host:port>", "name": "bookie-1",
 "state": {"mode": "RW"|"RO"|null, "running": bool|null, "shutting_down": bool|null, "read_at", "error"},
 "adds": {"total": int|null, "per_s": number|null, "window_s": number|null, "process_start": t|null,
          "read_at", "error"},
 "disk": {"free_bytes": int|null, "total_bytes": int|null, "read_at", "error"}}
```

`state` needs a boolean `readOnly` (otherwise an error, not a mode); `disk` needs
non-negative integers. `adds.per_s`: between this and the previous reading over `window_s`
seconds (a monotonic interval); `null` on the first reading, when either reading lacks
`process_start`, when `process_start` changed (a restart can pass the old total before the
next read), when the counter went back, or when a value is not finite.

### Sources

`{"<name>": {"age": seconds|null, "stale": bool, "read_at": t|null, "read_started": t|null,
"generation": int, "every": seconds, "stale_after": seconds, "err": "" | "<last error>",
"what": "<what it reads>"}}`. `age`: since the last good read (monotonic); `null` and
`stale: true` if never read. `read_at`: the wall time that last good read completed (`null`
if never read); `read_started`: when it began. `generation`: the number of the source's
current generation (see [C11](#c11-atomic-generations)); a consumer places the reading by
it and ages it from there, never by restamping it with the time of the frame that carried it. Names (every / stale after, seconds):
`zookeeper` (1/3), `admin` (1/4), `bookie ports` (1/3), `bookie registry` (2/6),
`ledger metadata` (3/10), `bookie nodes` (5/15), `versions` (10/40), and `faults` (1/4, only
with an ops helper). A source can be fresh while one of its sub-readings is old: see
`cluster.readings`, and each partition's `*_read_at` and `*_error`.

### Client

```json
{"name": "producer-1", "role": "producer"|"consumer",
 "connected": true|false|null, "conn_read_at": t|null, "conn_err": null|"...",
 "status": "starting"|"running"|"create failed: ..."|"crashed: ...",
 "alive": bool, "ended": bool, "crashed": null|"...", "stopping": bool,
 "close": null | {"ok": bool, "error": null|"...", "at": t}, "unclosed": 0, "fenced": null|bool,
 "reconnects": int, "down_secs": number, "inflight": int,
 "sent": int, "acked": int, "errors": int, "recv": int, "dups": int,
 "ooo": int, "reordered": int, "dup_reordered": int, "redelivered": int, "unclassified": int,
 "last_error": "", "parts_seen": [0, 1], "assigned": [0, 2] | null, "assigned_error": "" | "..." | null,
 "assigned_generated_after": t | null,
 "flow": {"0": 12.5}}
```

`connected`: the client library's `is_connected()`, sampled once a second; `null` before
the first read, while there is no producer or consumer yet, when the read failed
(`conn_err` says why), or when the app ended but closing its client failed (the handle
survives, so whether it is connected is not known). `false` after the app ended only when
every client it created was closed. `conn_read_at`: the last successful read.

Lifecycle, each on its own: `alive`: the app's thread runs; `ended`: its run loop finished;
`crashed`: the error that stopped it; `stopping`: it was asked to stop; `close`: the last
client close and its outcome (`null`: not tried yet); `unclosed`: clients whose close failed,
kept and retried every 10 s (while 2 are unclosed the app creates no new client, and its
status says it is waiting for them); `fenced`: once stopped, whether it can no longer count or
acknowledge (`null` while it runs).

Counters are since the epoch began. `errors`: failed sends (producers) or receive and
acknowledge errors (consumers). `ooo`: every delivery after a later message of its
conversation, `= reordered + dup_reordered` (first deliveries and repeated ones, as in
[Delivery](#delivery)). `unclassified`: deliveries this consumer received that the anomaly
classifier did not check ([C31](#c31-classification-coverage)); while it is above 0, `dups`,
`ooo`, `reordered` and `dup_reordered` are lower bounds, and the page shows them as "≥N"
with why. `down_secs`: how long it has been seen disconnected, 0 otherwise.
`assigned`: consumers only; the partitions whose broker-stats snapshot lists it on the
`lab` subscription, only when the partition inventory is known (`cluster.inventory`), every
partition's snapshot was read within 4 s, every consumer listed in them has a non-empty text
name (one that does not could be any client), and not for Failover (null otherwise).
`assigned_error`: why `assigned` is null, `""` when it is known; `null` for producers. It is sent
only if readable when the frame was produced; a consumer shows it as current only while
that frame is (the page applies its own freshness at render time); `assigned_generated_after`: the oldest of those snapshots'
`subs_generated_after`. `flow`: msgs/s per partition over the last tick.

### SeriesPoint

One per second, at most 300 kept.

| key | unit | meaning |
|---|---|---|
| `t`, `dt` | s | the measurement time, and the seconds the interval lasted (monotonic, not rounded): the point counts the interval that ends at `t` |
| `inc`, `seq` | string, int | the delivery cursor ([C35](#c35-delivery-cursors)): the lab process's incarnation, and a number that rises by one per tick, shared with the tick's frame. Follow the series by these, never by `t` |
| `t_from`, `t_to` | t | the measured interval on the wall clock: the previous measurement and this one; `t` equals `t_to` |
| `clock_step_s` | s | `(t_to − t_from) − dt`: wall elapsed minus monotonic elapsed over the interval, about 0 unless the wall clock stepped ([C33](#c33-interval-endpoints-and-clock-steps)) |
| `published_at` | t | when the point was appended, after the measurement; it can be later than `t` (labelling bookies can wait on DNS) |
| `counts` | object | `{"acked": int, ..., "unclassified": int}`: the exact integer delta of each counter below over this interval ([C13](#c13-integer-counter-deltas)), plus `unclassified` (a count with no rate, [C31](#c31-classification-coverage)); every value null with `gap` |
| `anomalies_lower_bound` | bool \| null | `counts.unclassified > 0`: the anomaly counts and rates (`dups`, `ooo`, `reordered`, `dup_reordered`) are lower bounds; null with `gap` |
| `acked`, `errors` | /s \| null | publish acks, failed sends |
| `recv`, `recv_errors`, `dups`, `redelivered` | /s \| null | deliveries (those whose payload could not be read included), receive errors, duplicates, redeliveries |
| `ooo`, `reordered`, `dup_reordered` | /s \| null | deliveries after a later message of their conversation: all (`ooo`), first deliveries (`reordered`), repeated deliveries (`dup_reordered`); `ooo = reordered + dup_reordered` |
| `gap` | string | only when a counter went backwards: then every rate above and every count is null and the baseline restarts |
| `pub_p50`, `pub_p99` | ms \| null | publish latency of the sends acked in that second; null if none |
| `e2e_p99` | ms \| null | send to receive, on the monotonic clock, for messages this lab process sent |
| `inflight` | count | producer sends pending |
| `backlog` | count \| null | the subscription backlog over all partitions; null unless the admin source is fresh, the partition inventory is known and complete, and every partition's backlog was read from its owner within 4 s (the lab's monotonic clock) |
| `backlog_precise` | bool \| null | the admin generation's `backlog_precise` when `backlog` is known, else null |
| `backlog_from`, `backlog_to` | t \| null | [C28](#c28-backlog-observation-provenance): the oldest and newest `stats_read_at` (wall) of the partitions the backlog sums; null when `backlog` is |
| `backlog_gen` | int \| null | the admin generation the backlog came from; a later point that repeats that generation repeats the same reading; null when `backlog` is |
| `unconsumed` | count \| null | acked, not received yet; null past the accounting limit |

The counters, both clocks, the generations the frame shows and the backlog with its
provenance are taken together under one hold of the lab's lock. Only then are the bookies
labelled (which can wait on DNS) and the point and frame published. Slow work can delay
`published_at`, but never moves a count into another interval.

Rates come from lab-lifetime counters, which a new epoch does not reset. A rate is the
count divided by `dt`, to 6 significant digits, so a nonzero count never shows as a zero
rate; it is for display. A second with no series point at all is missing, not zero.

### Event

`{"id": int, "t": t, "kind": "cluster"|"client"|"action"|"lab", "msg": string, "origin": string, "action": Action}`.
`id` increases by one. `action` is present only on events of admin or ops actions
([C46](#c46-structured-action-events)); every other event has no such key. `origin` is present on events caused by an action: `"run <id>
(<experiment>)"`, `"a request to the lab's API (the page or a script)"`, or `"the lab
starting its default workload"`.

Events describe observations, not causes. From ledger metadata: "partition N: newest ledger
seen changed from A to B" (not evidence of a roll: the newer one may have been discovered
late) and "partition N: ledger L's metadata now lists K ensembles (was J)" (not evidence of
which bookie failed or was replaced). A partition that appears in the list: "partition N is
in the partition list now (<state>)". Joins and departures are by node id, so a broker
whose label gains or loses " (last known)" is not reported as leaving or joining. When an
event generator itself fails, the reading is still published and a `lab` event says
"events not generated (<generator>): <error>".

A fault that the ops helper no longer lists gets an `action` event. Faults are told apart
by `instance` ([C15](#c15-fault-instance-id)), so a fault replaced by another on the same
label is still reported as ended; history is joined only by instance. The duration is
always "requested for N s". When the history entry is kept, the event gives its `since`
and `ended_at` times "by the ops helper's wall clock" and says how long it ran is not
measured, since no monotonic length is recorded (round 17: it no longer subtracts the two
wall stamps). When it ended late, it says how far past its timer's deadline (the helper's
monotonic clock). Otherwise it says the read that no longer listed it,
the read that last did, and that how and when it ended, and how long it ran, are not
known.
Its `action` is `{"kind": "fault_ended", "scope": "fault", "target": <label>, "accepted":
null, "status": null, "instance", "fault_kind", "ended"}`: an observation, not a request;
`ended` is how the history says it ended (for example `"expired"`), null without a history
entry.

### Trace

`{"id": "<hex>", "armed": t}` once armed; then, as it happens:

- the send: `producer`, `epoch`, `key`, `seq`, `t_send`, and `mode` and `sub_type` it ran
  under;
- the receipt: `t_ack`, `ack_ms` (send to receipt on the lab's monotonic clock), `result`
  (the client's result as a string), `partition`, `ledger`, `entry` (null on failure);
- the route at the observer's last reading, not at the instant of the send: `owner`,
  `owner_state`, `last_owner`, `owner_read_at` (the owner's own claim read time, or the
  ownership pass when there is no owner), `owner_age_s` (how old that observation was when
  the receipt arrived, monotonic), `owner_error`, and every part of the ownership evidence
  with its own time and error ([C26](#c26-ownership-evidence)): `claim_read_at`,
  `claim_err`, `lock_known`, `lock_owner`, `lock_at` (the same as `lock_read_at`),
  `lock_read_at`, `lock_err`, `lock_last`, `bundle`, `bundle_read_at`, `bundle_err`; plus
  `owner_holders` when the state was `conflict` and `claimed_by` when it was `unlocked`. An
  observation older than the admin source's `stale_after` (4 s), or one that failed, gives
  no owner: `owner` null, `owner_state` `unknown`, `owner_error` why, and `last_owner` what
  it last said. From round 16 the route is looked up once, on entry to the producer's
  callback, for the sample and the trace alike, from the admin generation published by then
  (read whole, without the lab's lock), and `owner_age_s` is the generation's age at the
  receipt. A generation published after the receipt gives no owner, with `owner_error` "the
  ownership observation was published after the receipt". `at_receipt` carries each
  constituent's lab-monotonic age at the receipt: `{"basis": "receipt"|"lookup",
  "owner_age_s", "claim_read_age_s", "ownership_read_age_s", "bundle_read_age_s",
  "bundle_lookup_age_s", "lock_read_age_s"}`, each null when its monotonic time is not known
  or the read completed after the receipt (`lock_read_age_s` is null unless `lock_known`).
  `basis` is "lookup" only when no receipt stamp was given. These ages are nested so the
  page never adds a frame's age to them. The page applies the same ownership check as the
  map, each part aged at the receipt: by `at_receipt` when present, and only for an older
  record without it by comparing the lab's wall stamps at the receipt;
- placement, from the entry's own ledger metadata, read up to 4 times: `ensemble` (bookie
  names in ensemble order), `ensemble_ids`, `write_set` (the Qw members the entry is placed
  on), `ensemble_from` (`"ledger metadata"`), `ensemble_read_at`, `ensemble_error`; on
  failure the first five are null with the error. That is placement: which bookies
  acknowledged or stored the entry is not readable;
- deliveries, matched by trace id and message identity (epoch, key, seq): the first fills
  `consumer`, `t_recv` and `recv_ms`, and its own acknowledgement `t_cack` and `cack_ms` (or
  `cack_error` when the acknowledge call failed); `t_cack` is never a later delivery's.
  `redelivered` counts later deliveries; `redeliveries` keeps the first 8, each `{"n",
  "consumer", "t_recv", "recv_ms", "t_cack", "cack_ms", "cack_error"}`, and
  `redeliveries_dropped` counts the rest.

`ack_ms`, `recv_ms` and `cack_ms` are send-to-event durations in milliseconds on the lab's
monotonic clock, `null` when not measurable (`recv_ms` and `cack_ms` need the payload's
monotonic send stamp from this lab process). From round 17 the send is stamped (wall and
monotonic) after the lab's lock and bookkeeping, immediately before `send_async`: the
stamps are spliced into the already serialized payload, which now starts with `t` and `m`,
and written into the send's sample and trace. The receipt and a delivery are stamped on
entry to the client's callback, before any lab lock; the consumer's acknowledgement right
after the `acknowledge()` call returns. The sampler's recorders take these stamps
(`mono`) instead of reading the clock themselves. So no duration counts the lab's lock
waits or bookkeeping around its own two stamps. What delayed an event before its stamp is
counted, because the event really was that late: `cack_ms` includes the lab's handling of
the delivery before `acknowledge()` was called (its lock waits and bookkeeping) and the
workload's `work_ms`. The client hands each producer's answers, and each consumer's
messages, to one thread in turn, so an answer or a receipt can be stamped late while the
lab still handles an earlier one, lock waits included. The `t_*` fields are wall times, for display and correlation only. The page takes every latency it shows, the order of acknowledgements
and the timing of its replay from the `*_ms` fields; a missing one is "not measured", never
a difference of wall times, and without `ack_ms` the schematic replay is not offered.

A send the client rejected synchronously sets `result: "rejected: <type>"` and `status:
"failed"`; a send that failed in its callback has its non-`Ok` `result`, `status: "failed"`
and no ledger or ensemble.

### Sample

`{"id": "s<8 hex>-<n>", "t_send", "epoch", "key", "seq", "producer", "mode", "t_ack", "result",
"partition", "ledger", "entry", ...the route fields as in Trace, "t_recv", "consumer",
"t_cack", "redelivered", "redeliveries", "redeliveries_dropped", "acked_delivery",
"ensemble", "write_set", "ensemble_from", "ensemble_read_at", "ensemble_error",
"ensemble_tries", "status": "complete"|"failed"|"incomplete"}`.

Keys are present only once measured; `ensemble` is absent (never empty) until read. Ids
carry a random per-process prefix, and a delivery updates a sample only when its id, epoch,
key and seq all match, so a durable message from an earlier lab process never updates a
sample of this one. `result`: `"Ok"`, the client's error name, or `"rejected: <type>"`.
`t_recv`/`consumer`: the first delivery; `t_cack`: that same delivery's `acknowledge()`;
`ack_ms`, `recv_ms`, `cack_ms`: send to publish ack, to that receipt and to that
acknowledgement, on the monotonic clock (null when not measurable), from the same stamps
as in [Trace](#trace): the send just before `send_async`, the receipt on entry to the
client callback, the acknowledgement right after `acknowledge()` returns. No lab lock wait
or bookkeeping around those stamps is counted, but `cack_ms` includes the lab's handling
before `acknowledge()`, and a late callback is counted as late. `t_send` is stamped just
before `send_async`; the `t_*` times are wall times for display;
later deliveries are in `redeliveries` (at most 8, each `{"n", "consumer", "t_recv",
"recv_ms", "t_cack", "cack_ms"}`); `acked_delivery`: which delivery was acknowledged first
(0: the first). The page times each drawn leg by `ack_ms` and `recv_ms` (a leg without one is
drawn untimed and marked), plays a frame's samples in the order of the number in their id
(the sampler's pick order) spread evenly over the second, and never times anything by the
`t_*` wall times. A
failed metadata read sets `ensemble_error` and counts `ensemble_tries`; it is retried every
2 s. `complete`: some delivery was acknowledged and its ensemble was read; `incomplete`:
30 s passed without that (with what was seen).

### LiveRun

`{"id", "experiment", "title", "phase": "<phase>"|null, "phase_started": t, "deadline": t|null,
"started": t, "phase_elapsed_s": s|null, "deadline_in_s": s|null, "snap_age_s": s,
"target": "broker-1"|null, "stopping": bool, "preconditions": [Check]}`.

`phase_elapsed_s` and `deadline_in_s` are runner-monotonic seconds
([C53](#c53-run-phase-distances-are-monotonic), as amended by C53b), as of the frame's
capture (the frame passes its capture time). From round 17 `snap_age_s` is 0 here: the
page ages these by the frame's age only. `phase_elapsed_s` is null when no phase is open;
`deadline_in_s` is negative once past and null when the phase has no deadline.
`phase_started` and `deadline` are wall times, for correlation only.

`Check`: `{"name", "ok": true|false|null, "observed": any, "need": string}`. `ok: null`:
could not be read (not met).

### Lite frames

History frames (all but the newest on a full message): every `subs[].ranges` stays `null`,
`internals.ledgers` is `null` with `internals.ledgers_dropped: true`, and the frame has
`ranges_dropped: true`.

## Run records

`RunSummary`: `{"id", "experiment", "title", "prediction" (first 200 chars), "started",
"ended", "state", "phase", "outcome": "measured"|"inconclusive"|null, "verdict": text|null,
"reassessed": Reassessed, "recovered": bool|null, "interventions": int, "saved": bool|null,
"persist_error": string|null}` (`verdict` is the saved text, unchanged; `reassessed`:
[C39](#c39-saved-verdict-reassessment)),
or `{"id", "state": "unreadable", "error"}` for a file that is not strict JSON (`NaN`,
`Infinity`, numbers that overflow to infinity and integers beyond a double's range are
refused, at any depth) or not shaped as a run record (kept on disk, named in
`store.bad_files`). The shape check covers the nested parts the summaries and the page's
evidence views read: the verdict's measurements are objects; the windows, their `edge`,
`publish_ms`, `counter_gaps` and `partition_silence`; the recovery checks; the
reconciliation's window, findings, producers and caveats; the message records with their
findings and notes; `fault_effect`, `fault_commands`; the commands inside actions and
interventions and the interventions' results; `capture`, `events`, `probes`, `versions` and
`dropped`. Each command entry (in actions, interventions and `fault_commands`) must be a
command record with the fields the page renders, each absent, null or of its type: `cmd`
and `argv` lists of strings; `line`, `state`, `error`, `out`, `stdin`, `by`,
`persist_error`, `legacy`, `unreadable`, `cmd_from` strings; `rc`, `seq`, `rev` integers; `t`, `dur_s`
finite numbers; `env` an object of strings, numbers or booleans. A legacy entry that is a
bare argument list (a list of strings) is accepted and served as `{"cmd": argv, "line":
null, "state": null, "rc": null, "cmd_from": "bare list", "legacy": "<why>"}`: its state
and exit code are not known. An entry that names its command only by `argv` (no `cmd`, or
`cmd` null) is served with `cmd` equal to `argv` and `cmd_from: "argv"`; `argv` is kept.
When both are given, `cmd` is the command and nothing is added. This is done when the
runner records an ops reply and when a saved record is read. When the runner records an ops reply, a command entry that is neither is kept as a
placeholder `{"cmd": null, "line": null, "state": null, "rc": null, "unreadable": "<why>",
"raw": "<its JSON, at most 300 chars>"}`. A verdict measurement's `lower_bound` must be a
boolean and its `unchecked` a count, when present. Pruning never deletes such a file: it is outside retention (the newest 200
usable records) and is listed every time. A record that cannot be written as strict JSON
is not saved, and the run says why (`persist_error`). `state`: `running`, `done`, `aborted`,
`failed`, or `interrupted` (the lab stopped mid-run). `saved`: true for a record read from
disk; for the run in progress or one in memory, `null` before its first save, else whether
the last save worked (`persist_error` says why not).

`RunRecord`:

| key | meaning |
|---|---|
| `id`, `experiment`, `title`, `question`, `prediction`, `params` | as started |
| `started`, `ended` | t; `ended` null while running |
| `state` | `running`, `done`, `aborted`, `failed`, `interrupted` |
| `interrupted_in` | interrupted records only: the phase the lab stopped in |
| `phase`, `phase_started`, `deadline` | null once finished |
| `phases` | `[{name, started, ended, took_s, outcome: "running"\|"ok"\|"failed"\|"stopped"\|"skipped"\|"not drained"\|"unverified"\|"interrupted", detail}]`: `took_s` is measured on the monotonic clock (null while running); `started` and `ended` are wall times for display |
| `preconditions` | [Check] as last evaluated |
| `target` | the chosen target: for a broker `{what, n, name, label, id, container, container_id, partitions, bundles, part_bundles, ledgers}` (`name`: the broker's name without " (last known)", used for every comparison; `label`: as the reading showed it; `container`, `container_id`: the compose container the lab bound it to, [C9](#c9-docker-identity); the run is aborted if `container_id` changed during the baseline, and its fault request carries `expect_id: container_id`, [C16](#c16-expected-container-id)) (`ledgers`: per partition the ledger it wrote before the fault, only from a fresh, error-free read of an `OPEN` ledger, else null), a bookie `{what, n, name, partitions, quorum, rw_before, container, container_id}` (`container`, `container_id`: bound from `bookie_identity` like a broker's, and sent as `expect_id`; without that binding the run refuses; `quorum`: `{ledger, E, Qw, Qa, read_at, partitions, not_read}` for `slow-bookie`, from the reading's last ledger-metadata quorum only when its ledger is the fresh, error-free newest `OPEN` ledger of one of the target's partitions (`partitions`); `not_read`: the target's partitions whose ledger's quorum was not read; null otherwise), ZooKeeper `{what, members}`, scale `{what, brokers_before, count}`, a workload change `{workload_before, patch, ...}`; plus the params |
| `actions` | `[{t, phase, via: "ops"\|"workload"\|"wait", request, ok, response, commands, message, error, refused, mutated, results, instance?, instances?, took_s}]`: a failed action keeps the helper's `commands`, `results`, `instance` and `instances`; `mutated`: the helper's [C22](#c22-mutated) flag (`null` when not given); `refused`: `mutated` is `false`. A failed injection that is not refused is restored by the instance the helper named and verified, and the run says so; when the helper named no instance, no restore is sent (see `recovery`) and only the target's recovery is checked |
| `interventions` | `[{t, done_t, phase, path, body, outcome: "pending"\|"ok"\|"refused"\|"failed", mutated, error, commands, results, began_before_run?}]`: requests to the lab's API that can change the cluster or the workload, kept before they are carried out (`pending` until answered; `done_t` when). `mutated`: the lab's [C29](#c29-lab-side-mutation-outcome) outcome from the error reply (`null` for `ok`). `refused`: `mutated` is `false`, nothing else. `failed`: `mutated` `true` (it changed something, then failed) or `null` (not known); a busy refusal after the producers were paused is `true`. An older entry without `mutated` is not taken as refused. `began_before_run`: begun before the run started and still running then. At most 100: past that the oldest refused one makes room, else the new one is dropped and counted |
| `fault_commands` | `{labels, read_at, error, active: [Fault], ended: [FaultHistoryEntry]}` \| null: the ops helper's faults this run injected or restored (by `/fault` and `/restore`, and the faults an `/op` reply names, such as a ZooKeeper outage's), with every command (the watchdog's included), read once when the run ended; null when the run made no such request |
| `fault_effect` | `{labels, requested: [t0, t1], verified_from, verified_to, read_backs, rejected_future, bad: {label, at, ok, detail} \| null, cut, covered: bool, why: string \| null, assumption: string \| null, max_step_s, history: "read" \| "not read: ..." \| null, per_label: {label: {instance: {id, since, incarnation}, unidentified: string \| null, verified_from, verified_to, read_backs, points: [t], rejected_future, bad, ended, ended_how, dropped_before, gaps, max_step_s}}}` \| null: see [Fault effect](#windows); null for workload and scale experiments |
| `measurements` | `{baseline, during?, after?: Summary}`; for a fault experiment `during` also has `basis`: the fault's verified window, or the requested window shown only as the workload's own behaviour |
| `recovery` | `{verified, took_s, bound_s, checks: [Check], note, restore, evidence_age_s}` \| null (`evidence_age_s` from round 17, see [Windows](#windows)). `restore` ([C23](#c23-restore-by-instance)): `{instance, restored, ended_how, ended_at, active_instance, sent}`: the instance the restore named, and what the helper said. `sent: false` and `instance: null` when the helper gave no instance to bind to: no restore was sent, and `note` says "cleanup not bound to an instance: left to the ops helper's own timer (the fault's watchdog)", with what the first reading after it showed on the label (an active fault there is left alone). Older records have no `sent`. `restored: false` when that instance had already ended (with `ended_how`, `ended_at` and any `active_instance`; nothing was reverted), or when another instance held the label (a 409, reported and not retried); `null` when the reply did not say. `note` says which |
| `reconcile` | Report, `{"skipped": why}`, or null |
| `observe_end` | why observation ended |
| `verdict` | `{outcome: "measured"\|"inconclusive", text, measurements: [{name, value, unit, note, lower_bound?, unchecked?}]}`: an anomaly count's item carries `lower_bound` and `unchecked` ([C38](#c38-coverage-on-verdict-measurement-items)) |
| `error` | `""` or why the run failed |
| `persist_error` | `null`: not saved yet; `""`: saved; else why the last save failed (a record on disk says `""`) |
| `workload_start`, `quorum_baseline`, `versions` | at the end of the baseline |
| `records` | `/api/records` reply for the run window (at most 500 records, windowed by finding time), or `{error}` |
| `marks` | `{baseline, inject, inject_done, effect, restore, restore_done, recovered, reconcile, after_end, end}`: phase boundaries, each present only if reached (`inject_done`: when the helper answered the injection) |
| `marks_mono` | the same marks on the lab's monotonic clock: run timing is measured on it. The runner compares wall and monotonic time between its own marks: a step of more than 1 s between marks makes the run inconclusive. In addition, each counter interval whose wall length (t_to − t_from) differs from its monotonic length dt by more than 0.5 s (`clock_step_s`) is attributed to no window: its counts are a gap, reported as `clock_step_intervals` / `clock_step_unattributed_s`. Other wall-timed observations (readings, fault read-backs, backlog reads) carry no per-observation step check, so a step that occurs and reverses between two marks is detected only where it falls inside a counter interval |
| `readings` | one compact reading per second (below) |
| `series` | [SeriesPoint], taken in the lab's delivery order (C35) |
| `events` | [Event] in the run |
| `probes` | `[{t, done, owned: [range]\|null, broker, error, read_at, answered_after_s}]`: the target broker asked directly (`ownedNamespaces`) every 3 s during observation and after; `t` when it was asked, `done` when the answer (or failure) came back; `owned: null` with `error` when it did not answer validly |
| `acks` | `{"<partition>": {"<ledger>": [first_t, last_t, count]}}` (at most 32 ledgers per partition) |
| `ack_seconds` | `{"<partition>": {"<ledger>": {"<whole second>": [first_t, last_t, gap_s, exact]}}}`: the first and last ack of each second on each ledger, the longest time between two consecutive acks inside that second, and whether that gap is exact (`false` once an ack arrived out of time order: the gap is then only an upper bound) (at most 3600 seconds per ledger), so a judge can place acks in a window. Older records have `[first_t, last_t]` |
| `ack_seconds_partition` | `{"<partition>": {"<whole second>": [first_t, last_t, gap_s, exact]}}`: the same over every ack of the partition, whatever its ledger. The silence is judged from it. Older records lack it |
| `stale_acks` | `{"<partition>": count}`: acks on an older ledger more than 1 s after the first ack on a newer one |
| `stale_ack_times` | `{"<partition>": [t, ...]}`: when each of those arrived (at most 1000 per partition), so judges can count them by window |
| `stale_acks_in_grace` | `{"<partition>": {"n": int, "times": [t, ...]}}`: acks on an older ledger within 1 s of the newer ledger's first ack, kept apart as possible callback timing (times at most 1000 per partition). They are not counted as stale, and they never block fencing, but the fencing text names them: "N acknowledgements on an older ledger did arrive within 1 s …". It never says no acknowledgement arrived on an older ledger when one did |
| `capture` | `[{what, how, dropped?, dropped_refused?, windows?, without_cursor?, cursor_resets?}]`: how each part was sampled and what was dropped. The `series` row adds `without_cursor` (points dropped because they carried no `inc`/`seq`) and `cursor_resets` (replies that reset a cursor of a known incarnation: the lab restarted its count, so points may have been missed) ([C35](#c35-delivery-cursors)) |
| `dropped` | counts by part, e.g. `ack ledgers`, `ack seconds`, `stale ack times`, `stale grace ack times`, `series without a cursor`, `series cursor resets`, `interventions`, `interventions refused` |

A compact reading:

```json
{"t": t, "phase": "observe", "stale": ["<source>"], "failing": ["<source>"],
 "at": {"admin": t|null, "zookeeper": t|null, "ledger metadata": t|null, "faults": t|null,
        "bookie registry": t|null, "bookie ports": t|null},
 "max_age": {"admin": 4, ...the same sources' stale_after},
 "admin_errors": ["partition_count"],
 "brokers": ["broker-1"], "down": ["broker-2"], "last_known": ["broker-2"],
 "parts": [[n, state, owner, ledger, ensemble|null, ensemble_changes, backlog, bundle, lock_known,
            ledger_state, ledger_read_at, ledger_error, lock_owner, lock_read_at, claimed_by,
            claim_read_at, ledger_read_started, claim_err, bundle_read_at, bundle_err, backlog_precise,
            lock_err, claim_age, lock_age, bundle_age, ledger_read_age]],
 "rw": ["bookie-1"] | null, "reach": ["bookie-1"], "reach_unknown": [],
 "bk": {"bookie-1": [registered, rw_read_at, rw_err, reachable, port_read_at, port_err, rw_age, port_age]},
 "zk": {"up", "serving", "serving_unknown", "members",
        "mem": [[name, true|false|null, at|null, state, age|null]],
        "regs": {"<name>": {"connected", "bundles", "sid", "conns_from", "conns_to",
                            "connected_age_s", "conns_from_age_s", "conns_to_age_s"}}, "regs_at",
        "regs_age_s", "conns_from", "conns_to", "conns_started_age_s", "conns_from_age_s",
        "conns_to_age_s"},
 "faults": ["broker-1"] | null,
 "fault_checks": {"broker-1": {"ok": true|false|null, "at": t|null, "detail": "..."|null, "age_s": 3.1|null}} | null,
 "fault_obs": {"broker-1": {"instance": "<ops fault instance>"|null, "since": t|null,
               "inc": "<ops incarnation>"|null, "phase": "active"|...|null,
               "checks": [{"start": t, "done": t, "ok": true|false|null, "detail": "..."|null}],
               "gaps": [{"from": t|null, "to": t|null, "why": "...", "dropped": bool}]}} | null,
 "clients": 4, "clients_down": ["consumer-2"], "conn": [[name, true|false|null, conn_read_at|null, age|null]],
 "workload": Workload}
```

`at`: when each source's reading completed (the source's `read_at`; null when that is
absent), so a judge places an observation by when it was made, not when the run sampled it.
`failing`: sources whose latest read failed (their value is an older read's): a judge counts
neither a stale nor a failing source as fresh. `max_age`: each source's `stale_after`.
`admin_errors`: admin sub-readings whose latest read failed (their value is then from an
older read; the admin reading does not count as fresh). Broker and bookie names in a
compact reading (`brokers`, `down`, `owner`, `lock_owner`, `claimed_by`, `ensemble`, `bk`,
`zk.regs`) are names without " (last known)" ([C14](#c14-identity-versus-label));
`last_known` lists the names that carried it. `parts`: 26 fields per partition, in the order
shown (records from before this schema have 8, 9, 15, 17, 21 or 22, and the missing fields read as
null). `lock_err` is why the lock is not current evidence, a failed latest dump read
included; the ownership policy rejects a lock with any `lock_err`.
`ledger_read_at` is when the ledger metadata read completed and `ledger_read_started`
when it began; `claim_read_at` when the owner's ownership reply completed and `claim_err`
its error; `bundle_read_at` and `bundle_err` the bundle mapping's provenance
([C19](#c19-partition-to-bundle-mapping-provenance)); `backlog_precise` the partition's
backlog precision ([C21](#c21-backlog-precision)).

**Ages in compact readings** ([C51](#c51-reading-ages), round 15). Each age column is that
read's age at the reading, in seconds: the lab's monotonic age when the reading carried
it, else the wall difference worked out when the reading was compacted; null when not
known. The partition's last four fields are the ages of `claim_read_at`, `lock_read_at`,
`bundle_read_at` and `ledger_read_at`; a bookie fact's last two those of its registry and
port reads; `zk.mem`'s fifth column the member's `read_at`; `zk.regs_age_s` the dump's;
`conn`'s fourth column the client's connection observation. The judges decide freshness
by these ages and use the wall times only to place a read in a window. A record from
before them has no such column, and the judges fall back to the wall difference. From
round 16 `zk.regs` entries and `zk` also keep the registration and span ages the lab gave
([C54](#c54-registration-ledger-catalog-and-client-log-ages)), as given and only when
present; no judge reads them yet.
`zk.mem`: each member's serving as evidence at the reading ([C12](#c12-per-member-and-per-client-freshness-in-runs)):
false from current process-down evidence (its `current` true and `read_back_mono_age_s`
within `max_age_s`), dated by that read-back's `read_back_at`; otherwise true or false only
from its own error-free read within the ZooKeeper source's limit, dated by its `read_at`;
else null, undated; then the member's `state`. Accepting a read-back as current for its
max age is a freshness rule, not another observation: the evidence keeps the read-back's
own time. `zk.serving` counts members that are true
there; `serving_unknown` those null. `zk.up` is the lab's combined quorum, kept for display:
judges work the quorum out from `mem` instead (see [Windows](#windows)). `zk.regs[].sid`:
the registration's session id; `connected` keeps its [C34](#c34-connection-absence-over-a-span)
meaning with its span (`conns_from`, `conns_to`), and no judge takes `false` as a
disconnection. `bk`: each bookie's two facts, each kept only from an
error-free read with its time, else null ([C18](#c18-bookie-facts-from-their-own-generations));
`rw` lists the bookies registered writable there, `null` when any bookie's registry fact is
null (`[]` with no bookie); `reach` those whose port answered, `reach_unknown` those whose
port fact is null. `conn`: each client's connection as
evidence: true or false only from an error-free observation no older than 6 s at the
reading, else null; with its `conn_read_at`. `clients_down` lists every client that is not
true there, unknown ones included. `fault_obs`: each listed fault's `instance` id
([C15](#c15-fault-instance-id)), its `since` and the ops incarnation `inc` from the same
`/faults` reply (kept for display), its phase, every read-back the helper
listed (`start` from `started_at`, `done` from `at`) and the gaps it reported (`dropped`:
the gap says older read-backs were not kept). A reading keeps only the read-backs and gaps
of an instance that no earlier reading of the run kept.
`fault_checks`: each listed fault's latest read-back from the helper: `ok` true (in place)
or false (no longer) at `at`; `ok: null` with an `at`: the read-back failed; `at: null`: none
known. `age_s`: that read-back's age as the helper reported it (null when not known).

`Check` in `recovery.checks` for a container: `{"name": "container broker-1 running", "ok",
"observed": {"status", "read_s_ago", "error"?} | "not read", "need"}`; the status is read
every 5 s and again when every other check holds. `read_s_ago` is measured from when the
read was requested. A status read more than 6 s before the admission
(`CONTAINER_FRESH_S`) confirms nothing (`ok` null).

Admission (round 17). The container reads block, so after them the runner takes a fresh
reading of the lab. That reading is then aged to the admission moment
(`aged_reading`): every `*_age_s` age grows by the delay (limits such as `max_age_s` do
not), each source's age grows and it becomes stale past its `stale_after`, and the
reading's time `t` moves forward by the same delay. Every check is judged again on that
aged reading, so a client must still be connected on an observation no older than 6 s at
the admission, and the container checks are judged at the same moment. Recovery is
verified only when all of them hold then. `recovery.evidence_age_s` (round 17): seconds
from when the judged reading was requested to the admission; null when the last checks
did not reach admission. The "fault gone from the ops helper's list" check observes `{"faults", "ours"}`
(every label the run put in place, an outage's included).

### Windows

`Summary`: `{from, to, seconds, span_s, span_wall_s, covered_s, counted_dt_s, counted_as, counted_to, publish_counted_to,
consume_counted_to, approx, edge:
{seconds, inside_s, acked, errors, recv}, acked, errors, recv, recv_errors, ooo, reordered, dup_reordered, dups,
redelivered, reordered_unread_s, unclassified, unclassified_unknown_s, anomalies_lower_bound,
anomalies_flagged, clock_step_intervals, clock_step_unattributed_s, unplaced, publish_stall_s, publish_stall_from,
publish_stall_to, publish_stall_ongoing, publish_stall_ended, publish_stall_tail_s,
publish_stall_tail_from, publish_stall_tail_to, publish_stall_tail_lower_bound,
publish_stall_tail_separate, publish_stall_lower_bound, publish_stall_unknown_s,
publish_stall_counter_unknown_s, publish_stall_unknown_len_n, consume_stall_s,
consume_stall_from, consume_stall_to, consume_stall_ongoing, consume_stall_ended,
consume_stall_tail_s, consume_stall_tail_from, consume_stall_tail_to,
consume_stall_tail_lower_bound, consume_stall_tail_separate, consume_stall_lower_bound,
consume_stall_unknown_s, consume_stall_counter_unknown_s, consume_stall_unknown_len_n, counter_gaps,
counter_gaps_n, counter_gap_s, between_gap_s, edge_gaps, edge_gap_s, backlog_start, backlog_start_t, backlog_start_from,
backlog_end, backlog_end_t, backlog_end_from, backlog_readings, backlog_undated,
peak_backlog, backlog_precise, peak_inflight, partition_silence, publish_ms: {n, kept, p50,
p99, max, window?}}`.

- Counters use only the **whole intervals inside** the window: a series point counts its
  interval `[t_from, t_to]` (an older point without them, `[t − dt, t]`), and only points
  whose interval lies wholly in `[from, to]` are totalled (`seconds`). A second straddling the start or end is counted apart in `edge`
  (`seconds`, how many of their seconds fell inside, `inside_s`, and their `acked`,
  `errors`, `recv`), never attributed to either side. `counted_as` says this in words.
- Totals come from the exact `counts` of each point ([C13](#c13-integer-counter-deltas)). A
  point without counts is rebuilt from its rates, and then `approx` is `true`; the page and
  the verdicts say "about N". A total is `null` when no counted interval measured it.
  Nothing selected is not zero.
- `counted_to`: the end (`t_to`) of the last interval whose acknowledgement count is
  known, or `null`. It can be before `to`. `publish_counted_to` is the same;
  `consume_counted_to` is the end of the last interval whose receive count is known
  ([C43](#c43-per-path-counted-cutoffs)).
- No duration is ever nominal. A point's length is its measured `dt`; a point without one
  is never counted (none of its counters is known) and is never given a one-second
  length. A point without `t_from`/`t_to` and without a measured `dt` has no known start:
  it lies in no window and on no window's edge. `unplaced` counts such points whose `t` is
  inside the window; their counts are attributed to no window. The uncounted time next to
  such a point has no known length either: a stall evidence gap there adds to
  `<p>_stall_unknown_len_n`, and `counter_gap_s` is null. A sum of seconds that
  includes an interval with no measured length is `null` (not known), never an estimate:
  `unclassified_unknown_s`, `reordered_unread_s`, `clock_step_unattributed_s` and
  `<p>_stall_counter_unknown_s` can be `null` for that reason.
- Clock steps ([C33](#c33-interval-endpoints-and-clock-steps)): a point whose
  `|clock_step_s|` is over 0.5 s, or whose step cannot be worked out (endpoints present but
  a step, an endpoint or `dt` unusable), is attributed to no window: none of its counters is
  known, and no instant reading is taken from it. `clock_step_intervals` counts such points
  with either endpoint in the window, and `clock_step_unattributed_s` adds their `dt` (null
  when one has none).
- Classification coverage ([C31](#c31-classification-coverage)): `unclassified` sums the
  points' `counts.unclassified` over the points whose receive count is known (null when
  none is known). `unclassified_unknown_s` is the seconds of every point whose receive count
  is unknown (a counter gap, a clock-stepped interval), counted before anything is
  filtered, plus the points that received deliveries without an `unclassified` count,
  older points included (null when one of those points has no measured length).
  `anomalies_lower_bound` is true when `unclassified` is above 0, when
  `unclassified_unknown_s` is above 0 or null, when a point set its flag, or when the window
  has a hole ([C42](#c42-anomaly-coverage-includes-holes): uncounted time between intervals
  or at the window's ends, [C44](#c44-window-ends-are-holes); intervals placed in no window;
  clock-stepped intervals near it). `anomalies_flagged` is the points' own flags alone,
  apart from the holes. With `anomalies_lower_bound` true, `dups`, `ooo`, `reordered` and
  `dup_reordered` are lower bounds, and the order judge never concludes "none" over the
  window: it says "at least N; M deliveries not checked" and is inconclusive. It concludes
  "none" over the whole window only with complete classification and no hole. When the only
  hole is uncounted time at the window's ends, it concludes "none" scoped to the counted
  intervals ("in the counted intervals (N s of the window's M s) …; the window's ends are not
  covered by this"), with at least 300 deliveries there. Time nobody counted between
  intervals, an unplaced point or a clock-stepped interval near it keeps it inconclusive.
- Stalls ([C30](#c30-longest-stall-vs-tail-stall)): `<p>_stall_s` is the longest stall,
  with `<p>_stall_from` and `<p>_stall_to` (wall). `<p>_stall_ongoing` is true only when
  that same longest stall reaches `counted_to`: ongoing at that second, not necessarily at
  the window's end. `<p>_stall_tail_s` is the stall still running at `counted_to`, with
  `_tail_from` and `_tail_to`; 0 and null when none. Of two equally long stalls the later
  is the longest. Every stall field is `null` when no point measured the counter.
  Pending work is three-valued: publish work is sends in flight or errors counted (not
  known when either was not read), consume work is `unconsumed` above 0 (not known when it
  is null, past the accounting limit). An interval that counted nothing while the work is
  not known is an evidence gap, never "no stall": it ends a stall, its seconds are
  `<p>_stall_unknown_s`, and with any of them `<p>_stall_lower_bound` is true (the longest
  stall is at least `<p>_stall_s`). With no stall established and some such interval,
  `<p>_stall_s` is null (not known), never 0. An interval whose own counter is not known (a
  counter gap, a clock step, a missing count) and the uncounted time between two intervals
  are evidence gaps too: their seconds are `<p>_stall_counter_unknown_s`
  ([C36](#c36-stall-counter-coverage)); an uncounted stretch has no monotonic length, so its
  wall length is used. An interval with no measured length adds to `<p>_stall_unknown_len_n`
  and makes `<p>_stall_counter_unknown_s` null (a total length not known). Either kind of
  gap counts for `<p>_stall_lower_bound` (true only when
  a stall was established and some gap exists) and for a null `<p>_stall_s` (no stall
  established and some gap). `<p>_stall_ongoing` is null when only evidence gaps, or gaps
  and stall segments joined to the longest one only by gaps, follow it to the end;
  `<p>_stall_tail_s` is null when the last interval, or the stretch before it, is an
  evidence gap. A counted run of stall intervals is a stall segment; only measured progress
  or measured absence of work separates two segments or ends a stall. `<p>_stall_ended` and
  `<p>_stall_tail_separate` say whether that was measured
  ([C40](#c40-stall-continuity-across-gaps)).
- Measured values (stall and gap lengths, `covered_s`, `span_s`, the slowest send in
  `publish_ms.max`, `took_s` and the judges' times) keep significant digits
  (`logic.shown`): a nonzero value never prints as 0.
- `counter_gaps`: the first 20 stretches `[from, to]` that nothing counted, both between
  intervals and at the window's two ends (from the window's start to the first interval
  wholly inside it, and from the last to the window's end; parts of intervals straddling an
  end are included, since their counts go to neither side; with no interval inside, the
  whole window). Between intervals they come from the union of the intervals' wall spans
  (round 15): every positive uncovered stretch is one, however short, with no tolerance, and
  an overlap covers only what it overlaps, so it never cancels a hole elsewhere. The ends
  are exact too. `counter_gaps_n`: how many there are; `counter_gap_s`: their total
  length, null when one of them lies next to a point with no known start (that stretch's
  end, and so its length, is not known). `between_gap_s` is the part between intervals
  (null in that same case); `edge_gaps` and `edge_gap_s` are the ends' stretches and their
  total. In records from before C44, `counter_gap_s` is the between part only and there is
  no `edge_gap_s`; in records from before round 15, a stretch of up to 0.25 s between two
  intervals was not counted as a hole.
- Two consecutive counted intervals touch when the next starts within 0.25 s of where the
  previous one ended (`TOUCH_S`). This is adjacency only, for joining stall intervals and
  for drawing, never evidence of coverage. A stall run breaks where two intervals do not
  touch. A stretch of up to 0.25 s between two intervals does not break it, but is still a
  hole in `counter_gaps`. The window's ends are not
  evidence gaps for stalls: a stall's "ongoing" is at `counted_to` (C43). The early-stop condition "acks flowing for 5 s" needs acks in each
  of the last 5 intervals, each touching the next.
- `span_s`: the window's length; null when the window's recorded bounds are out of order
  (only an older record's wall bounds can be), never 0. `covered_s`: the seconds of it whose client counters were
  measured: the length of the union of the measured (and placed) points' wall intervals,
  so where two measured intervals overlap on the wall clock the overlap counts once
  (seconds with a counter `gap` or no series point add nothing and are not zero traffic).
  From round 16 it is wall lengths only; a point's monotonic `dt` is never mixed in (round
  15 subtracted a wall overlap from a monotonic length, which is no union).
  `counted_dt_s` (round 16): the measured points' summed monotonic `dt`, overlaps not
  merged, null when one has no measured length; a separate quantity, not used as coverage.
  `span_s` is monotonic where both of the window's ends are the run's own marks, so
  `covered_s` and `span_s` can be on different clocks. `span_wall_s` (round 17): the
  window's wall extent, `to − from`, rounded to 0.1 s; null when its bounds are out of
  order. `covered_s` is compared only with `span_wall_s`, never with a monotonic `span_s`
  ([C56](#c56-coverage-completeness)); an older summary without `span_wall_s` is compared
  with `span_s` under C56's allowance. The coverage check uses `covered_s` only: edge
  seconds count toward nothing. A window with no counted interval is never covered,
  however short. Otherwise a window of 2 s or more (by `span_wall_s`, else `span_s`) is
  short when `covered_s < 0.8 × that length − 1`. Either makes the verdict inconclusive.
- `reordered_unread_s`: seconds of every interval whose receive count or order counter is
  not known: a counter gap, a clock-stepped interval, an interval with no measured length,
  or a lab that did not record order counters yet. It is null when one of them has no
  measured length; the order judge is then inconclusive.
- `peak_inflight` uses readings taken at an instant inside `(from, to]`, never from a
  stepped point. The backlog fields
  use backlog observations by their own read times
  ([C28](#c28-backlog-observation-provenance)): a point counts only when its
  `backlog_from` and `backlog_to` both lie inside the window (closed at its start where
  the window is, as below), and each `backlog_gen` once. `backlog_readings` counts those
  distinct generations. `backlog_start_t` and `backlog_end_t` are the first and last one's
  `backlog_to`, with `backlog_start_from` and `backlog_end_from` their `backlog_from`.
  `backlog_undated` counts points whose `t` is inside the window with a backlog but without
  read times (older records); they are not used. The backlog verdict needs
  `backlog_start_t` within 3 s after `from` and `backlog_end_from` within 3 s before `to`.
  `backlog_precise`
  ([C27](#c27-backlog-precision-per-point)) is over those points: `true` only when every
  one was precise, `false` when any was the broker's estimate, else `null`. The backlog
  verdict is inconclusive unless it is `true`, and words the figures "about N, estimated by
  the broker" or "N (precision unknown)".
- `publish_ms`: publish latencies sampled uniformly (at most 20,000 a window, each kept
  with its time). For the whole window `n` is every one acknowledged in it; for a cut
  window (below) `window` gives its bounds and, once sampling has dropped values, `n` and
  `max` are `null` (how many fell in the sub-window is not known).
- `partition_silence`: the longest time one partition went without a publish
  acknowledgement inside the window, from the partition's ack times across all its ledgers
  (`ack_seconds_partition`). An older record without them falls back to the per-ledger
  `ack_seconds`; there, a ledger's gap overlapped by another ledger's span of the same
  partition is only an upper bound, since an ack on the other ledger may split it.
  `{s, s_max, exact, partition, from, to, ongoing, lead_not_judged, rule}`. `s` is a lower
  bound; `s_max` is the most it can be; `exact` is `s == s_max`. A gap is clipped to the
  window; one still open at its end is `ongoing`. A partition is judged from the start
  only when it was acknowledged within 5 s before it; otherwise from its first ack inside,
  and it is listed in `lead_not_judged` if that first ack came after the start. Sends are
  not recorded per partition, so a gap says no ack arrived, not that a send waited. `null`
  when no partition qualifies or some ack times were not kept.
- A window that never started has `from: 0`.

The `during` window, for a workload change, runs from when the clients run with the new
settings to the restore or the reconciliation that precedes it, whichever is first. For a
fault the ops helper reads back, it is the fault's verified window `[verified_from,
verified_to]` (below), never the requested one, and every fault-dependent judge and early
stop uses it; where nothing was verified it is empty, at the injection. That window is
closed at its start: the read-back completing at `verified_from` itself observed the fault
in place, so evidence dated at that instant counts (`fault_effect.assumption` says so). Nothing seen while
recovering counts toward what the fault did. `measurements.during.basis` says which window
the numbers are from: the verified window (with the assumption it rests on), or, without
coverage, the requested window (injection to restore), shown only as the workload's own
behaviour and never as the fault's effect.

**Fault effect.** For a fault experiment, `fault_effect` compares the requested lifetime
(`requested`: injection to restore) with what the ops helper's read-backs verified. Each
fault is one instance (`per_label[label].instance`: `{id, since, incarnation}`). `id` is the
helper's instance id ([C15](#c15-fault-instance-id)), taken from the injection's reply, else
from the first listing with an id after the helper answered. A listing or history entry is
joined to the instance only when it carries the same id; a label, a start time or an
incarnation alone joins nothing. When the injection's reply or the first listing gives no
id, `unidentified` says so, nothing is joined, and the fault is not covered. Each instance
is judged on every read-back any listing showed and on its ended record in the helper's
history (same label and id), which the run
reads with every command (`/faults?commands=1`) when it evaluates; `history` says whether
that read worked ("read", "not read: <why>"; `null` before it is asked).

A read-back is a point in time: a single one establishes nothing. A label's coverage is a
run of at least two consecutive read-backs that found it in place (`ok: true`), no two more
than 25 s apart (from one's completion to the next one's start) and with no gap the helper
reported between them. Its `verified_from` is the completion of the first, its
`verified_to` the start of the last; `points` are their starts, `max_step_s` the largest
spacing. Between consecutive read-backs the fault is assumed, not measured, to have stayed
in place: `assumption` says so, and the verdict lists it as the item "assumed between
read-backs". Coverage ends at the first read-back that said the fault no longer held (`ok:
false`) or could not be read (`ok: null`), at a reported gap, and where a fresh fault list
read after the helper answered the injection no longer listed the instance or listed it not
active. A gap that says older read-backs were dropped voids coverage before it
(`dropped_before`). A fault the helper ends on its own timer (the `zk` outage) is accepted as
ended, not cut, only when its history entry says `ended: "expired"` (`ended`, `ended_how`);
its absence from the list is not enough. A read-back counts only when it both started and
completed inside the run's window (after the injection, by the restore), and completed no
later than the fault list that showed it (or the history's `read_at`). One still under way
at the restore brackets nothing. One dated after its list is not counted
(`rejected_future`).

`verified_from` and `verified_to` of the run are the intersection of every label's
coverage, never the union. `covered` is true only when that intersection exists and starts
no later than 25 s after the injection; otherwise `why` says why. `bad` is the first
read-back, gap or listing that ended a label's coverage, with a `detail` such as "no
read-back for N s". `cut`: where the `during` window ends: `verified_to`, or the injection
when nothing was verified. A verified window shorter than 2 s makes the verdict
inconclusive. Without coverage the run is inconclusive and reports the workload's own
measurements over the requested window, labelled as such.

**Evidence and windows.** Evidence counts only when all of its reads fall inside the window:
a ledger read that started (`ledger_read_started`) before a window edge and completed after
it decides nothing. Recovery is judged only from readings taken after the restore. A broker
target must be named `broker-N` and bound to that compose container by the rule of
[C9](#c9-docker-identity): the run reads `broker_identity` in the lab's reading and
otherwise refuses with the lab's `why`. A bookie target must be named `bookie-N` and be
bound the same way, from `bookie_identity`; a reading without it gives no binding, and the
run refuses ("the lab's reading has no Docker identity for it").

**Run checks** that name a reading ("partition inventory read", "the open ledger of every
partition it owns read", "every partition's backlog read", "readings taken after the
restore") are met only by a reading that is fresh and error-free; one that cannot be read is
not met.

Observations are placed by when they completed: an admin, ZooKeeper or ledger reading by
its `at`, a registration by `regs_at`, a probe by `done`, an ack by `ack_seconds`, and
ZooKeeper process-down evidence by its read-back's `read_back_at`. An observation completed
at the instant of a window's start belongs before it, except in a fault's verified window,
which is closed at its start (above); an unknown time is in no window.

**Ownership evidence** ([C26](#c26-ownership-evidence)) decides the owner wherever a run
needs one: handovers, owner moves, preconditions and recovery.

## Cross-component rules (C9 to C57)

### C9. Docker identity

Ops `/versions` gives each container `ips`, `id` and `inspected_at` (above). The lab counts
a broker as resolved only when all of these hold: its address resolves, on the latest
attempt, to a compose broker name (`<project>-broker-N`, or `-N-1`) that is the broker's own
label (a last-known name, a raw address or an ambiguous one is not resolved); the latest
successful `/versions` read has an inspection age of at most 30 s
([C20](#c20-docker-identity-aged-by-its-inspection)); it lists
exactly one container of that name, with an id, running; and that container's `ips` contain
the broker's advertised IP. `Lab.reading()` carries `broker_identity: {name: {"resolved":
bool, "container": str|null, "container_id": str|null, "inspect_age_s": number|null, "why":
str}}`, with `broker_resolved:
{name: bool}` kept as its mirror, and `broker_ids: {name: id}`. A run refuses to target, or
to pick by number, a broker that is not resolved, and its refusal says
`broker_identity[name].why`. The page does not show broker identity, so it shows no `why`.

### C10. Fault instances and their check history in runs

A fault instance is identified by its instance id ([C15](#c15-fault-instance-id)); `label`,
`since` and `incarnation` describe it. A run never splices two instances of one label, and an
observation without an id is joined to nothing. `Lab.reading()` carries `faults_incarnation`, the ops incarnation from the same
`/faults` reply as `faults`. A run consumes each fault's full `checks` and `check_gaps` from
`/faults` and history: a failed check, a gap other than dropped history, or a fresh listing
without the instance (or with it not active) ends coverage there, and dropped history (a
`check_gaps` entry saying older read-backs were not kept) voids coverage before it. A fault
that ends itself (the `zk` outage's timer) is accepted as ended only from a history entry
whose `ended` is `"expired"`, never from its absence from the list. Coverage needs at least
two consecutive in-place read-backs no more than 25 s apart (see
[Fault effect](#windows)).

### C11. Atomic generations

Each lab source publishes its value, its read's start and completion (wall and monotonic)
and its error together, as one immutable generation, under one lock; the admin source's
cluster publication is part of its generation, never published apart from its `read_at`.
`sources_view()` and `reading()` read one generation per source under one lock acquisition,
and DNS enrichment uses only data captured with it. Derived facts are built from the
generations captured in that same reading: bookie facts from the registry and port
generations ([C18](#c18-bookie-facts-from-their-own-generations)), Docker identity from the
versions generation ([C20](#c20-docker-identity-aged-by-its-inspection)). A frame works the
same way: its cluster reading, `zk`, `internals` and the clients' `assigned` are derived from
the generations it captured, never from a newer live one. Each `sources` entry carries its
`read_started` and `generation`; `Lab.reading()` and every frame carry `generation:
{source_name: int}`.

### C12. Per-member and per-client freshness in runs

`reading()["zk"]["members"]` keep each member's `read_at` (completion of the reply its
serving comes from, see [ZkMember](#internals)), `error`, `serving` and `process_down`;
`reading()["clients"]` entries carry `conn_read_at` (wall completion of the last connection
observation), `conn_read_age_s` (its lab-monotonic age at the reading's capture) and
`conn_err`. In preconditions and recovery a run counts a member as serving
only from its own error-free read within the zookeeper source's limit at the reading (and,
for recovery, completed after the restore); unknown, stale, failed or process-down is not
serving. Process-down evidence counts only while it is current: `current` is true and its
`read_back_mono_age_s` (the lab's monotonic age) is within `max_age_s`. Its `read_back_at`
is the helper's wall clock: it places the evidence in a window, never decides its
freshness. The evidence is dated by `read_back_at`, never by the reading that carried it.
It counts a client as connected only from an error-free observation no older than 6 s (and,
for recovery, made after the restore).

For the `zk` fault, the precondition and recovery, a run works from these members' own
evidence, never from the lab's composite `up`. The precondition needs every member serving
by its own read, which is itself a quorum. The recomputed quorum holds when a member read in the window answered serving as leader
or standalone, or a majority answered serving. It is lost when so many members were
observed not serving that the rest cannot form a majority. Otherwise it is unknown.

These ages are the lab's monotonic ages when the reading carries them (a member's
`read_age_s`, a client's `conn_read_age_s`; [C51](#c51-reading-ages)). Only when the field
is absent (an older lab) is the age the difference of two lab wall stamps: the reading's
`t` and the member's or client's `read_at`. A present age that is null or not a number is
not known, so not fresh, and is never rebuilt from wall stamps. A negative age is never
fresh ("dated N s after the reading (the clocks disagree)"). A source that is `failing` (its
latest read failed, so its value is an older read's) is not fresh either.

### C13. Integer counter deltas

Each series point carries `counts`: the exact integer delta of every counter (`acked`,
`errors`, `recv`, `recv_errors`, `dups`, `ooo`, `reordered`, `dup_reordered`,
`redelivered`) over its interval. A point with a `gap` has every count null. `dt` is not
rounded. Rates are `count / dt` to 6 significant digits (`logic.rate_of`), so a nonzero
count never shows as a zero rate. Totals in runs add `counts`, never rate × `dt`. `counts`
also has `unclassified` ([C31](#c31-classification-coverage)), which has no rate: `counts`
no longer has exactly the keys of the rates. A point
from an older record without `counts` is rebuilt from its rates, rounded once, and the
summary sets `approx: true` ("about N"). A total is null when nothing was counted.

### C14. Identity versus label

The observer labels a broker or bookie whose address no longer resolves
`"<name> (last known)"`. That is the same node under another label. Every comparison, key
and set membership uses the name without that suffix: `logic.base_name` in runs, and
`baseName`, `sameNode`, `hasNode` and `nodeGet` in the page. Bookie boxes are keyed by that
name. The label is only displayed. The cluster carries `broker_names` and `bookie_names`
(label → id) so a label can be mapped to its node.

### C15. Fault instance id

Each fault the ops helper injects gets an immutable `instance`, `"<incarnation>:<n>"`, never
reused. It is kept with the fault (and in the state file) until the fault ends, and then in
its history entry. It appears on the fault view, history entries, `/restore` replies and
results, `process_down`, and the compact readings' `fault_obs`. A failed injection's 502
reply names it too (`instances` for an outage), and the lab passes `instance` and
`instances` on with the error; a run binds its restore to it. A fault from an older state
file without one keeps none. Runs
join observations to a fault only by equal ids; a missing id joins nothing
(`per_label[label].unidentified`).

### C16. Expected container id

`/fault` and `/op` `stop`, `kill`, `pause`, `unpause` and `start` accept `expect_id`: the
full id (64 lowercase hex digits) of the container the caller means. The helper inspects
the target first. If the id differs, or the container is gone, it does nothing and answers
409 `container changed: expected <short id>, found <short id|missing>`, with `commands` and
`mutated: false`. An outage (`zk`) ignores it. Faults and history entries carry the
`container_id` acted on. The lab forwards `expect_id`. A run sends it for a broker or
bookie target, from the `container_id` the lab bound it to (`broker_identity` or
`bookie_identity`).

### C17. TCP probe outcome

`logic.port_probe` makes one TCP connect to a bookie's data port. `open` is `true` when it
connected, `false` only when the connection attempt was refused (`ECONNREFUSED`), and
`null` otherwise, with the error (a timeout, a DNS failure, an unreachable network). A
refusal is an outcome only: whether anything listens on the port, and why it was refused,
are not established (an iptables REJECT with a TCP reset refuses too, while the bookie may
still listen). Any other failure says nothing about the port. The bookie facts carry this
as `reachable`, `reachable_err` (the probe's reason), `port_read_at` and `port_age_s`;
`port_err` is the port source's own read error only.

### C18. Bookie facts from their own generations

`bookie_facts_of` builds each bookie's facts from the registry and port generations
captured in the same reading ([C11](#c11-atomic-generations)). `registered` comes from the
registry generation, and is null unless it is current and its latest read succeeded;
`rw_read_at`, `rw_err` and `rw_age_s` give that read's completion, error and monotonic age.
`reachable` comes from the port generation (C17), and is null when the probe failed, is
older than the port source's limit, or is a probe kept after the port source's latest read
failed. A run keeps them as `bk`: `[registered, rw_read_at, rw_err, reachable,
port_read_at, port_err]`, a fact with an error or no time kept as unknown. A frame's bookie
facts are built from the registry and port generations that frame captured, never an
earlier admin pass's copy. The page validates each fact by its own error and its own
source's age limit; an errored or stale fact is unknown, with its last value as history. A
bookie is drawn unless it is both `registered: false` and `reachable: false`; unknown is
never filtered out, so a failed read never makes a bookie gone.

`reading()["bookie_identity"]` is keyed by bookie label, with the same shape and rules as
`broker_identity` ([C9](#c9-docker-identity)).

### C19. Partition-to-bundle mapping provenance

Each partition carries `bundle`, `bundle_lookup_at` (when its latest successful lookup
completed), `bundle_read_at` and `bundle_err`. A partition's hash never changes, so a bundle
still listed by this pass's bundle-ranges read still contains it: `bundle_read_at` is the
later of the lookup and that ranges read when there is no error. `bundle_err` is null only
when the partition's latest lookup succeeded and this pass's ranges read lists its bundle.
Otherwise the mapping is not current evidence: `state` is `unknown` and `owner` null, and
`last_owner` is kept for display only. The page shows the ownership as unknown and dims the
partition's mark on the ring.

### C20. Docker identity aged by its inspection

Ops `/versions` gives each container `inspect_age_s`: how old its inspection was when the
helper built the reply, on the helper's monotonic clock. The lab ages an identity as
`inspect_age_s` plus the time since it received that reply, on its own monotonic clock, and
binds a broker to its container only when that is at most 30 s. A container without
`inspect_age_s` is of unknown age and never binds. `broker_identity` carries the age as
`inspect_age_s`. The Docker identity lives in the versions generation; `docker` and
`docker_err` are removed from `meta.versions`.

### C21. Backlog precision

A broker reports its subscription backlog exactly only when its
`exposePreciseBacklogInPrometheus` is `true`; otherwise it is an estimate. The lab reads the
setting from each broker's runtime configuration. The setting is not dynamic, so a reading
holds while the broker's process start time (from its `/metrics`) stays the same. It is
re-read every 60 s and retried 5 s after a failure. Each partition carries
`backlog_precise` for the broker that gave its backlog. The cluster and each series point
carry `backlog_precise`: `false` when any backlog shown came from a broker that estimates,
`true` when every one came from a broker known to be exact in this pass, else `null`. The
cluster's `backlog_precision` says why it is not exact. The page marks such a backlog with
"~" and "an estimate" or "precision unknown".

### C22. Mutated

Every error reply to a POST to the ops helper carries `mutated`:

- `false`: no command that can change a container ran, and no fault the request listed is
  still listed. Read-only commands (`docker inspect`, `ps` and other reads) do not count.
  Validation refusals, the expected-container 409, a barrier and a busy helper are `false`.
- `true`: a command that can change a container ran to completion with exit 0. It may have
  been undone since; the error says.
- `null`: the helper cannot say. Such a command ran but failed or timed out, or a fault the
  request listed stays listed for the watchdog to revert.

A failed `RestoreResult` carries its own `mutated`, judged only from what ran for that
fault. The lab takes the helper's `mutated` into its own outcome
([C29](#c29-lab-side-mutation-outcome)) on every forwarded error, `null` when the helper was
unreachable or its reply unreadable. An intervention counts as refused only on the lab's
`mutated: false` (C29). A run counts a failed injection as refused only on `mutated: false`;
otherwise it restores the instance the helper named and verifies the target, and without
an instance it sends no restore ([C23](#c23-restore-by-instance)).

### C23. Restore by instance

`POST /restore` takes an optional `instance` ([C15](#c15-fault-instance-id)) with `what` and
`n`; `instance` together with `all` is a 400. The helper decides under the target's lock:

- the active fault there is that instance: it is reverted, 200 `{"message", "instance",
  "restored": true, "commands"}`;
- that instance has already ended (its history entry holds it): nothing is done, 200
  `{"message", "instance", "restored": false, "ended_how", "ended_at", "active_instance",
  "commands"}`;
- otherwise: 409 `fault instance changed: expected <i>, found <j|none>`, nothing done,
  `mutated: false`.

Restore-all binds each fault to the instance listed when the restore began. The lab
forwards `instance` and passes a 200 through whole. A run sends the instance its injection
named (from the reply, or from a failed injection's error) and keeps what happened in
`recovery.restore`. A 409 instance-changed is reported and not retried. A restore by label
alone is never sent: it would revert whatever fault holds the label then. Without an
instance to bind to, the run sends no restore (`recovery.restore.sent: false`), and its note
says "cleanup not bound to an instance: left to the ops helper's own timer (the fault's
watchdog)" and what the next reading showed on the label. It does not act on a fault it
finds there.

### C24. Session timeout

Each broker's runtime configuration (`GET admin/v2/brokers/configuration/runtime`, read with
the backlog setting of [C21](#c21-backlog-precision), and kept for the same broker process)
gives the ZooKeeper session timeout it requests. The key is
`metadataStoreSessionTimeoutMillis`, or `zooKeeperSessionTimeoutMillis` when that is above
0, as Pulsar 4.0.14's getter decides. A missing, non-integer or non-positive value gives no
timeout, with the reason.

`session_timeout` (seconds, the ring's scale) has `session_timeout_source`:

- `"broker"` when at least one broker gave a value and every broker that gave one gave the
  same value from the same key. `session_timeout_key` names the key and
  `session_timeout_read_at` is the oldest of the agreeing reads.
- `"assumed"` otherwise: the lab's `SESSION_TIMEOUT` (default 30), with key and read time
  `null`.

`session_timeout_err` says why some or all brokers gave no value, or that they disagree. The
cluster carries these as `session_conf`; Meta carries the latest. This is the timeout the
broker requests. ZooKeeper negotiates the actual timeout and decides when a session
expires; neither is observed. The page labels the value "configured session timeout (broker config KEY,
read AGE)" or "assumed (lab setting), not read from the cluster", and adds that when a
session expires is decided by ZooKeeper and not observed here.

### C25. ZooKeeper connection state

The ZooKeeper view keeps `regs_at` as the dump's completion. Connection state from `cons`
has its own fields: `conns_read_at` (the earliest successful `cons` completion),
`conns_started_at`, `conns_member` and `conns_err`; each registration and registry entry
carries `connected_by` and `connected_at` when `connected` is true: the member that listed
it and that member's own read's completion. `connected` is false only when every member's
list was read, dated by `conns_read_at`; otherwise it is null. A member whose list was not
read for any reason, one that said it is not serving included, leaves absence unknown. The
dump's own connections listing is a separate evidence path: it is only checked, and never
sets `connected`. `false` is not evidence of a disconnection
([C34](#c34-connection-absence-over-a-span)). The page dates each session by its own
evidence and, when that is not current, says "connection unknown now; last …". See
[Zk](#zk).

### C26. Ownership evidence

Partitions carry `claim_err` and `lock_err` beside `claim_read_at`, `lock_read_at`,
`bundle_read_at` and `bundle_err`. Routes in samples and traces carry `owner_read_at`,
`owner_error`, `claim_read_at`, `claim_err`, `lock_known`, `lock_at`, `lock_read_at`,
`lock_err`, `lock_last`, `bundle`, `bundle_read_at` and `bundle_err`. Compact run
partitions append `claim_err`, `bundle_read_at`, `bundle_err`, `backlog_precise` and
`lock_err`.

`lock_err` keeps the latest dump read's failure even when the dump kept from before is
young: then `lock_known` is false, and that dump is history only, in `lock_last` with its
own `read_at`.

One policy decides whether an owner is known at an instant t. All of these must hold:

- the claim is error-free and was read no more than 6 s before t;
- the lock is known, error-free and was read no more than 6 s before t;
- the bundle mapping is error-free and was read within the admin source's max age.

A time after t is not fresh. Runs use this for handovers, owner moves, preconditions and
recovery. The page uses one check of the same parts, with the same limits, for the map,
samples and traces.

### C27. Backlog precision per point

Each series point and each compact run partition keeps its own `backlog_precise`. A run's
window summary carries `backlog_precise` over its backlog points: `true` only when every one
was precise, `false` when any was an estimate, else `null`. The backlog judge is
inconclusive unless it is `true`, and words the figures "about N, estimated by the broker"
or "N (precision unknown)". The page draws each chart point with its own precision (a
stretch touching an imprecise point is dashed, marked "~" in tooltips and the legend), and
a chip with its partition's own. The run evidence table says "about N, estimated by the
broker", "(precision unknown)", or "(precision not recorded)" for an older record.

### C28. Backlog observation provenance

A series point repeats the latest admin generation's backlog every second. Its `t` is when
the lab measured its counters (`published_at`, when it was published, can be later), and
neither is when the backlog was read. Each point that carries `backlog` also
carries `backlog_from` and `backlog_to` (wall: the oldest and newest `stats_read_at` of the
partitions it sums) and `backlog_gen` (the admin generation number it came from). All
three, and `backlog_precise`, are null when `backlog` is.

A run selects backlog evidence by those times: a point counts in a window only when
`backlog_from` and `backlog_to` both lie in it (closed at its start for a verified window),
and each `backlog_gen` once. `backlog_start_t` and `backlog_end_t` are `backlog_to`, with
`backlog_start_from` and `backlog_end_from`; `backlog_readings` counts distinct generations;
`backlog_undated` counts points without read times. The backlog judge needs the start's
`backlog_to` within 3 s after the window opens and the end's `backlog_from` within 3 s
before it closes, so every partition read of the end total falls in that span.

The page's chart tooltip says "read <age> ago" from `backlog_to`, with the span when
`backlog_from` differs and the admin generation; the legend gives that age when it is more
than 2.5 s old. The run evidence table gives the start and end read times.

### C29. Lab-side mutation outcome

The lab's change handlers (`/api/workload`, `/api/action`, `/api/ops`, `/api/fault`,
`/api/restore`, `/api/reset`, `/api/unresolved/ack`) mark in their own code when validation is over and something may change
(`change_begins`: before anything is sent, any of the lab's state changes, or producers
pause) and when the lab has changed something (`change_made`: a mutating admin call Pulsar
accepted, its own state changed, or producers paused). An admin call counts as made once
Pulsar's status accepts it, before its reply is decoded, so an unreadable reply after an
accepted call is still `true`. The ops helper's own word is taken from its error reply
(C22).

Every error reply of these handlers carries `mutated`:

- `true` when the lab changed something, or the helper said `true`;
- `false` when it failed before the begin mark, or the helper said `false` and the lab
  changed nothing itself;
- `null` otherwise.

The status says only the kind of error: 409 `Busy`, 400 a validation error, 502 a
`RuntimeError`, 500 anything else. It never decides `mutated`. A handover refused (`Busy`)
after the producers were paused is `true`, so its intervention is "failed"; a lifecycle
change refused (`Busy`) before any change is `false`, so it is "refused". An intervention is
"refused" only when `mutated` is `false`, never from the exception or the status.

The page words a failed request from the reply's `mutated`, never from its status: `false`
"nothing was changed", `true` "it changed something, then failed", `null` or missing
"whether anything changed is not known". A request that got no reply (the fetch was
rejected: it may still have reached the lab) and a success whose reply cannot be read are
both `mutated` unknown, and the page says "whether anything changed is not known", never a
bare "Failed to fetch". A 409 whose error is an instance mismatch is named as that, not as
another change in progress. An intervention reads "refused, nothing done" only when its
record kept `mutated: false`; a record saved as refused without it reads "refused (whether
anything changed is not recorded)".

### C30. Longest stall vs tail stall

For publish and consume (`<p>`), a window summary gives the longest stall, `<p>_stall_s`,
with `<p>_stall_from` and `<p>_stall_to` (wall), and `<p>_stall_ongoing`, true only when
that same stall reaches `counted_to`. The stall still running at `counted_to` is
`<p>_stall_tail_s` (0 when none), with `<p>_stall_tail_from` and `<p>_stall_tail_to`. Of two
equally long stalls the later counts as the longest.

The page shows the longest stall with its span, "ongoing" only when that stall reaches
`counted_to`, and a tail stall apart. It calls the tail "different" only when
`<p>_stall_tail_separate` is true ([C40](#c40-stall-continuity-across-gaps)) and both
lengths are exact ([C36b](#c36b-tail-stall-coverage)). A record from before this split has no tail
field: the page then says a stall was ongoing without tying it to the longest one.

Where some intervals' pending work was not known (see [Windows](#windows)), or their
counter was not ([C36](#c36-stall-counter-coverage)), `<p>_stall_lower_bound`,
`<p>_stall_unknown_s` and `<p>_stall_counter_unknown_s` say so, and `<p>_stall_s`,
`<p>_stall_ongoing` and `<p>_stall_tail_s` can be null, meaning not known. The page shows
"≥N (a lower bound: …)", or "not known (…)" when no stall was established, and says when the
ongoing or tail stall is not known.

### C31. Classification coverage

The anomaly classifier checks a delivery for duplicates and order only when it belongs to
the current epoch, to a conversation the epoch knows, and to an epoch still within its
accounting limit. Every other delivery is received (counted in `recv`) but not checked.

- Each series point's `counts.unclassified`: the deliveries of the interval not checked
  (untracked, foreign-epoch, unknown-conversation and unreadable-payload deliveries). An int, or null when
  coverage is not known (with `gap`). It has no rate key.
- The point's `anomalies_lower_bound`: true when `unclassified` > 0. Then `dups`, `ooo`,
  `reordered` and `dup_reordered` (counts and rates) are lower bounds.
- Each client's `unclassified`: the same count over the client's counters.
- Runs: a window summary carries `unclassified`, `unclassified_unknown_s` and
  `anomalies_lower_bound`. `unclassified_unknown_s` and `reordered_unread_s` include the
  intervals whose receive count is unknown (a counter gap, a clock step). The order judge
  never concludes "none" without complete classification over the window: it says "at least
  N; M deliveries not checked", and it also needs no hole in the window
  ([C42](#c42-anomaly-coverage-includes-holes)); with only the window's ends uncounted it
  concludes about the counted intervals only ([C44](#c44-window-ends-are-holes)).
- Page: one rule covers every anomaly total: the charts (dashed lines, "≥" in tooltips and
  legends), the anomaly lane, the clients table, the delivery tiles
  ([C31b](#c31b-delivery-card-coverage)), a saved run's window totals and verdict
  measurements ([C38](#c38-coverage-on-verdict-measurement-items)), the reconciliation
  findings and its run-window counts. Unless coverage is complete, a total shows as "≥N
  (M deliveries not checked)", "whether every delivery was checked is not known" (null), or
  "classification coverage not reported" (an older lab or record). A bare 0 is never shown
  then. Window totals also count `unclassified_unknown_s`, and the order totals
  `reordered_unread_s`; a total rebuilt from rates reads "about N, and a lower bound (…)".
  The evidence table has a row "deliveries not checked for duplicates or order".

### C31b. Delivery-card coverage

`meta.delivery` (and a reconciliation report's `totals`) carries the epoch's lifetime
coverage: `unclassified` (deliveries of the current epoch not checked for duplicates or
order), `unreadable` (deliveries whose payload could not be read; they count in `recv` and
`unclassified`), and `classification_complete` (true only when `unclassified` is 0). When it
is false, `dup_deliveries`, `reordered` and `dup_reordered` are lower bounds: the page's
delivery tiles show "≥N (M deliveries not checked)", and without these fields (an older lab)
"classification coverage not reported". A reconciliation's findings take the report's own
fields; failing those, an incomplete accounting means unchecked deliveries; failing that,
on the live card, the same epoch's current coverage when it is complete (the count only
grows). `unclassified` includes foreign deliveries, which cannot be this epoch's duplicates
or reorders, so the "≥" is conservative then.

### C32. Frame age at send

Every SSE message and every `lab-error` event carry `age_s`: lab-monotonic seconds from the
measurement of the frame the message carries last (its `age_seq`,
[C35](#c35-delivery-cursors)) to when the message was written, any delay before publication
included; null before the first frame. The measurement is captured together with the
message, and the age is taken after the message is serialized, so a tick that publishes
while the message is being written never lends it its age. A retained frame sent again (on
reconnect, or after a stalled tick) carries its true age. `/api/state` carries `t` and
`age_s` from its own capture, also aged after serializing. Transport delay after the write
is not included.

The page's present is anchored on the frame `age_seq` names: its `t` + `age_s` + the local
monotonic time since that message arrived. A newer frame by cursor (C35) re-anchors the
present even when its `t` is earlier (the lab's wall clock stepped back). The same frame
sent again only adds age: the page takes the larger of its running estimate and the new
`age_s`, so it never shows less age than an `age_s` it was sent. Network delay is not
measured, so every age the page shows is a lower bound by that delay.

A message without `age_s` (or with null) makes freshness unknown: the page is never live,
admits no reading as current, does not animate, and shows the transport (connected,
connecting, disconnected) apart from freshness. Replayed frames are not affected.

When freshness becomes unknown or stale (no newer frame within the page's limit), pending
live work is cancelled, the dots, effects and flashes on the map are cleared, and no
animation callback runs. The page checks this on every message, every animation frame and
once a second. A trace schematic the user asked for keeps playing: it is a recorded
message's timeline, labelled as drawn, not observed. Apart from that labelled schematic,
nothing animates.

**Reading ages.** A frame carries lab-monotonic ages for readings the page would otherwise
age by subtracting wall stamps. Each is the seconds on the lab's monotonic clock from the
reading's own completion to the frame's capture, or null when unknown. The page's age of
the reading now is that plus the frame's age at the present (`T − frame.t`, with `T` as
above); a remaining time is the helper's value less that sum. `/api/state` carries the same
ages, measured at its own capture. The fields:

| field | the reading it ages |
|---|---|
| `cluster.faults_age_s` | the ops helper's faults reply, as the lab received it |
| `cluster.readings.<name>.read_age_s` | each admin sub-reading (a failed read keeps the last good read's time) |
| `cluster.inventory.read_age_s` | the partition-count read behind the inventory |
| `cluster.partitions[i].subs_generated_after_age_s` | the bound on the consumer-list snapshot's rebuild |
| `cluster.partitions[i].stats_read_age_s`, `.subs_read_age_s` | the owner's `/metrics` read and its broker-stats (consumer snapshot) read ([C51](#c51-reading-ages)) |
| `cluster.partitions[i].ownership_read_age_s`, `.claim_read_age_s`, `.lock_read_age_s` | the ownership pass, the claimant's own reply, the ZooKeeper dump (null unless `lock_known`) (C51) |
| `cluster.partitions[i].bundle_lookup_age_s`, `.bundle_read_age_s`, `.ledger_read_age_s` | the bundle lookup, the mapping (the later of the lookup and the ranges read), the newest ledger's metadata read (C51) |
| `cluster.bundles[i]` and `cluster.bundle_states.<range>`: `claim_read_age_s`, `lock_read_age_s` | a bundle's claim and lock reads (C51) |
| `cluster.zk.down_since_age_s`, `cluster.zk.unknown_since_age_s` | when no quorum, or an unknown quorum, was first seen |
| `cluster.zk.members_read_age_s` | the completion of the last member read of the latest pass |
| `cluster.zk.regs_age_s` | the registration dump |
| `cluster.zk.leader_stats_read_age_s` | the leader's mntr behind the ensemble-wide numbers (C51) |
| `cluster.zk.conns_read_age_s`, `cluster.zk.registry.conns_read_age_s` | the first completed connection-list read (C51) |
| each ZooKeeper member's `read_age_s`, `mntr_read_age_s`, `srvr_read_age_s`, `stats_read_age_s`, `ephemerals_read_age_s` (in `cluster.zk.members` and `internals.zk_members`) | that member's own reads (C51) |
| `cluster.zk.registry.read_age_s`, `cluster.internals.zk_registry.read_age_s` | the ZooKeeper registry read |
| `cluster.internals.bookies[i].state.read_age_s`, `.adds.read_age_s`, `.disk.read_age_s` | each bookie node reading |
| a bookie fact's `rw_age_s`, `port_age_s` | the registry read and the port read behind its read-only and port facts (they do not follow the naming pattern) |
| `quorum.read_age_s` | the ledger metadata the bookie lane's quorum came from |
| `clients[i].conn_read_age_s` | the client's connection observation |
| `clients[i].assigned_generated_after_age_s` | the oldest partition's snapshot bound behind a consumer's assignment (null unless every partition has one) |
| `cluster.zk.regs.<name>` and each `cluster.zk.registry` entry: `connected_age_s`, `conns_from_age_s`, `conns_to_age_s` | the list that listed the session, and the span of connection lists ([C54](#c54-registration-ledger-catalog-and-client-log-ages)) |
| `cluster.zk` and `cluster.zk.registry`: `conns_started_age_s`, `conns_from_age_s`, `conns_to_age_s` | the start of the first connection-list read, and the span (C54) |
| `cluster.internals.ledgers[i]`: `read_age_s`, `current_ledger_read_age_s`; each `ledgers[]` and `cursors[]` entry's `read_age_s` | the partition's ledger listing, its newest ledger's metadata read, each entry's own metadata read (C54) |
| `cluster.internals.ledger_coverage.listed_age_s` | the catalog's ledger listing (C54) |
| `cluster.internals.ledger_coverage.listing_failed_age_s` | the latest failed ledger listing, null when the latest succeeded (round 17) |
| `cluster.down_age_s.<label>` | when a broker's ownership read stopped answering ([C57](#c57-elapsed-durations-are-monotonic-or-shown-as-start-times)) |
| `cluster.orphans.<label>`: `since_age_s`, `left_age_s`, `done_age_s` | a gone broker's silence, its leaving, and when all its bundles were owned elsewhere (C57) |
| `cluster.partitions[i].quorum.read_age_s` | the newest ledger's metadata read behind the partition's quorum (round 16) |
| `run.phase_elapsed_s`, `run.deadline_in_s` | the run in progress, from the runner's monotonic clock at the frame's capture ([C53](#c53-run-phase-distances-are-monotonic)); `run.snap_age_s` is 0 there from round 17 |

`cluster.sources.<name>.age` is likewise measured at the frame's capture. The lab keeps the
monotonic completion beside each reading (`read_mono`, `subs_generated_after_mono`,
`generated_after_mono`, `last_read_mono`, `down_since_mono`, `unknown_since_mono`,
`members_read_from_mono`, `members_read_to_mono`, `regs_mono`, `conn_mono`, and from round
15 a partition's `stats_read_mono`, `subs_read_mono`, `ownership_read_mono`,
`claim_read_mono`, `lock_read_mono`, `bundle_lookup_mono`, `bundle_read_mono`,
`ledger_read_mono`, a member's `read_mono`, `mntr_read_mono`, `srvr_read_mono`,
`stats_read_mono`, `ephemerals_read_mono`, the view's `leader_stats_read_mono` and
`conns_read_mono`, and a ledger entry's `read_mono`; from round 16 `connected_mono`,
`conns_from_mono`, `conns_to_mono`, `conns_started_mono`, `current_ledger_read_mono`,
`listed_mono`, a cursor's and a quorum's `read_mono`); these mean nothing outside the lab process. The transport from
the ops helper to the lab and from the lab to the page is not included, so an age is a
lower bound and a remaining time an upper bound by that much.

The page applies one rule to every reading's age, [C45](#c45-one-age-and-freshness-rule-on-the-page),
and the same age decides the label, the colour and whether the reading is admitted as
current. With a producer's `*_age_s` (the stamp's name with `_at` dropped and `_age_s`
added; a bookie fact's `rw_age_s`/`port_age_s`), the age is that plus the frame's age at
the present. A present age that is null, negative or not a number is unknown, never
current, and never rebuilt from the wall stamps ([C51](#c51-reading-ages)). Only without the
field is it the present minus the wall stamp. A Docker start time
and a fault's `verified_at` have no monotonic counterpart and are shown as times. A fault's
time left is `deadline_in_s` less the list's age (`faults_age_s` plus the frame's age, or
the faults source's own age without it); without them it is "time left unknown". An older
helper's `left` alone is shown unaged, as "at most N s left as listed"
([C50](#c50-monotonic-deadline-distances)). `until` is shown only as a clock time. A due
timer is said by [C47](#c47-overdue-faults) and C50.

### C33. Interval endpoints and clock steps

Series points carry `t_from` and `t_to` (wall) and `clock_step_s` = (`t_to` − `t_from`) −
`dt`: wall elapsed minus monotonic elapsed over the interval. `dt` stays the duration rates
are computed over.

- Consumers use `t_from`/`t_to` as the interval, and fall back to `t − dt` only for older
  points without them.
- runs: a point with a clock step over 0.5 s, or whose step cannot be computed, is
  attributed to no window. `clock_step_intervals` and `clock_step_unattributed_s` report
  those near a window as a gap.
- page: charts and the anomaly lane place a point over `[t_from, t_to]`. A point stepped by
  the runner's rule (`|clock_step_s|` or `(t_to - t_from) - dt` over 0.5 s, or a step that cannot
  be worked out) is not placed: lines break, its time is shown as uncovered,
  and a red mark's tooltip explains why. It gives the step as worked out (the worse of
  `clock_step_s` and the recomputed one, with its direction and size), or says that the
  step cannot be worked out, with no direction. A point with neither `t_from`/`t_to` nor a
  measured `dt` is unplaced too: not drawn, its time uncovered, never given a nominal
  one-second interval. "Not drawn" covers hover dots too. The values of an unplaced or
  stepped point can be inspected only in the tooltip and the legend, labelled "unplaced:
  interval not known" or "not placed in time: the wall clock stepped over its interval".

### C34. Connection absence over a span

`connected: false` keeps its rule: every member's list was read and none listed the
session. The zk view, the registry and each registration carry `conns_from` (the start of
the earliest successful `cons` read) and `conns_to` (the completion of the latest). The
lists are read one after another, so `false` means only "not listed in the lists read over
that span"; it does not establish a disconnection. The page says "not listed in the
connection lists read over [from–to]; whether it is connected now is not established", and
never "disconnected". Those lists count as recent only while `conns_from` is within the
limit and there is no `conns_err`. The registration-gone event says the same. An affirmative
`connected: true` keeps its member-specific `connected_by` and `connected_at`.

### C35. Delivery cursors

Every series point and every frame carries `inc` and `seq`. `inc` is the lab process's
incarnation, a string fixed when the lab starts (the same random id that starts its epoch
ids). `seq` is an int that rises by one per tick in that incarnation; a tick's point and
frame share it. Wall `t` stays the measurement time, but is never a delivery cursor: a
wall-clock step can hide or repeat points selected by `t`.

- `Lab.series_after((inc, seq))` returns `{points, inc, seq, cursor_reset}`: the retained
  points of this incarnation with a higher `seq`. For a cursor of another incarnation, or
  `inc` null, it returns every retained point with `cursor_reset: true`. `inc` and `seq`
  are the cursor to pass next. `Lab.series_since` takes the same cursor (points only), or a
  number for a query by wall time only.
- The runner starts at `(null, -1)`, takes points in delivery order, skips repeats, and
  moves to the reply's own `(inc, seq)`. It drops a point without a cursor and counts it
  (`capture` series `without_cursor`). A `cursor_reset` against a cursor of a known
  incarnation is counted (`cursor_resets`). Preconditions that look at the last few seconds
  fetch every retained point and filter by `t` themselves: a user query, not a cursor.
- The stream follows `seq` (see [GET /api/stream](#get-apistream)): an incremental message
  carries every frame and point after the last `seq` sent, or the newest again with the
  same `seq` when nothing is new. Each message carries `inc`, `seq` (of the frame it
  carries last) and `age_seq`. `/api/state` carries `inc` and `seq`.
- The page admits frames and points by `(inc, seq)`, never by wall `t`; a new `inc` resets
  its lists, and a backward wall step never drops a frame. Wall time is compared only when
  neither side carries a cursor (an older lab). The present follows
  [C32](#c32-frame-age-at-send): it is anchored on the frame `age_seq` names. When the
  message does not carry that frame, the page keeps its current anchor if it is that frame,
  else anchors the newest frame with its age unknown.
- Replay selects a frame by `(inc, seq)`, as do chart clicks (the clicked point's own
  frame, else the newest frame of its incarnation before it), the chart legend during a
  replay, and the map's recently seen nodes (`recent()`: the frames delivered up to the
  selected one). A chart or lane click first picks a point: the points whose wall time is
  within half a pixel of the nearest one share the position, taken in delivery order. A
  click picks the one after the replayed frame's own point, so repeated clicks step
  through them in delivery order; otherwise it picks the earliest delivered. When several
  share it, the tooltip says how many, which one a click replays (by delivery order and
  tick `seq`), and that each further click replays the next. Wall time is used only for labels and chart coordinates. A replayed frame
  that is no longer kept moves to the earliest kept later frame of its incarnation, else to
  the oldest kept frame. Only frames of an older lab without cursors are matched by `t`.
- HTTP filters by time stay on wall time for user queries: `/api/records` `since` and
  `until`, and the helper's fault history matched to a run by its start.

### C36. Stall counter coverage

A window summary carries, for publish and consume (`<p>`), `<p>_stall_counter_unknown_s`:
seconds of intervals in the window whose counter is not known (a counter gap, a clock step,
a missing count, no measured length), plus the uncounted time between two intervals (its
wall length, since it has no monotonic one). An interval with no measured length is
counted in `<p>_stall_unknown_len_n` instead, and makes `<p>_stall_counter_unknown_s` null:
its length is never taken to be one second. With `<p>_stall_unknown_s` (unknown work, [C30](#c30-longest-stall-vs-tail-stall)):

- `<p>_stall_lower_bound` is true only when a stall was established and either is above 0
  (or `<p>_stall_unknown_len_n` is);
- `<p>_stall_s` is null when no stall was established and there is such a gap;
- `<p>_stall_ongoing` is null when only such gaps, or gaps and segments joined to the
  longest stall only by gaps, follow it to the end;
- `<p>_stall_tail_s` is null when the last interval, or the stretch before it, is a gap.

When no interval of the window has a known `<p>` counter, the whole window is a gap: `<p>_stall_s` is
null and `<p>_stall_counter_unknown_s` is the sum of those intervals' seconds, never 0.
Every stall field is null only for a window with no interval at all (nothing selected is
not a zero stall).

The verdicts name both kinds of gap. The page's evidence table shows the counter-unknown
seconds as "N s of intervals whose acknowledgement count (publish) or receive count
(consume) is not known" beside unknown work, and `<p>_stall_unknown_len_n` as "N intervals
of unmeasured length whose … is not known". Any unknown seconds or intervals make even a
reported value "≥N", and a null value with unknowns reads "not known (…)".

### C36b. Tail-stall coverage

runs produces; the page consumes.

- A window summary carries `<p>_stall_tail_lower_bound` (bool): true when the tail stall
  was counted (`<p>_stall_tail_s` above 0) and an evidence gap (unknown work or an unknown
  counter) lies directly before it, so it may have begun earlier. `<p>_stall_tail_s` stays
  the counted seconds, and is then only "at least".
- No text compares the tail's length with the longest stall's ("shorter", "different")
  when either is a lower bound. The runner's verdict says "that stall ended; another stall,
  of at least N s" (tail a lower bound), "another stall, of N s" (longest a lower bound) or
  "a shorter one of N s" only when `<p>_stall_ended` and `<p>_stall_tail_separate` are both
  true ([C40](#c40-stall-continuity-across-gaps)). Otherwise it says "a stall of [at least] N s
  was still going …; only evidence gaps (…) lie between it and the longest one, so whether
  the longest stall ended or continued through the unknown interval is not known".
- The page never compares the two lengths when either is a lower bound; a tail that is
  one reads "a stall of at least N s".
- When every counter is unknown, see [C36](#c36-stall-counter-coverage): `<p>_stall_s` is
  null and `<p>_stall_counter_unknown_s` is the sum of those intervals.

### C37. Identity completeness for loss

The lab's ledger (`convo.py`) and reconciliation (`lab.py`) produce; runs and the page
consume.

- A reconciliation report, its `totals`, its `window` and `meta.delivery` carry
  `identity_complete` (bool): true only when every delivery of the epoch was identified,
  that is no delivery had an unreadable payload. A foreign delivery (an earlier epoch's, or
  an unknown conversation's) is identified, as foreign, and does not count against it.
- `drained` keeps its meaning: the transport drain finished.
- A `loss` finding ("were never delivered") and `lost` record flags need `drained`,
  `coverage.complete` and `identity_complete`, all true. Otherwise the finding is `missing`,
  "were not observed delivered; N deliveries could not be identified, so they may be any of
  these" after a drain, and the records are `unresolved` with the report's `why_not`.
- `processing.complete` is null when a delivery was unidentified, unless an identified
  message is known unprocessed.
- runs: the verdict says acknowledged messages "were not delivered" only when the drain
  completed and `coverage.complete` is true, and either `identity_complete` is true or
  nothing acknowledged is missing. Otherwise it says "Loss not established … not observed
  delivered", naming the unidentified deliveries. It tells "delivery accounting was not
  complete" (reported false) apart from "the report does not say delivery accounting was
  complete" (not reported). A measurement "every delivery identified" carries identity
  completeness: false when `totals.unreadable` is above 0, null when the report does not
  say. The same predicates reassess saved verdicts ([C39](#c39-saved-verdict-reassessment)).
- Page: it shows `why_not` whenever the verdict is inconclusive, drained or not. After a
  drain with `identity_complete` not true, missing messages are "not observed delivered",
  not established as lost, with the unidentified count. A `loss` finding needs `drained`,
  `coverage.complete` and identity complete each explicitly true; a missing or null value
  is a reason, never a pass ("whether the drain completed is not reported", "accounting
  coverage is not reported…"). Without all three the finding is qualified "not
  established as lost: <why>", the report adds "Loss not established: …", and the badge
  reads "? loss not established" when the loss is the only violating finding (with an
  `order` or `anomaly` finding it stays "violated", qualified). A `held` verdict that C41
  does not establish reads "? held not established", and "every acked message was
  delivered" is not stated. The processing statement says "every received message was
  processed" only when C41's processing predicate holds. Identity, loss, held and
  processing are decided by [C41](#c41-one-delivery-evidence-rule), which replaces the
  earlier per-renderer rules: zero unreadable deliveries without a flag is no longer read as
  identity complete.

### C38. Coverage on verdict measurement items

runs produces; the page consumes.

- A verdict measurement item for an anomaly count carries `lower_bound` (bool) and
  `unchecked` (int, or null when coverage is not known). The items are the reconciliation's
  four (out-of-order first deliveries, messages delivered more than once, messages
  delivered again after a later message, messages processed more than once) and the order
  judge's three (first deliveries after a later message, repeat deliveries after a later
  message, duplicate deliveries).
- `value` stays the counted number. When `lower_bound` is true, the item's note begins "at
  least N" and says what was not checked. A null `value` is never a lower bound.
- For the reconciliation's items, coverage is the report's: exact only when
  `totals.classification_complete` is true and `totals.unclassified` is 0;
  `unchecked` is `totals.unclassified` when above 0; a missing or inconsistent field means
  coverage is not known.
- The page shows such an item as "≥N (M deliveries not checked)" or "≥N (coverage not
  known)". For a record from before C38 (no `lower_bound`), it applies the right coverage
  to all seven kinds of row, and the older names of the same rows: the reconciliation's
  coverage to the reconciliation rows (and the older "out-of-order deliveries"), the
  `during` window's classification coverage to the order judge's rows (and the older
  "delivered after a later message of the same conversation"). When that evidence is not in
  the record (no reconciliation, a skipped one, no `during` window), the row shows "≥N
  (coverage not reported)". "duplicate deliveries" was a row of both judges in older
  records, so it is placed by where it stands. Directly after "out-of-order deliveries" it
  is the reconciliation's (the reconciliation always wrote its row there). After one of
  the order judge's rows in an `order` record, or in a record with no reconciliation (none,
  or a skipped one), it is the order judge's. Otherwise its judge is not clear, and it gets
  the less complete of the two coverages (one not known counts as less complete than a
  known count), with "which judge wrote this row is not clear from the record". It never
  borrows the complete coverage of the other judge.
- runs: with holes in the `during` window ([C42](#c42-anomaly-coverage-includes-holes)),
  the order judge's three items are `lower_bound` true with `unchecked` null, and their
  notes name the holes.

### C39. Saved-verdict reassessment

runs produces; the page consumes.

- Every `/api/runs` summary and every `GET /api/runs/{id}` record carries `reassessed`:
  `{"loss": "supported"|"not_supported"|"unknown"|null, "processing": the same, "order":
  the same, "why": [string], "rows": [object], "rules": "C56"}` (the loss and processing
  predicates are [C41](#c41-one-delivery-evidence-rule)'s; `order` and `rows` are
  [C49](#c49-saved-order-reassessment)'s; `rules` read "C37" before round 15, when there was
  no `order` or `rows`, "C49" in round 15 and "C55" in round 16). It is worked out from the record when it is served and never
  saved. The saved `verdict.text` is never rewritten: it stays the historical output.
- `loss` is null unless the saved verdict claims loss: text saying acknowledged messages
  "were not delivered" or "were never delivered", text saying sends "were not stored", or a
  measurement row named "acknowledged, never delivered…" or "acknowledged, not
  delivered…". "were not observed delivered" is not a claim. Otherwise, from the retained
  reconciliation report, by [C41](#c41-one-delivery-evidence-rule)'s predicates:
  - `supported`: the drain completed, `coverage.complete` is true and every delivery was
    identified, each explicitly, and every number the claim states equals the retained
    `window.acked_not_received`. Identity is not needed when that count is exactly 0 (no
    acknowledged message is missing, so an unidentified delivery cannot hide a loss);
  - `not_supported`: any of them is reported false (an unreadable count above 0 counts as
    identity false), a stated number differs from the retained count ("it says 7
    acknowledged messages were not delivered, but the retained report counts 0 not observed
    delivered"), or the claim is that sends "were not stored" (never measured);
  - `unknown`: any of them is not reported, the record keeps no report (or a skipped one),
    the report keeps no `acked_not_received` to check the number against, or the claim's
    number cannot be read ("its completeness prerequisites pass; the number it states could
    not be read, so it was not revalidated").
  The numbers checked are each "N acknowledged messages … were not (or never) delivered" in
  the saved text and the value of each loss measurement row; a row whose value is not a
  whole number cannot be read.
- `processing` is null unless the report's `processing.complete` is true. Then it is
  `supported` when C41's processing holds, `not_supported` when identity or accounting is
  reported incomplete, `unknown` when identity is not reported.
- `why` gives the reasons, in words, for anything not `supported`, and names any
  contradiction among the report's inputs. Order reasons (C49) follow the others and begin
  "its order claim (…)".
- The page shows, next to the saved verdict text (evidence view and result panel) and in
  the run-history row, "This saved verdict's loss claim (or claim that every received
  message was processed) is not supported under the current rules: <why>", or "… cannot be
  checked under the current rules: <why>" for `unknown`, and the same for the order claim
  (C49). The saved text follows under "As saved:". `null` and `supported` add nothing. A record or summary with a verdict but
  without `reassessed` reads "not reassessed under the current accounting rules"; it is never taken as
  supported.

### C40. Stall continuity across gaps

runs produces; the page consumes.

A counted run of stall intervals is a stall segment. Two segments with only evidence gaps
between them may be one stall that went on through the gap. Only a settling interval
(measured progress: the counter counted something; or measured absence of pending work)
separates two segments or ends a stall.

- `<p>_stall_ended`: true when a settling interval follows the longest stall; null when
  only gaps, or gaps and segments joined to it only by gaps, follow it; false when it is
  still going at the last interval (`<p>_stall_ongoing` true); null when no stall was
  established.
- `<p>_stall_tail_separate`: true only when a settling interval lies between the longest
  stall and a distinct tail; null when only gaps separate them; false when there is no
  distinct tail.
- No text says a stall "ended", or that "another" stall began, unless the matching field is
  true. Otherwise it says "whether it ended or continued through the unknown interval is
  not known".
- The page, for a tail with `<p>_stall_tail_separate` null, says "only intervals whose
  evidence is not known lie between it and the one above, so it may be that same stall
  continuing". A record without the field (from before C40) reads "this record does not say
  whether it is separate from the one above"; the runner's text for such a summary says
  "nothing recorded says whether anything measured lies between it and the longest one" and
  never "ended".

### C41. One delivery-evidence rule

The lab's ledger (`convo.py`) produces the inputs; runs (`delivery_evidence`), the lab
(`report_identity`, `loss_established`, which call it) and the page (`deliveryEvidence`)
apply the same predicates. `tests/c41_cases.json` is the shared table of cases (a report,
and the expected identity, loss, held and processing); both the runs tests and the page
tests check it.

Each predicate is explicit-true only: a missing, null or non-boolean field is never a yes.

- **identity**: false when any unreadable count (the report's `unreadable`,
  `totals.unreadable` or `window.unreadable`) is a number above 0, whatever a flag says;
  false when any `identity_complete` flag (report, `totals`, `window`) is false; true only
  when a flag says true and nothing says otherwise; else null. Zero unreadable without a
  flag is not true.
- **accounting**: `coverage.complete` true or false; else null.
- **drained**: the report's `drained` is true and its window does not say `drained: false`.
- **loss** established: drained, accounting true and identity true.
- **held** established: drained, accounting true and `window.acked_not_received` a number
  equal to 0. Identity is exempt only by that zero: an unidentified delivery cannot hide a
  missing message when none is missing.
- **processing** established: `processing.complete` true, identity true, and accounting
  not false.

Anything not established is said to be not established, with each failing reason.
Contradictory inputs are named as contradictory, and each resolves to the side that
establishes nothing: an `identity_complete` true beside an unreadable count above 0 (identity
false), flags that disagree (identity false), a report that says drained while its window
says not (not drained), and `processing.complete` true while accounting is false (processing
not established). The producer never writes such a report: every `identity_complete` of one
report comes from the same snapshot as its unreadable count, and `processing.complete` is
null while accounting is incomplete.

Uses: the live run verdict (`add_delivery`), the reassessment
([C39](#c39-saved-verdict-reassessment)), the reconcile phase's outcome (which needs
`drained` to be exactly true), the lab's `lost` records, and on the page the report's badge,
its loss qualifier, "held", the processing statement, a "Contradictory evidence:" line, and
the delivery card's identity tile.

The page's processing statement gives the processing predicate's own failing reasons (or
the report's "N received messages were not processed"); when processing is not
established it never makes a narrower affirmative claim such as "every identified delivery
was processed". The page names the same contradictions as runs: for every case of
`tests/c41_cases.json`, the page test checks its contradictions against the number runs
names, and checks the rendered statement for every reason.

### C42. Anomaly coverage includes holes

runs produces; the page consumes.

- A window summary's `anomalies_lower_bound` is true when `unclassified` is above 0;
  `unclassified_unknown_s` is above 0 or null; a point set its flag; `counter_gap_s` is
  above 0, or null unless `counter_gaps_n` is a number of 0 or below (absent or unusable
  counts as some); `edge_gap_s` is above 0, or present and null
  ([C44](#c44-window-ends-are-holes)); `unplaced` is above 0, or present and null; or
  `clock_step_intervals` is above 0, or `clock_step_unattributed_s` is above 0 or null.
  Deliveries in a hole were neither counted nor classified, and how many there were is not
  known.
- `counter_gap_s` is null when some gap's end is not known (it lies next to a point with no
  known start); it is never estimated.
- The order judge's C38 items from such a window carry `lower_bound` true and `unchecked`
  null, and their notes name the holes. Its verdict with holes and nothing out of order is
  inconclusive ("none first delivered out of order in the counted intervals, but the window
  has …").
- The page: every window total, anomaly or count, reads "(at least: …)" or "≥" with the
  holes named when the window has any. A hole field that is present but null is a hole of
  unknown size; a field an older record lacks adds nothing.
- runs (`window_holes`) and the page (`winHoles`) apply the same rule. The shared table
  `tests/c42_cases.json` (a window summary and whether it has a hole) is tested on both
  sides.
- Uncounted time at a window's ends is a hole too ([C44](#c44-window-ends-are-holes)).

### C43. Per-path counted cutoffs

runs produces; the page consumes.

- A window summary carries `publish_counted_to` (the end of the last interval whose `acked`
  count is known) and `consume_counted_to` (the same for `recv`), or null.
- `counted_to` stays, for older consumers; it is the publish cutoff.
- A stall's "ongoing at the last counted interval" wording uses its own path's cutoff, in
  runs and on the page. For a record without the per-path fields, the page dates a publish
  stall by `counted_to` and says the receive cutoff is not recorded for a consume stall;
  runs says "where that was is not recorded" when it has no cutoff for the path.

### C44. Window ends are holes

runs produces; the page consumes.

- A window summary's `counter_gaps`, `counter_gaps_n` and `counter_gap_s` cover every
  stretch of the window that no counted interval covers: between intervals and at its two
  ends. `between_gap_s` is the part between intervals; `edge_gaps` and `edge_gap_s` are the
  ends (see [Windows](#windows)). In records from before C44, `counter_gap_s` is the part
  between intervals only.
- Uncounted time at the ends is a hole ([C42](#c42-anomaly-coverage-includes-holes)): it
  makes `anomalies_lower_bound` true, and the order judge's C38 items carry `lower_bound`
  true and `unchecked` null. A present but null `edge_gap_s` is a hole of unknown length,
  in runs (`gap_holes`) and on the page (`winHoles`).
- "None" over the whole window needs no hole at all. With only the ends uncounted, the order
  verdict is measured and scoped: "in the counted intervals (N s of the window's M s), …
  none first delivered …; deliveries in … were not counted or classified, so the window's
  ends are not covered by this". Other holes keep it inconclusive, and their message gives
  the same scope.
- The page says a new record's holes as "uncounted time in the window (between counter
  intervals and at its ends), X s in all: …", with the two parts; an older record keeps the
  between-only wording.
- From round 15 the stretches between intervals come from an interval union: every
  positive uncovered stretch is a hole, however short, and overlaps never cancel one (see
  [Windows](#windows)). The 0.25 s touching tolerance is adjacency only, for joining stalls.
  Saved records are reassessed under this rule ([C49](#c49-saved-order-reassessment)).

### C45. One age and freshness rule on the page

The page produces nothing here; it consumes the lab's `*_age_s` fields
([C32](#c32-frame-age-at-send)).

- One function gives a reading's age, and the same age decides its label, its colour and
  whether it is admitted as current (state admission and verdict evidence included). Age is
  necessary, not sufficient: a reading can be young and still not current, as with a
  ledger catalog whose latest listing failed (round 17, see [Internals](#internals)).
- A supplied producer age wins: `<stamp without _at>_age_s` (or a named one, such as a
  bookie fact's `rw_age_s` and `port_age_s`), plus the frame's age at the present. Without
  the frame's time it is only a lower bound ("at least"), and the reading is never current.
- A producer age field that is present but null, negative or not a number makes the age
  unknown: the reading is not current, and its age is never rebuilt from the wall stamps
  ([C51](#c51-reading-ages)).
- Only when the field is absent is the age the wall difference from the present.
  It is never clamped. A reading dated after the present means the clocks disagree: its age
  is not known, its time is shown, and it is not current.
- From round 15 the lab sends an age for most readings (C51), and from round 16 for the
  rest the page ages on the present ([C54](#c54-registration-ledger-catalog-and-client-log-ages)):
  a registration's `connected_age_s`, `conns_from_age_s` and `conns_to_age_s`, the view's
  and registry's `conns_started_age_s`, `conns_from_age_s` and `conns_to_age_s`; the
  ledger catalog's `read_age_s`, `current_ledger_read_age_s`, each chain entry's
  `read_age_s` and the coverage's `listed_age_s`; and `client_log.age_s`
  ([C48](#c48-client-log-health)). Once a registration (or its view) or a ledger detail
  carries any age of its group, a missing one of that group is unknown, never a wall
  difference. Only a lab that sends none of them gets the wall fallback above.
- The map's ZooKeeper box ages its znode count by the leader statistic's own read
  (`leader_stats_read_at`, aged by `leader_stats_read_age_s`), not by the member answers
  that establish the quorum. When that read is not current it reads "N znodes (last read X
  ago; not current)"; with no read time reported, "(read time not reported, so not
  current)".
- An owner recorded for a sampled or traced message is judged by the ages its
  constituents had at the receipt (`at_receipt`, see [Trace](#trace)), with no frame's age
  added. Only an older record without `at_receipt` compares two lab wall stamps at its
  receipt.
- A guided run's phase time and deadline distance come from the runner's monotonic fields
  ([C53](#c53-run-phase-distances-are-monotonic)), never from the wall `phase_started` and
  `deadline`.
- Some times stay on the wall clock: a backlog point's read time (`backlog_to`); the
  session timeout's `session_timeout_read_at`; the ops helper's own wall stamps
  (obligations, and a fault's read-back when its `check.age_s` is absent); a container's
  read-back time; and the versions' `containers_read_at`. A Docker start time and a
  fault's `verified_at` are shown as times. From round 17 a broker's silence and the
  drain's "draining for" are monotonic ([C57](#c57-elapsed-durations-are-monotonic-or-shown-as-start-times)),
  and the fault history shows no length.

### C46. Structured action events

The lab produces; runs and the page consume.

- Every event of an admin or ops action carries `action`: `{"kind", "scope", "target",
  "accepted": true|false|null, "status": int|null, ...}`. `msg` keeps its text. Events
  that are not actions have no `action` key.
- `accepted` is the API's answer, never an observation of what followed: true for a 2xx
  (an admin answer that could not be read is still accepted, and its message says so),
  false when refused (`status` is the HTTP code; the event also carries `error`, and an
  ops refusal `mutated`), null when no answer came, so whether the request arrived is not
  known. Refused and unanswered requests are logged too.
- The status and acceptance are recorded when the status line and headers arrive, before
  the body is read (admin and ops calls alike). A body that then fails to arrive
  (`IncompleteRead`, a reset connection) keeps the known status: an ops request is still
  logged as an `action` event, with `accepted` true for a 2xx, its `status`, `mutated`
  null and the error. A protocol error before the status line is `accepted: null`. A
  refusal whose error body cannot be read keeps its status.
- Kinds: `unload` (scope `namespace`, target `"lab/demo"`; or scope `partition`, target
  the partition number, with `topic`); `add_partition` (scope `topic`, with `count_from`
  and `count_to`); `reconcile` (scope `workload`, with `phase`: `requested`, `draining`,
  `done` with `verdict`, or `failed` with `error`); a request forwarded to the ops helper,
  kind `op`, `fault`, `restore`, `reset` or `ack` (scope the request's `what`, or `all`,
  `cluster` for a reset, `obligation` for an acknowledgement; target the fault label, the
  obligation id, or null; with `path` and, when given, `op`, `fault_kind`, `seconds`,
  `count`, `members`, `expect_id`, `instance`); and `fault_ended` (scope `fault`, target the
  label, `accepted` null: an observation, not a request; with `instance`, `fault_kind`,
  `ended`).
- runs counts an unload only from `action` when the event has one (`kind` `unload`). The
  scale verdict counts those from the new broker's joining to its first observed ownership
  ("in between"), or to the end of observation when no ownership was observed; the
  measurement row's name says which interval ("unloads requested from the lab between its
  joining and its first observed ownership" or "… and the end of observation"), and its
  note gives the interval's length. An
  event without `action` (an older record) is read by its two historical texts, "unloaded
  namespace|partition …" and "unload of namespace|partition … accepted by the admin API",
  and taken as accepted. The scale verdict gives the total split into accepted, refused and
  no answer; when the lab's event log dropped events during the run it is "at least N" and
  the item's value is null.
- The page marks a refused event "refused (HTTP n):" and one with `accepted` null "outcome
  not known (no answer):".

### C47. Overdue faults

ops produces; the page consumes.

- Every listed fault carries `left` (whole seconds, rounded up, 0 exactly when due) and
  `overdue_s` (monotonic seconds past the deadline; null before it).
- The page says a due timer as "timer due N ago", with N as
  [C52](#c52-a-rounded-distance-is-shown-as-a-bound) has it ("<1 s" or "2.5 s"). From round 15, N comes from
  `deadline_in_s` less the list's age ([C50](#c50-monotonic-deadline-distances)). Without
  `deadline_in_s` (an older ops), N is `overdue_s` plus the list's age. N is "at least"
  when the list's age is only a lower bound. A `left` is never aged, so a timer still
  running when an older ops listed it reads "at most N s left as listed", and a `left` of 0
  without `overdue_s` reads "timer due; how long ago is not known". The fault's tag reads
  "overdue about N.N s when listed" ("<1 s" below a second), from `overdue_s`, which ops
  has already rounded to a tenth.

### C48. Client-log health

The lab produces; the page consumes.

- Meta (every stream message and `/api/state`) carries `client_log`, the client library
  log reader's health:

  ```json
  {"path": string|null, "reader_alive": bool, "hand_on_alive": bool,
   "lines": int|null, "dropped": int|null, "queued": int|null,
   "handler_errors": int|null, "last_handler_error": string|null,
   "partial_lines": int|null, "blank": int|null, "error": string|null,
   "filtered": int|null, "suppressed": int|null, "shown": int|null,
   "new_clients_log_to": "fifo"|"container log", "age_s": number|null}
  ```

- `lines`: lines taken off the FIFO, complete or partial. `dropped`: those that found the
  1000-line queue full. `queued`: waiting to be handled. `handler_errors`: lines the
  handler raised on, with the last error. `partial_lines`: pieces of lines over 64 KiB. Such
  a line is handed on in 64 KiB pieces at fixed offsets, the first marked "partial line,
  cut" and the rest, its last shorter piece included, "partial line, continuation",
  whether its newline came in the same read or later; the pieces do not depend on how the
  reads split the bytes, and `partial_lines` counts every piece. `filtered`: lines with none of the hints the lab
  looks for (not shown, by design); `suppressed`: lines of a shape shown less than 10 s before; `shown`: lines that
  became events; `blank`: lines with nothing to show (empty). So `lines` − `dropped` = `shown` +
  `suppressed` + `filtered` + `handler_errors` + `queued` + `blank`, give or take the one line
  being handled. With no reader every count is null, not 0, and `error` says why ("not
  started", or that the FIFO could not be made).
- A failure to read ends the reader visibly (`reader_alive` false, `error` set) and closes
  the FIFO, so the library's later writes fail (EPIPE) instead of blocking; those lines are
  lost and not counted. Before closing it, the reader stops offering the FIFO: clients
  created from then on get the library's `ConsoleLogger`, so their lines reach only the
  container log (`new_clients_log_to: "container log"`; `"fifo"` while the reader runs and
  is the one selected; `"container log"` too when no reader was started). A client created
  in the instant before the path is cleared can still open the dead FIFO. This was not
  tested with the real native library. Lines still in the pipe buffer and writes that blocked are not
  counted either. While the reader is alive but slow, the library's write can block on the
  full 64 KiB pipe buffer: the queue bounds work after a line is read, never the write.
- The page shows this above the event log: reader running or stopped (with the error), a
  stopped hand-on thread, every count ("unknown" when not a non-negative integer), and a
  warning that client lib lines may be missing or cut short whenever a loss count (dropped,
  handler errors, partial lines) is above 0 or unknown. It says where new clients log to,
  and warns when that is the container log, whose lines the event log does not show.
  Without the field (an older lab) it says the health is not reported, and it reads
  `/api/state` every 10 s instead.
- `client_log.age_s` (round 16, [C54](#c54-registration-ledger-catalog-and-client-log-ages)):
  the health view's age, on the lab's monotonic clock, from its capture in Meta to the end
  of the reply's serialization (a placeholder is written while serializing and replaced
  after it), in every stream message and in `/api/state`.
- The note is dated. The stream's copy is aged from the receipt of the message that
  carried it, plus `client_log.age_s`; the polled copy likewise from its answer. A present
  `age_s` that is null, negative or not a number makes the note not current ("the lab
  reports its age as unknown" or "… invalid"); only an absent one (an older lab) adds
  nothing. It is not current once the stream stalls or that message is more than 3 s old.
  The polled copy is not current more than 14 s after its answer (the 10 s poll plus the
  4 s request bound). Then the note says "…, at its last report: …; this is as of N ago,
  not current: …", in warning style, and the once-a-second stalled-stream rerender
  refreshes it.

### C49. Saved order reassessment

runs produces; the page consumes.

- `reassessed` ([C39](#c39-saved-verdict-reassessment)) carries `order`: `"supported"`,
  `"not_supported"`, `"unknown"`, or null when the saved verdict makes no order claim, and
  `rows`: the order judge's exact anomaly rows ([C38](#c38-coverage-on-verdict-measurement-items))
  whose exactness no longer stands. Both are worked out from the record when it is served;
  the saved text and rows are never rewritten.
- An order claim needs a measured verdict (`outcome` "measured", or text starting
  "Measured:"). A "none" claim is text saying "none first delivered", "none observed
  delivered" or "none out of order"; it is scoped to the counted intervals when the text
  says "in the counted intervals (" ([C44](#c44-window-ends-are-holes)). A count claim is
  "with a Shared subscription [at least |about ]N of M deliveries (or messages) were …"
  ("about" from round 17).
- The evidence is the record's `during` window. Its sources are combined, never chosen
  (round 16): a hole found in any of them counts, and where they disagree the worse
  reading stands, so an old `lower_bound: false` never overrides contrary evidence:
  1. the saved summary under [C56](#c56-coverage-completeness): its own hole fields
     ([C42](#c42-anomaly-coverage-includes-holes)), present nulls included, and `covered_s`
     short of the window on comparable clocks (`span_wall_s`, or for an older record
     `span_s` beyond its allowance), beyond the stated `counter_gap_s`; hole fields partly
     missing or invalid leave completeness not established;
  2. the window rebuilt from the retained `series` over `measurements.during.from` to
     `to`, by the same rule a new summary uses (the round-15 interval union), so a hole
     the old 0.25 s tolerance dropped shows;
  3. classification ([C31](#c31-classification-coverage)) from both the summary and the
     rebuilt window: any "not classified" wins, then any "not known";
  4. the first-delivery order counters from both: `reordered` (`ooo` in records before
     C31) and `reordered_unread_s`. A count above 0, a null count, or unread seconds above
     0 or null in either is contrary evidence. A summary that lacks a field is not
     contrary evidence when a non-empty rebuilt window answers it; with neither, it is not
     known. From round 17 a value that is not usable (a count that is not a whole number of
     0 or more, such as `"unreadable"`, `false`, `-1` or `1.5`; an unread duration that is
     not a number of 0 or more; the same for `unclassified`) is never a known zero: it makes
     the claim "unknown" and the reason names it, whatever another source says.
- A "none" claim over the whole window is `not_supported` when the window has any hole
  (outside a possibly incomplete series, below), when some delivery was not classified
  (unclassified above 0, or a point flagged), or when the order counters are not known to
  be 0 (as in 4). It is `unknown` when the only holes are in a series the record says may
  be incomplete (its capture shows dropped points, points without a cursor or cursor
  resets), when the window's completeness cannot be established (no C44 fields and no
  series to rebuild them: "whole-window completeness is not known for this older
  record"), when whether every delivery was classified is not known, or when the record
  does not keep its order counters, or keeps them with values that are not usable.
  Otherwise it is `supported`. A scoped "none" is judged the same way, except that only
  holes other than the window's ends count. A C56 shortfall the hole fields do not place
  may lie anywhere, so it always counts there too, even beside other holes (round 17). In
  an older record without the C44 fields the shortfall may be the window's ends, so a
  scoped claim there is `unknown` unless a retained series settles it.
- A count claim (round 17) is checked against the occurrences the record retains: the
  window's `reordered` (or `ooo`) count, and the count of the window rebuilt from the
  retained series. It is `not_supported` when the record contradicts it (the window
  counts another number, below N for an "at least N" claim; the window's count was not
  measured; the rebuilt window counts more than an exact N, or fewer where the record says
  it kept every series point). An "about N" claim is checked against the window's count
  only. It is `unknown` when it cannot be checked (no such count kept, a count that is not
  usable, or a claimed number that is not a whole number). It is `supported` only when the
  record agrees. A contradiction is never turned into a bound on either number.
- `rows`: `[{"name", "value", "lower_bound": true, "completeness": "holes"|"unknown",
  "provenance": "order"|"ambiguous", "note": "at least N: <why>"}]`, `[]` when none. A
  row is a candidate when it was saved exact (`lower_bound` false) or before that field
  existed (absent). It is listed as `holes` when the window has a hole, unread order
  counters or unclassified deliveries, and as `unknown` when completeness, classification
  or the counters' reading is not known.
- From round 17 an order-judge row (`provenance` "order"), whether saved exact or as a
  lower bound, is first checked against its own window counter: "first deliveries after a
  later message …" and the older "delivered after a later message …" against `reordered`
  or `ooo`, "repeat deliveries …" against `dup_reordered`, "duplicate deliveries" against
  `dups`. A row saved as a lower bound is checked as "at least N". When the record
  contradicts it, the row is listed as disputed: `{"name", "value", "lower_bound": null,
  "disputed": true, "completeness": "disputed", "counted": <the window's count, or null
  when it was not measured>, "provenance": "order", "note": "disputed: the verdict says N,
  its window counts M, not N; neither number is established"}`. When the counter is not
  usable, the row has `lower_bound` null, `disputed` false, `completeness` "unknown",
  `counted` null and a note starting "not established:". Neither kind asserts either
  number, not even as a bound. An ambiguous row is never disputed by the window's count,
  which it may not be. The names are the order judge's: "first
  deliveries after a later message of the same conversation", "repeat deliveries after a
  later message of the same conversation", "duplicate deliveries", and the older "delivered
  after a later message of the same conversation".
- Provenance of a "duplicate deliveries" row (`dup_provenance`, the page's
  `dupProvenance`, one rule): "recon" directly after the reconciliation judge's
  "out-of-order deliveries"; "order" directly after another order-judge row in an `order`
  experiment, or when the record keeps no reconciliation (or it was skipped); otherwise
  ambiguous. A "recon" row is never listed: it counts the reconciliation's deliveries, not
  the window, so it keeps its saved exact value. An ambiguous row is listed with
  `provenance` "ambiguous" and a note that which judge wrote it is not clear. Every other
  row carries "order".
- With these rules most unscoped "none" verdicts saved before round 15 are
  `not_supported`, since nearly every real window has uncounted ends.
- The page shows `order` beside the saved verdict and in history rows, as C39 does for
  loss. A record of an `order` run from a store that sends no `order` reads "order claim
  was not reassessed under the current coverage rules". An order-judge row saved with
  `lower_bound: false`, or without the field, is shown as "≥N (…)" when any of these holds:
  `rows` lists it (an entry whose `provenance` is neither "order" nor "ambiguous" is not
  taken); the window is not complete under C56 (its holes, or a shortfall: "the counted
  intervals cover 81.0 s of the window's 100.0 s by the wall clock, so 19.0 s of it was not
  counted"; hole fields missing or invalid; a window without `edge_gap_s` and no hole or
  shortfall, or no window: "whole-window completeness is not known for this older
  record"); the window's own unclassified deliveries or unread order
  counters; the window's own count of the row's total is null ("its window's own count of
  these was not read") or differs from the row ("its window counts 12, not 0: the record
  contradicts itself, so neither number is established", shown "0? (not established: …)",
  never as exact nor as "≥N"); or `reassessed.order` is `not_supported` or `unknown`. A row
  without the field first takes the store's row, then the coverage its judge counted
  over, then these checks. A reconciliation row, a "duplicate deliveries" row included,
  keeps its saved exact value whether its flag is false or absent, since it is exempt
  from the ordering window's reassessment. (A flagless reconciliation row still takes its
  own classification coverage: without one, it reads "≥N (classification coverage not
  reported)".)
- A row that `rows` lists with `lower_bound` null and `disputed` true, or with
  `completeness` "unknown" (round 17; provenance "order" or "ambiguous", or none), is
  shown as "N? (not established: the run store's reassessment: <note>)", whatever it was
  saved as. It is never shown as exact or as "≥N". A reconciliation row ignores such an
  entry.

### C50. Monotonic deadline distances

ops produces; the page and `./crashlab status` consume.

- Every listed fault carries `deadline_in_s`: seconds from the reply to the timer's end, on
  the helper's monotonic clock, unrounded, never null. It is above 0 exactly while
  `overdue_s` is null, and 0 or below once the timer is due (negative past it).
- Every listed fault carries `next_try_in_s`: seconds from the reply to the next revert
  try, on the same clock, unrounded, 0 or below once due. It is null unless this ops
  process scheduled a retry after a failed revert: none failed, or ops restarted since (a
  saved wall `next_try` is then still listed, but it is not a schedule).
- Every barrier entry carries `until_in_s`: the seconds left on the hold, on the same
  clock, unrounded, above 0; null for a hold with no end (sealed, or ops' startup hold).
- `left`, `overdue_s`, `next_try` and `until` are unchanged. `left` is rounded up and must
  not be aged.
- The page: time left is `deadline_in_s` less the list's age ("4.3 s left" or "<1 s
  left", [C52](#c52-a-rounded-distance-is-shown-as-a-bound); "at most" when the list's age
  is only a lower bound); 0 or below is "timer due N ago" ("at least" likewise). Without `deadline_in_s`, `overdue_s` is used ([C47](#c47-overdue-faults)), and
  a `left` alone is shown unaged: "at most N s left as listed". The next retry is
  `next_try_in_s` less the list's age ("next try in 4.3 s", "next try in <1 s", or "next
try due N ago"); null
  reads "no retry scheduled by this ops helper process" (naming a listed `next_try` as
  saved before a restart); an older ops without the field shows `next_try` only as a clock
  time. The page shows no countdown for barriers, so it does not read `until_in_s`.
- `./crashlab status` prints distances as bounds ([C52](#c52-a-rounded-distance-is-shown-as-a-bound)):
  from `deadline_in_s`, "less than 1 s left" or "at most N.N s left" (rounded up to a
  tenth), and once due "due (less than 1 s overdue when ops answered)" or "at least N.N s
  overdue" (rounded down from −`deadline_in_s`). `overdue_s` and `left` are used only when
  `deadline_in_s` is absent (an older ops): "about N s overdue (rounded by ops)", then
  "at most N s left", else "time left not known".

### C51. Reading ages

The lab produces; the page and runs consume.

- The lab keeps a monotonic twin (`*_mono`) beside a reading's wall stamp and publishes its
  age at a frame's capture (or at the capture of a guided run's reading) as `*_age_s`:
  seconds on the lab's monotonic clock, null when the read's monotonic time is not known.
  The name is the stamp's with `_at` dropped and `_age_s` added.
- Partitions (`cluster.partitions[]` in frames, and the lab's reading): `stats_read_age_s`,
  `subs_read_age_s`, `ownership_read_age_s`, `claim_read_age_s`, `lock_read_age_s` (null
  unless `lock_known`), `bundle_lookup_age_s`, `bundle_read_age_s`, `ledger_read_age_s`,
  beside the older `subs_generated_after_age_s`. Bundles (`cluster.bundles[]` and
  `cluster.bundle_states`): `claim_read_age_s`, `lock_read_age_s`.
- ZooKeeper (the frame's `zk` view, `internals.zk_members`, and the reading's `zk`): each
  member's `read_age_s`, `mntr_read_age_s`, `srvr_read_age_s`, `stats_read_age_s`,
  `ephemerals_read_age_s`; the view's `leader_stats_read_age_s` and `conns_read_age_s`,
  and the registry's `conns_read_age_s`. The reading's `zk` also carries
  `conns_read_age_s` and `regs_age_s`.
- The lab's reading (`Lab.reading()`, used by guided runs): clients' `conn_read_age_s`;
  bookie facts' `rw_age_s` and `port_age_s`; the partition and ZooKeeper ages above;
  `readings.<name>.read_age_s` and `inventory.read_age_s`.
- `ledger_read_age_s` dates the server read's completion: from round 16 its monotonic twin
  (`ledger_read_mono`, and a chain entry's `read_mono`) is taken in the worker that read the
  metadata, when the answer returns, so a fast read collected behind a slow one is not made
  younger. Round 16 adds the ages of [C54](#c54-registration-ledger-catalog-and-client-log-ages)
  and a partition's `quorum.read_age_s`.
- No age is published for: `lock_last.read_at` (history); `inconsistent.*_read_at`; the ops
  helper's own stamps; `session_timeout_read_at`; precision `read_at`; and a trace's or
  sample's `ensemble_read_at`. An owner recorded for a sampled message keeps
  `owner_read_at` as a wall stamp; its ages at the receipt are in `at_receipt` (see
  [Trace](#trace)).
- Consumers: a present age that is a number is the age (a negative one is never current);
  one that is present but null or not a number is unknown, not current, and never rebuilt
  from wall stamps; only an absent field (an older lab or record) falls back to the wall
  difference. The page applies this everywhere through [C45](#c45-one-age-and-freshness-rule-on-the-page).
- runs judges freshness by these ages where the reading carries them: clients'
  `conn_read_age_s`; bookie facts' `rw_age_s` and `port_age_s`; partitions'
  `ledger_read_age_s`, `stats_read_age_s`, `claim_read_age_s`, `lock_read_age_s`,
  `bundle_read_age_s`; members' `read_age_s`; and the `zk` reading's `regs_age_s`. Compact
  readings keep the ages ([Run records](#run-records)). runs still uses wall time for the
  spacing between ops read-backs (the helper's own wall stamps) and for placing any read in
  a window. Its "traffic flowing" precondition counts series points by wall time, and
  leaves out a point dated after the reading.

### C52. A rounded distance is shown as a bound

ops and the lab produce the distances; the page and `./crashlab` show them.

- A countdown or distance whose shown value is rounded must not read as exact.
- The page (`distTxt`): below 1 s it reads "<1 s"; otherwise one decimal ("4.3 s"). This
  covers a fault's time left and how long ago its timer was due, the next revert try, a
  ZooKeeper session's recorded expiry ("expires in 4.3 s", "recorded expiry in <1 s",
  "expiry time passed N ago"), and a guided run's phase time and deadline
  ([C53](#c53-run-phase-distances-are-monotonic)). "at most" (time left) and "at least"
  (time past) are added when the age behind it is only a lower bound. The session ring on
  the map shows "<1" or "≤N" (an upper bound, rounded up), and "≤0" once due.
- C52b (round 17): a bound is rounded in its own direction, to a tenth. Text that states an
  inequality rounds an upper bound up ("at most 4.4 s" for 4.34) and a lower bound down
  ("at least 4.3 s" for 4.36; "at least 12.3s ago" for an age). A lower bound under 0.1 s
  is never "at least <1 s": the text says the time is not known ("a time not known (under
  0.1 s by what is known)"). An upper bound is never "<1 s": it reads "at most 0.1 s" at
  the least. Approximate values, with no inequality, keep `distTxt` (nearest tenth, "<1
  s" below a second). The page applies it (`atMostTxt`, `atLeastTxt`, `leastAgo`) to a
  fault's time left and time due, the next revert try, a run's phase time and deadline,
  the "at least" ages of readings and of the frame, the source strip, the map's "≥N.Ns
  old" marks, a Docker read-back age, and a fault span's "at most … apart".
- Unchanged: an older ops's `left` alone still reads "at most N s left as listed", already
  a bound; a fault's tag reads "overdue about N.N s when listed" from `overdue_s`, which ops
  rounded.
- `./crashlab status` ([C50](#c50-monotonic-deadline-distances)): the time left is an upper
  bound rounded up to a tenth ("at most N.N s left", or "less than 1 s left"), the time
  overdue a lower bound rounded down ("at least N.N s overdue", or "due (less than 1 s
  overdue when ops answered)"). A read-back age ops already rounded reads "read back about
  N.N s before ops answered" (or "less than 1 s"); a present but invalid one "read-back age
  not known". `./crashlab versions` reads "read about N.N s before the lab answered" (or
  "less than 1 s"), and "age unknown" for a negative or invalid age.

### C53. Run phase distances are monotonic

runs produces; the lab serves; the page consumes. Round 17 amends it (C53b: one reference
time).

- Each run snapshot carries, from the runner's monotonic clock at one reference time
  (`Runner.distances`): `phase_elapsed_s`, seconds since the open phase started (null when
  no phase is open); `deadline_in_s`, seconds to its deadline (negative once past, null
  when it has none); and `snap_age_s`.
- A frame's `run` (`Runner.live(at_mono)`, given the frame's capture time): the distances
  are as of that capture, and `snap_age_s` is 0. The page ages them by the frame's age
  only. (Round 16 added `snap_age_s` to the frame's age, which counted the frame's assembly
  twice.)
- `GET /api/runs/{id}` of the run in progress (a standalone answer): `Runner.get` takes
  the distances at one capture and keeps that capture's lab-monotonic time internally as
  `snap_mono`. The lab (`served_run`) turns it into `snap_age_s`, the seconds from the
  capture to the end of the reply's serialization (a placeholder is written while
  serializing and replaced after it, as for `client_log.age_s`), and drops `snap_mono`
  from the reply. So the reassessment and the serialization are counted. A non-finite
  `snap_mono` gives `snap_age_s` null.
- They are never saved in a record.
- The runner keeps the deadline on its monotonic clock (`deadline_mono`), set when a phase
  opens, moved when the observe deadline follows the fault's effect, and cleared when the
  run finishes. `phase_started` and `deadline` stay as wall times, for correlation only.
- The page (`runPhaseDist`): for a frame, the age is the time since the frame
  (`t − frame.t`), and `snap_age_s` is not read. For a standalone answer (the evidence
  dialog of a live run, "In this answer: <phase> for … · deadline …"), the age is
  `snap_age_s` plus the answer's receipt age. There an absent `snap_age_s` makes the age a
  lower bound, and a null or invalid one makes it not known. Elapsed is
  `phase_elapsed_s` plus the age ("for N s"); time left is `deadline_in_s` less it
  ("deadline in N s", or "past its deadline by N s"). When the age is only a lower bound
  the text says "at least" or "at most", rounded under
  [C52](#c52-a-rounded-distance-is-shown-as-a-bound). `deadline_in_s` null reads "no
  deadline in this phase"; `phase_elapsed_s` null shows nothing; a present but invalid
  value reads "not known". A runner without the fields gets clock times only ("since
  HH:MM:SS by the lab's wall clock …", "deadline at … by the lab's wall clock …"). The
  page never computes `t − phase_started` or `deadline − t`.

### C54. Registration, ledger-catalog and client-log ages

The lab produces; the page consumes (runs keeps the registration ages in compact
readings, unread).

- Every age is lab-monotonic seconds at a frame's or reading's capture, and null when
  unknown. Each comes from an internal `*_mono` twin taken with the wall stamp.
- Registrations (the zk view's `regs`, the registry's lists, `internals.zk_registry` and
  the lab's reading): `connected_age_s` (the list that listed the session; for `connected:
  false`, the earliest list's completion; null for `connected: null`), `conns_from_age_s`
  and `conns_to_age_s` (the span). The view, the registry and the reading's `zk` also
  carry `conns_started_age_s`, `conns_from_age_s` and `conns_to_age_s`.
- Ledger catalog (`internals.ledgers[]`): `read_age_s` (the partition's listing),
  `current_ledger_read_age_s`, and `read_age_s` on each `ledgers[]` and `cursors[]` entry;
  `internals.ledger_coverage.listed_age_s`. A partition's `quorum` also carries
  `read_age_s`. From round 17 the coverage also carries `listing_failed_age_s` (the
  latest failed listing; null after a successful one), beside `listing_error`,
  `listing_failed_at` and `source_error` ([Internals](#internals)). A failed listing makes
  the catalog not current whatever these ages say.
- `client_log.age_s` ([C48](#c48-client-log-health)): the health view's age from its
  capture in Meta to the end of the reply's serialization, in every stream message and
  `/api/state`.
- The page reads them under [C45](#c45-one-age-and-freshness-rule-on-the-page). Once any
  age of a group is present (a registration's three, or its view's span ages; a ledger
  detail's `read_age_s` or `current_ledger_read_age_s`), a missing one of that group is
  unknown, never a wall difference. A present `client_log.age_s` that is null or invalid
  makes the note not current.

### C55. One coverage-shortfall rule

Round 16. Its arithmetic is replaced by [C56](#c56-coverage-completeness) from round 17;
what follows is the round-16 rule, for reading older text.

runs produced (`runs.window_completeness`); the page applied the same rule (`c55Window`).
`tests/c55_cases.json` was the shared table, tested on both sides.

- Of a window summary: its holes are its own hole fields
  ([C42](#c42-anomaly-coverage-includes-holes), [C44](#c44-window-ends-are-holes)).
- A shortfall: `covered_s` below `span_s` by more than one tenth beyond the uncounted time
  the hole fields already state (`counter_gap_s`, when above 0). The values are compared
  in whole tenths (`floor(x × 10 + 0.5)`, both being rounded to 0.1 s), so a float
  difference such as 10.3 − 10.2 is one tenth, not more. This applies in any window, C44
  included: a shortfall in a C44 window whose hole fields show none contradicts them, so
  it counts as a hole too.
- The state is "holes" when there is a hole or a shortfall; otherwise "complete" for a
  window with the C44 fields (`edge_gap_s` present); otherwise "unknown" (an older window:
  `covered_s` equal to `span_s` does not show that its ends were counted). No window at
  all is "unknown".
- An exact count over the window is a lower bound unless the state is "complete".
- The table is a list of `{"name", "window", "state", "lower_bound"}`; `lower_bound` is
  true exactly when `state` is not "complete".
- This replaced round 15's tolerance of 0.1 s plus 0.1% of the span (runs) and the page's
  separate 0.1 s check.
- Round 16's audit found two faults in it: `covered_s` (a wall union) was compared with a
  `span_s` that can be monotonic, so the clocks' rates looked like uncounted time; and the
  presence of `edge_gap_s` alone made a window "complete".

### C56. Coverage completeness

runs produces (`runs.window_completeness`); the page applies the same rule (`c56Window`).
`tests/c55_cases.json` is the shared table (42 cases), tested on both sides. Each case is
`{"name", "window", "state", "lower_bound"}`, and some carry `names`, the fields the
reasons must name (checked by the runs test).

- **Comparable clocks.** A window summary has `span_wall_s`, the window's wall extent (`to
  − from`, rounded to 0.1 s; null when its bounds are out of order). `covered_s` is a wall
  union, so its shortfall is compared with `span_wall_s`, never with a monotonic `span_s`.
- **Holes.** The summary's own hole fields ([C42](#c42-anomaly-coverage-includes-holes),
  [C44](#c44-window-ends-are-holes)). Any of `edge_gap_s`, `between_gap_s`,
  `counter_gap_s`, `unplaced` and `clock_step_unattributed_s` that is present as null (a
  hole of a length not known) or as a valid number above 0 is a hole. So a `counter_gap_s`
  above 0 beside zero parts is a hole, never complete.
- **Shortfall, new records.** With `span_wall_s`, a shortfall of `covered_s` beyond the
  stated `counter_gap_s` of more than one tenth is a hole. The values are compared in whole
  tenths (`floor(x × 10 + 0.5)`). A null `span_wall_s` leaves the result to the hole
  fields.
- **Shortfall, older records.** Without `span_wall_s`, the shortfall is compared with
  `span_s`. It is a hole only when it exceeds max(0.1 s, 0.1% of `span_s`), in tenths. A
  smaller positive one leaves the state "unknown", never "complete": it may be the two
  clocks' rates.
- **Invalid values.** A hole field or `span_wall_s` that is present and not a number of 0
  or more (negative, a string, a bool) is "unknown", and the reasons name the field. It is
  never read as 0 and never as a hole. (`covered_s` and `span_s` are not checked for
  validity; they are compared only when they are numbers. A fractional `unplaced` is
  valid, so it is a hole.)
- **Complete.** `edge_gap_s`, `between_gap_s` and `counter_gap_s` are present, valid and 0;
  `unplaced` and `clock_step_unattributed_s` are valid and 0 when present (a record
  without them is not short of them); and there is no shortfall. `clock_step_intervals` is
  a count of intervals, worded as a hole when above 0, not one of these fields.
- **A partly missing set** of the three required fields is "unknown". A record with no
  `edge_gap_s` keeps the older-record wording ("whole-window completeness is not known for
  this older record"). No window at all is "unknown".
- The state is "holes" when any hole or shortfall is found, whatever else is missing or
  invalid; else "unknown" when anything is invalid or in doubt; else "complete".
- An exact count over the window is a lower bound unless the state is "complete".
- Where it applies: runs' order reassessment ([C49](#c49-saved-order-reassessment)), its
  covered-time note and its gap checks; on the page, every window display: the saved
  verdict's rows (`exactCover`), the window table's totals, anomaly totals, unchecked
  deliveries and unread seconds (`winCover`, `totalQ`, `anomTotalQ`, `uncheckedQ`,
  `unreadQ`). Unless the window is complete, its totals read "N (at least: …)", its
  anomaly totals "≥N (…)" (so never a bare 0), and its unchecked deliveries add the
  reasons. Reasons give lengths with one decimal ("the counted intervals cover 81.0 s of
  the window's 100.0 s by the wall clock, so 19.0 s of it was not counted").
- Unread durations on the page: a present `reordered_unread_s` or
  `unclassified_unknown_s` that is null is coverage of a length not known ("of a total
  length not known"), and an invalid one is not known either. Neither is ever read as 0.

### C57. Elapsed durations are monotonic, or shown as start times

The lab produces; the page consumes.

- An elapsed duration is measured on the lab's monotonic clock, never as a difference of
  two wall stamps. Without a monotonic age the page shows the absolute start time and says
  the elapsed time is not known.
- A silent broker on the map's ring: `cluster.down_age_s[label]` (frames; from the
  internal `down_mono`) plus the frame's age: "silent for N.N s". Without it: "silent since
  HH:MM:SS (how long not known)".
- A gone broker's orphaned bundles (`cluster.orphans`): `since_age_s`, `left_age_s` and
  `done_age_s` at the frame's capture, from `since_mono`, `left_mono` and `done_mono`. A
  broker that left was silent for `since_age_s − left_age_s`; one still silent for
  `since_age_s` plus the frame's age. Without them the start time is shown ("silent from
  HH:MM:SS until it left at HH:MM:SS", or "silent since HH:MM:SS") and how long is said
  not known. The page does not use `done_age_s`.
- The drain ([Recon](#recon)): `recon.since_age_s` plus the age of the message's
  reference frame: "draining for N.N s". When `since_age_s` is null (the drain began
  after that frame, or when is not known), absent or invalid: "draining since HH:MM:SS
  (how long is not known: …)".
- An ended fault: its event gives the start and end times from the ops helper's history
  and says how long it ran is not measured. The page's fault history no longer shows a
  length.
- Shown durations follow [C52](#c52-a-rounded-distance-is-shown-as-a-bound) (a lower bound
  rounds down).

## Changes from the previous contract

For a client written against the earlier version:

- Ownership: new state `unlocked`; new fields `claim_read_at`, `lock_known`, `lock_listed`,
  `lock_owner`, `lock_owner_id`, `lock_read_at`, `claimed_by`, `claim_lock_gap_s` on bundles
  and partitions; `ownership_read_at`, `current_ledger`, `current_ledger_why` on partitions;
  `broker_errors` on the cluster.
- Window counts: `dup_deliveries`, `dup_processed` and `dup_reordered` left the report's
  `window`; it counts messages (`dup_messages`, `dup_reordered_messages`,
  `dup_processed_messages`), and `reordered` there is now a count of messages.
- Series, clients and run summaries split `ooo` into `reordered` and `dup_reordered`.
- Ledgers: `ledger_count` is null while membership is incomplete; new `ledgers_seen`,
  `unresolved`, `current_ledger_why`, `current_ledger_read_at`, segment `bookie_ids`.
- Traces and samples: `t_cack` is the first delivery's own acknowledgement; later
  deliveries are in `redeliveries`; route fields carry their read time, age and error.
- Compact readings have 17 partition fields (`claim_read_at`, `ledger_read_started`
  appended; `ledger_read_at` is the completion time), `at` from the sources' `read_at`,
  `admin_errors`, `fault_checks` with `age_s`.
- Runs: `fault_effect` gains `covered`, `why`, `rejected_future`, `per_label`, and its
  verified interval is the joint one;
  `marks_mono`; phase `took_s`.
- Observer: sources `read_at`; partitions `ledger_read_started`; `cluster.inventory`;
  `process_down.read_back_mono_age_s` and `current`; meta `samples_mismatched_fields`;
  `current_ledger` null with "metadata of ledger N not re-read: ..." when its re-read failed.
- Ops journal: command `state` (`running`, `done`, `timeout`, `failed_to_start`,
  `interrupted`) replaces reading `rc: null` as "did not finish"; `rev`, `error`,
  `persist_error`; `/journal?after=` is a `rev` cursor, with `dropped_through_rev`,
  `incarnation` and `store`; the journal is its own file (`journal.jsonl`), state file
  version 3. Barriers have `id` and `renewed` and can be renewed; `incarnation` on
  `/healthz`, `/faults`, `/audit`; `/audit` lists helper containers; faults and history
  entries carry `check_gaps`, and history entries always carry `checks` with `since_prev_s`.
- Round 5: `delivery.e2e_unmeasured` is counts per reason, not one number; traces carry
  `ack_ms`, `recv_ms`, `cack_ms` and each redelivery its `recv_ms`, `cack_ms`; frames and
  run readings carry `generation`; `/versions` containers carry `id`, `ips`,
  `inspected_at`; run readings carry `broker_identity` (C9), member `read_at`/`error` and
  client `conn_read_at`/`conn_err` (C12).
- Round 5, later: ops read-backs carry `started_at`, `at` (completion), `dur_s` and
  `abandoned`; faults carry `restore` and `checking`; history entries carry
  `restore_readback`; POST bodies are strict and at most 64 KiB; `/versions` containers carry
  `ips_error`; `/audit` is not consistent when a container-changing operation overlapped it.
  ZooKeeper members carry `inconsistent`, `mntr_read_at`, `srvr_read_at`, `stats_read_at`,
  and `srvr` after `mntr` is the answer. Sources carry `read_started` and `generation`;
  clients `assigned_error`; the cluster `broker_names`; the lab's reading
  `faults_incarnation` and `broker_ids`. Ledger events say only what the metadata showed. `/api/records` refuses a non-finite `since` or `until`. Runs:
  `fault_effect` has `rejected_future`; new `assumption`,
  `max_step_s`, `history`, and per label `instance`, `points`, `ended_how`,
  `dropped_before`, `gaps`, `max_step_s`; coverage needs two bracketing read-backs and the
  `during` window is the verified window (`measurements.during.basis`); compact readings
  carry `fault_obs`, `zk.mem` and `conn`, and `clients_down` includes unknown clients; a
  broker target carries `container` and `container_id`.
- Ops: `/journal`, `/barrier`, `effective`, `checks`, `removed`/`replacement`, command
  `seq`/`line`/`dur_s`/`by`, audit `consistent`/`inconsistent`, state file version 3.
- Round 7: ops error replies carry `mutated` (C22); `/restore` takes `instance` and can
  answer `restored: false` or 409 (C23); ops bodies nest at most 32 deep and requests have
  an absolute 15 s read deadline. The lab's request deadline is absolute too. Meta and the
  cluster carry the session timeout with its source (C24, `session_conf`). The ZooKeeper
  view carries `conns_read_at`, `conns_started_at`, `conns_member`, `conns_err`, and
  registrations `connected_by`/`connected_at` (C25); a dump may list fewer connections than
  it states. Partitions carry `claim_err` and `lock_err`; routes carry every ownership part
  (C26). The lab forwards `instance` and keeps `instance`, `instances`, `mutated` and the
  restore fields on forwarded errors. Readings carry `bookie_identity`; bookie targets
  carry `container`/`container_id` and send `expect_id`. Rates keep 6 significant digits.
  Runs: compact partitions have 21 fields; `ack_seconds_partition`; summaries carry
  `backlog_precise`, `counter_gaps`, `counter_gaps_n` and `counter_gap_s`;
  `recovery.restore`; actions carry `mutated`. The verified window is closed at its start.
- Round 8: an ops request whose line, headers or body misses the read deadline is 408 with
  `mutated: false` and is never acted on. Series points carry `t_from`, `t_to`,
  `published_at`, `backlog_from`, `backlog_to` and `backlog_gen` (C28), measured under one
  lock before DNS. Frames derive `internals` and the clients' `assigned` from their captured
  generations. Every change error reply of the lab carries `mutated`, and an intervention
  is refused only on `mutated: false` (C29); interventions carry `mutated`. A failed
  registry or port read leaves a bookie's fact unknown and never hides the bookie. Locks:
  `lock_err` keeps a failed dump read, `lock_last` keeps the last dump as history. ZooKeeper
  members carry `ephemerals_read_at`; the view carries `leader_stats_read_at`; a member not
  serving leaves connection absence unknown. Runs: compact partitions have 22 fields
  (`lock_err`); summaries carry the stall spans and tails (C30) and `backlog_start_from`,
  `backlog_end_from`, `backlog_undated`; backlog evidence is chosen by read time; no restore
  is sent without an instance (`recovery.restore.sent`).
- Round 9: series points carry `clock_step_s` (C33), `counts.unclassified` and
  `anomalies_lower_bound` (C31); clients carry `unclassified`. Every stream message, the
  `lab-error` event and `/api/state` carry `age_s` (C32); `/api/state` carries `t`. The zk
  view, the registry and registrations carry `conns_from`/`conns_to`, and `connected: false`
  is "not listed over that span" (C34). An invalid `/metrics` field (non-finite, conflicting
  duplicates, out of its domain) makes a partition not fresh, with `invalid_why`. Ops:
  watchdog jobs are bound to their fault instance; `scale` reads back its brokers and
  replies with `brokers`; the state file's records are validated, and `store.unresolved`
  lists faults not carried on with. Runs: summaries carry `unclassified`,
  `unclassified_unknown_s`, `anomalies_lower_bound`, `clock_step_intervals`,
  `clock_step_unattributed_s`, `<p>_stall_lower_bound` and `<p>_stall_unknown_s`; stall
  fields can be null meaning not known; windows use `t_from`/`t_to`; the store reports
  `bad_files`. A point's `t` is its measurement time (C28).
- Round 10: series points and frames carry `inc` and `seq` (C35); stream messages carry
  `inc`, `seq` and `age_seq`, an incremental message carries every frame and point after
  the last `seq` sent, and `age_s` is that frame's own age, measured after serializing
  (C32); `/api/state` carries `inc` and `seq` and is aged after serializing; a missing
  `age_s` makes freshness unknown instead of counting as 0. `meta.delivery` and report
  `totals` carry `unclassified`, `unreadable` and `classification_complete` (C31b); `recv`
  includes unreadable-payload deliveries; reports have a `classification` finding, "at
  least" wording, and are inconclusive with an unreadable delivery. Fault-ended events join
  history by instance and report the requested duration as requested. BookKeeper's
  ADD_ENTRY_count series are identified by their labels. Ops: state file version 4 with
  `unresolved`, `unresolved_resolved` and `unresolved_resolved_dropped` (an older ops moves
  a version-4 file aside as unreadable); obligations carry `id`, `kind`, `container_id`,
  `since`, `recorded_by` and `last_check`, and close only by a read-back or `POST
  /unresolved/ack` (forwarded by the lab's `POST /api/unresolved/ack`); a saved fault's
  kind must agree with what it records, and nested fields are validated or normalized;
  history `commands`, `n_commands` and `n_checks` can be null (not recorded). Runs:
  `<p>_stall_counter_unknown_s` (C36), `stale_acks_in_grace`, capture `without_cursor` and
  `cursor_resets`; `unclassified_unknown_s` and `reordered_unread_s` include intervals
  whose receive count is unknown; records are strict JSON and checked for their nested
  shapes; pruning never deletes a malformed file.
- Round 11: reports, their `totals` and `window`, and `meta.delivery` carry
  `identity_complete`; loss and `lost` records need it with a complete drain and complete
  accounting, and `processing.complete` can be null with an unidentified delivery (C37).
  New `GET /api/versions`. Runs: verdict measurement items for anomaly counts carry
  `lower_bound` and `unchecked` (C38); summaries carry `<p>_stall_tail_lower_bound`, and
  with every counter unknown `<p>_stall_s` is null and `<p>_stall_counter_unknown_s` their
  sum (C36b); strict JSON also refuses numbers out of a double's range; command entries
  are validated, and legacy argv lists are served as command records. Ops: obligations
  are read back by their recorded `container_id` only, and one without it closes only by
  acknowledgement; saved records lose every `*_m` field on load, must carry their own
  container's label, command records as ops writes them and wall-clock times from 1970 to
  2100; journal lines whose entry is not a command record are skipped and reported; the
  journal is read even when the state file is not.
- Round 12: `/api/runs` summaries and `GET /api/runs/{id}` records carry `reassessed`
  (C39); saved verdict text is kept as it was. Summaries carry `<p>_stall_ended` and
  `<p>_stall_tail_separate` (C40), `<p>_stall_unknown_len_n` and `unplaced`;
  `<p>_stall_ongoing` can be null when only gap-joined segments follow the longest stall;
  `<p>_stall_counter_unknown_s`, `unclassified_unknown_s`, `reordered_unread_s` and
  `clock_step_unattributed_s` can be null when an interval has no measured length (no
  nominal one-second length). Command entries named only by `argv` are served with `cmd`
  and `cmd_from: "argv"`; a bare list has `cmd_from: "bare list"`. Ops: `POST /barrier`
  takes `{"seal": token}`, and barrier entries carry `sealed`; `crashlab down` seals its
  barrier and no longer compares `FinishedAt` with a barrier end. State-file numbers are
  bounded integers (at most 2^62) or finite floats, each record is validated on its own,
  and loading that stops part way keeps the file as `faults.json.unloaded-<t>` and opens
  obligations first. The leftover check lists stopped containers (`docker ps -a`) and
  names them without starting them.
- Round 13: one delivery-evidence rule for runs, the lab and the page (C41;
  `tests/c41_cases.json`): zero unreadable deliveries without a flag is no longer identity,
  any false flag or positive unreadable count wins, "held" needs `window.acked_not_received`
  equal to 0, and contradictions are named. Report windows carry `unreadable`. The
  reassessment (C39) checks a claim's number against `acked_not_received`. Summaries carry
  `publish_counted_to` and `consume_counted_to` (C43); holes make anomaly totals lower
  bounds (C42); `counter_gap_s` and `span_s` can be null. Frames carry lab-monotonic
  `*_age_s` fields (C32), `cluster.faults_age_s` among them; the page's fault countdown uses
  `left` and those ages, never `until`. Older "duplicate deliveries" rows are placed by
  position (C38). The lab's action messages say what the admin API accepted. New
  `POST /api/reset` (ops `POST /reset`). Ops: fault `what` and action messages state what
  was configured or requested; copies of an earlier run's state or journal file are
  exclusive, fsynced and read back (`store.kept_aside`, `journal_store.kept_aside`,
  `journal_store.keep_error`), and a file that could not be kept is never replaced; the
  revert back-off caps before the power; saved `fails` is at most 1,000,000 and `seconds`
  at most 300. `./crashlab` journals its own commands in `.crashlab/journal.jsonl`.
- Round 14: window summaries' `counter_gaps`, `counter_gaps_n` and `counter_gap_s` include
  the window's uncounted ends, with new `between_gap_s`, `edge_gaps`, `edge_gap_s` and
  `anomalies_flagged` (C44); with only the ends uncounted, the order verdict is scoped to
  the counted intervals; a null `counter_gap_s` without a usable `counter_gaps_n`, and a
  present null `unplaced` or `edge_gap_s`, are holes (C42, `tests/c42_cases.json`). The
  page uses one age and freshness rule, with producer ages first (C45). Events of admin and
  ops actions carry `action`, and refused and unanswered requests are logged (C46); the
  scale judge counts unloads from it. Fault `left` is rounded up; the page says a due timer
  from `overdue_s` (C47). Meta carries `client_log` (C48). The zk view dates
  `down_since`/`unknown_since` from the completed reads and carries `members_read_from`,
  `members_read_to` and `members_read_age_s`. `process_down` is aged by the helper's
  monotonic age, with `age_from`. Hover dots and legend values obey placement. The page
  ages fault history on its own monotonic clock and bounds its requests. Ops: saved counts
  saturate at their loader's bound with `*_saturated` marks, and journal numbering refuses
  when exhausted. `./crashlab`'s journal keeps each argument's exact bytes (`{"b64": …}`
  when not valid UTF-8, `argv_b64`).
- Round 15: `reassessed` carries `order` and `rows` and `rules` "C49": saved order verdicts
  and exact order-anomaly rows are held to the current coverage rules (C49).
  `counter_gaps` come from an interval union, with no 0.25 s tolerance between intervals
  (`covered_s` then still subtracted wall overlaps from monotonic lengths; a true wall
  union from round 16); `TOUCH_S` is adjacency only. The scale verdict counts unloads up to
  the first observed ownership, and its row names its interval. Ops: faults carry
  `deadline_in_s` and `next_try_in_s`, barrier entries `until_in_s` (C50); `left` is a
  rounded-up bound and is never aged. The lab publishes monotonic ages for partition,
  bundle and ZooKeeper reads and the reading's clients (C51), and the page and runs judge
  freshness by them; a present null or invalid age is unknown, never rebuilt from wall
  stamps. `process_down` refuses an explicitly unknown age and a fault whose
  `effective.ok` is not true. A drain needs each consumer's connection observed after it
  began and within 6 s. Admin and ops calls record the status once the headers arrive
  (C46). Over-long client-log lines are cut into 64 KiB pieces at fixed offsets, and
  `client_log` carries `new_clients_log_to` (C48). `/faults` options and the fault-history
  view forward `history_dropped_saturated` and `journal_dropped_saturated`, and the page
  shows saturated counts as "at least N". Acknowledgement, receipt and consumer
  timestamps are taken on callback entry, before any lab lock. Pause text in the page and
  the guided runs says the cgroup freezer, with no signal.
- Round 16: one coverage-shortfall rule for runs and the page (C55,
  `tests/c55_cases.json`): a shortfall of `covered_s` below `span_s` beyond the stated
  `counter_gap_s`, in whole tenths, is a hole in any window. Order reassessment (C49)
  combines the summary and the retained series and keeps the worse; a "none" claim also
  needs known-zero order counters; rows saved without an exactness flag are reassessed;
  `reassessed.rows[]` carry `provenance`, and a reconciliation "duplicate deliveries" row
  keeps its exact value. `covered_s` is a wall interval union, with the new `counted_dt_s`
  for the monotonic length. The run in progress carries `phase_elapsed_s`,
  `deadline_in_s` and `snap_age_s` (C53). The lab publishes registration, ledger-catalog,
  quorum and client-log ages (C54); a ledger read's monotonic completion is taken in its
  worker; recorded routes carry `at_receipt`, looked up on callback entry; sampled
  durations use the callback-entry stamps; a drain rechecks its consumers after the
  backlog is verified. The lab and ops refuse any `Transfer-Encoding`, repeated or
  malformed `Content-Length` and an unparseable header line before dispatch, and close the
  connection. Rounded distances are shown as bounds on the page and by `./crashlab`
  (C52). `reassessed.rules` is "C55" from round 16, so an assessment under the round-16
  rules can be told from a round-15 one ("C49").
- Round 17: C56 replaces C55's arithmetic. Window summaries gain `span_wall_s`, and
  `covered_s` is compared only with it; an older summary is compared with `span_s` above
  max(0.1 s, 0.1%). "complete" needs the three C44 hole fields present, valid and 0; a
  present null is a hole and an invalid value is "unknown". The page applies C56 to every
  window display, the window table included. C49: count claims and order rows are checked
  against the record's own counters; a contradiction is a disputed row (`lower_bound`
  null, `disputed` true, `counted`), never a bound, and the page shows it as "N? (not
  established: …)"; invalid counters are never a known zero; a scoped claim keeps an
  unexplained shortfall. `reassessed.rules` is "C56". Recovery admission re-reads the lab
  after its container reads and ages the reading to the admission; container reads older
  than 6 s confirm nothing; `recovery.evidence_age_s` is new. C53b: a frame's run
  distances have `snap_age_s` 0 and are aged by the frame's age only; a live run's GET
  answer has `snap_age_s` filled at serialization. C52b: bounds round in their own
  direction. C57: `cluster.down_age_s`, the orphans' `since_age_s`, `left_age_s` and
  `done_age_s`, and `recon.since_age_s` give monotonic silence and drain durations; a
  fault-ended event no longer states a duration from wall stamps. A failed ledger listing
  is reported (`listing_error`, `listing_failed_at`, `listing_failed_age_s`,
  `source_error`), and the page then establishes no current ledger, count or cursor
  absence from the kept catalog. The send is stamped just before `send_async`, after the
  lab's lock and bookkeeping.
