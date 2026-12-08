# pulsar-crashlab

Break an Apache Pulsar cluster on purpose and watch what it actually does.

pulsar-crashlab runs a small but real Pulsar cluster on one machine with Docker Compose
(3 ZooKeeper members, 3 bookies, 2 brokers and a proxy), drives it with real producers and
consumers, and draws the cluster live in your browser. Then you stop, kill, freeze, slow
down or cut off any node and see how ownership moves, ledgers roll, and messages stall or
keep flowing.

![The live cluster map](docs/map.png)

Everything on the page comes from the cluster itself: broker metrics and admin reads,
ZooKeeper's four-letter words, BookKeeper's ledger metadata and the client apps' own
counters. Nothing is simulated. Where a figure is the broker's own estimate (backlog) or
rests on an assumption (a configured session timeout, a fault staying in place between
read-backs), the page says so. When the lab doesn't know something, it says "unknown" and
why.

## Quick start

You need Docker with Compose v2. The whole cluster used about 4 GiB of memory in testing.

```sh
git clone https://github.com/H2so4/pulsar-crashlab.git
cd pulsar-crashlab
./crashlab up
```

`up` builds the images, waits until every node is healthy and prints the URL
(http://127.0.0.1:8091 by default).

To stop it, run `./crashlab down`. It removes any faults still in place before it stops the
containers.

## What you can do

**Watch the cluster.** The map shows producers, brokers with the partitions they own,
bookies, consumers, ZooKeeper and the proxy. Sampled messages are drawn at their measured
send, receipt and delivery times; the hops in between show the recorded partition, owner
and ledger ensemble, not an observed network path. Other views:

- the bundle ring, showing which broker owns which hash range;
- the Key_Shared hash wheel;
- charts of publish rate, latency, consume rate and backlog;
- an event log, ledger and ZooKeeper detail cards;
- a time scrubber over the last five minutes.

**Break things on the fault bench.** Any fault on any broker, bookie, ZooKeeper member or the
proxy, alone or combined, each on a timer of 5 to 300 s:

| Fault | Mechanism |
|---|---|
| Stop, Kill, Pause | `docker stop`, `docker kill`, `docker pause` |
| Delay, Loss, Cut | `tc netem` on the node's outbound traffic |
| Split | iptables rules cutting the node off from chosen peers (ZooKeeper, bookies, brokers, proxy, clients) |

Each active fault is checked again while it holds, and a watchdog undoes it when its timer
ends, even if the page is closed.

**Run guided experiments.** The lab runs each experiment in fixed phases: preconditions,
baseline, inject, observe, restore (with a recovery check), after, and a delivery
reconciliation. It ends with a verdict that states only what was measured, and the record
is saved.

| Experiment | What happens |
|---|---|
| `graceful`, `kill`, `freeze` | Stop, kill -9 or freeze the busiest broker |
| `isolation` | Cut a broker off from ZooKeeper while clients and bookies still reach it |
| `scale` | Add a broker and see when it takes on partitions |
| `bookie`, `slow-bookie` | Lose a bookie, or slow one down in the write path |
| `zk` | Lose ZooKeeper's quorum for 15 s |
| `order` | Shared vs Key_Shared delivery order |
| `backlog` | Slow consumers and backpressure |
| `proxy` | Direct vs proxy latency (switches to whichever mode the workload is not in) |

**Check delivery.** Every message belongs to a conversation, and the lab follows each one
from send to acknowledgement: acked, rejected or ambiguous at send, then delivered or not
observed delivered, repeated, or out of order. The only evidence is what the clients saw,
so the lab never claims a message was stored. It calls a message lost only when a complete
drain, with complete accounting and every delivery identified, still hasn't delivered it. You can drill down to single messages, or trace
one message through every hop.

## The `crashlab` command

```sh
./crashlab up                  # build, start, wait until healthy
./crashlab status              # containers, active faults and what is really in place
./crashlab logs [service...]   # recent logs
./crashlab down                # remove every fault, check none is left, then stop
./crashlab reset --yes         # start over with an empty cluster (saved runs are kept)
./crashlab journal             # every state-changing command the wrapper ran
```

Settings: `PULSAR_VERSION` (default `4.0.14`), `BROKERS` (default 2) and `LAB_WEB_PORT`
(default 8091), from the environment or `.env`.

## Security

The fault bench is unauthenticated. Behind it is a helper that holds the Docker socket,
which amounts to root on the Docker host. Compose publishes only the UI, on 127.0.0.1.
Some Docker setups (Colima, for example) forward published ports to every interface
anyway, so check what is actually listening before you run it on a shared network. The
lab refuses requests from other web origins, but not other clients on the network.

## How it's built

- `pulsarlab/lab.py`: the observer, the client apps and the HTTP API, with live updates
  over Server-Sent Events. Python standard library plus `pulsar-client`.
- `pulsarlab/runs.py`: the guided experiments and their saved records.
- `pulsarlab/convo.py`, `samples.py`: delivery accounting and the sampled messages.
- `pulsarlab/static/lab.html`: the whole page, a single file with no build step.
- `ops/ops.py`: the fault helper, the only component that touches Docker.

## Documentation

- [docs/reference.md](docs/reference.md): the full manual. It covers every fault,
  experiment phase, measurement and how the page decides what it can claim.
- [docs/contract.md](docs/contract.md): the HTTP API and stream format.
- [docs/findings.md](docs/findings.md): what the experiments have shown so far.

## Tests

```sh
python3 -I -m unittest discover
```

The tests need neither Docker nor a cluster. The page tests run under `node` when it is
installed and are skipped otherwise.

## License

[Apache-2.0](LICENSE)
