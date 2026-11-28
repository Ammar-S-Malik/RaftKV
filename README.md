# Raft Key-Value Store

A distributed key-value store written in Rust, built from scratch on the
[Raft consensus algorithm](https://raft.github.io/). It is being built in phases,
each with a concrete, tested definition of "done".

## The idea in one picture

Picture three friends, each with their own copy of the same notebook. One friend
is the **leader**: everyone tells the leader what to write, and the leader tells
the others. Something only counts as written once **most** of the friends have
copied it down. If the leader falls asleep, the rest **vote** for a new one. As
long as most of the friends are awake, the notebook is never lost and never
disagrees with itself.

That's Raft. The notebook is a log of commands (`put`, `get`, `delete`), and each
node replays that log into its own in-memory key-value map.

## Roadmap

| Phase | What gets built | Done when | Status |
|---|---|---|---|
| 1 | Single-node store: get/put/delete, client protocol, write-ahead log with `fsync` | It survives `kill -9` without losing acknowledged writes | Done |
| 2 | Raft leader election, run in a deterministic simulator | Exactly one leader per term, across 10,000 random seeds | Done |
| 3 | Log replication and commit | Every node applies the same commands in the same order, under message loss | Done |
| 4 | Linearizability checker plus fault injection: partitions, crashes, restarts | Thousands of seeded runs with no violations, and any failing seed replays exactly | Done |
| 5 | Real networked cluster with tokio and TCP, a CLI client, Docker Compose 3-node setup | You can kill the leader mid-benchmark and the cluster recovers | Done |
| 6 | Snapshots and log compaction, then benchmarks against etcd on the same hardware | A throughput and latency table | Done |
| Stretch | Fast reads through leader leases, membership changes, sharding with multiple Raft groups | | |

Each finished phase has a plain-English write-up in [`docs/`](docs/):

- [Phase 1: A single-node store that survives crashes](docs/phase-1.md)
- [Phase 2: Leader election, tested in a simulator](docs/phase-2.md)
- [Phase 3: Log replication and commit](docs/phase-3.md)
- [Phase 4: Linearizability checker and fault injection](docs/phase-4.md)
- [Phase 5: A real networked cluster](docs/phase-5.md)
- [Phase 6: Snapshots, log compaction, and benchmarks against etcd](docs/phase-6.md)

## Benchmarks

A 3-node raftkv cluster and a 3-node etcd v3.7.4 cluster on the same machine (Intel Core
i5-14400F, NVMe SSD, Windows 11), driven by the same benchmark tool: 1,000 keys, 100-byte
values, median of three 10-second runs, zero errors. All reads are linearizable.

| Workload | raftkv ops/s | raftkv p50 / p99 (ms) | etcd ops/s | etcd p50 / p99 (ms) |
|---|---:|---:|---:|---:|
| Writes, 1 client | 177 | 5.86 / 7.21 | 190 | 4.89 / 12.67 |
| Writes, 16 clients | 968 | 16.86 / 22.25 | 793 | 19.80 / 38.02 |
| Writes, 64 clients | 3,512 | 18.18 / 26.95 | 2,453 | 25.72 / 50.02 |
| Reads, 64 clients | 3,532 | 18.03 / 36.43 | 6,793 | 8.22 / 31.64 |
| 50/50 mix, 64 clients | 3,516 | 18.07 / 32.36 | 2,013 | 28.95 / 67.00 |

raftkv is ahead on concurrent writes; etcd is about twice as fast on reads, because it
answers linearizable reads without writing to its log (ReadIndex), while raftkv sends every
read through the log. etcd was driven through its JSON HTTP gateway rather than gRPC. See
[Phase 6](docs/phase-6.md) for the full method and caveats. To run it yourself:
`scripts\benchmark.ps1 [-Etcd path\to\etcd.exe]`.

## Quick start

Requires a recent stable [Rust toolchain](https://rustup.rs/).

Start a 3-node cluster, one node per terminal:

```sh
cargo run --release --bin raftkv-server -- --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
cargo run --release --bin raftkv-server -- --id 2 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
cargo run --release --bin raftkv-server -- --id 3 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

Talk to it from another terminal. The client finds the leader on its own:

```sh
export RAFTKV_CLUSTER=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003   # PowerShell: $env:RAFTKV_CLUSTER = "..."
cargo run --release --bin raftkv-cli -- put color blue
cargo run --release --bin raftkv-cli -- get color
cargo run --release --bin raftkv-cli -- status
```

Benchmark it, then kill the leader in the middle and watch it recover:

```sh
cargo run --release --bin raftkv-bench -- --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --clients 32 --seconds 20
```

On Windows, `scripts\failover-demo.ps1` does the whole thing for you: it starts a cluster,
runs the benchmark, force-kills the leader at t=8s, then restarts it.

### With Docker Compose

```sh
docker compose up -d --build        # 3 nodes, on host ports 7001-7003
docker compose run --rm cli status
docker compose run --rm cli put color blue
docker compose run --rm bench       # 30-second benchmark
docker compose kill n2              # force-kill a node; `docker compose start n2` brings it back
```

The Compose files have not been run yet (Docker wasn't available while they were written).

### Single node

The Phase 1 single-node store is still there too:

```sh
cargo run --release --bin raftkv-single -- --addr 127.0.0.1:7000 --data data/single
cargo run --release --bin raftkv-cli -- --addr 127.0.0.1:7000 put color blue
```

## Running the tests

```sh
cargo test
```

This includes:

- **Phase 1 crash test:** eight clients write to the server while it is force-killed
  five times in a row, and every acknowledged write must survive each restart.
- **Phase 2 election test:** 10,000 seeded simulations of clusters on a lossy,
  partitioned network. No term may ever have two leaders, and once the network
  heals, every node must follow a single leader.
- **Phase 3 replication test:** 10,000 seeded simulations with commands flowing
  through a lossy network. Every apply on every node is checked: two nodes may never
  apply different commands at the same log index, and once the network heals, every
  node must hold an identical key-value map.
- **Phase 4 linearizability test:** 10,000 seeded simulations where clients send
  requests over a faulty network while nodes crash and restart. Every answer the
  clients got is checked by a linearizability checker: the whole history must be
  explainable by a single copy of the data. Deliberately broken versions of the store
  are caught, and failing seeds replay exactly.
- **Phase 5 failover test:** three real server processes under load from 16 clients.
  The leader is force-killed mid-load; writes must resume within 2 seconds (they
  resume in about 0.43s), every acknowledged write must read back correctly, and the
  killed node must catch up after it restarts.
- **Phase 6 snapshot tests:** 10,000 seeded simulations with nodes snapshotting every
  1 to 50 entries under the full fault mix, plus a planted snapshot bug that must be
  caught. With real processes: a cluster takes 20,000 writes and its log files must stay
  small, and a node that missed all of it must catch up by snapshot (it takes under a second).

## The simulator

Raft is tested in a deterministic simulator. One seed number decides everything:
cluster size, message loss, delays, duplicates, network partitions, node crashes and
what the clients do. The same seed always replays the exact same run, so any failure
can be reproduced. At the end of each run, a linearizability checker examines every
answer the clients received.

```sh
cargo run --release --bin raftkv-sim -- --seeds 10000          # run many seeds
cargo run --release --bin raftkv-sim -- --seed 7 --verbose     # replay one, step by step
```

The same `raft.rs` code runs in the simulator and in the real server.

## Project layout

```
src/
  kv.rs                 the state machine: a map of keys to values, with exactly-once requests
  wal.rs                write-ahead log: checksummed, fsynced, recovers from torn writes
  protocol.rs           client protocol: one JSON request/response per line over TCP
  client.rs             clients: one server, or a whole cluster (finds the leader, retries safely)
  raft.rs               the Raft node: elections, replication, commit, snapshots (pure logic, no I/O)
  storage.rs            Raft's durable state and snapshots: on disk (via the WAL), or in memory for tests
  linearizability.rs    checks that a history of client operations is linearizable
  sim.rs                deterministic simulator: faulty network, crashes, clients, checks
  bin/
    raftkv-server.rs    a cluster node: tokio + TCP around raft.rs
    raftkv-cli.rs       command-line client
    raftkv-bench.rs     load generator (raftkv or etcd) with per-second stats and failover stall time
    raftkv-sim.rs       run or replay simulated clusters
    raftkv-single.rs    the Phase 1 single-node server
tests/
  phase1_crash_recovery.rs
  phase2_election.rs
  phase3_replication.rs
  phase4_linearizability.rs
  phase5_failover.rs
  phase6_snapshots.rs
scripts/
  failover-demo.ps1     kill the leader mid-benchmark and watch it recover
  benchmark.ps1         benchmark raftkv (and optionally etcd) and print a table
docs/
  phase-1.md ... phase-6.md
Dockerfile, docker-compose.yml
```

## Client protocol

Newline-delimited JSON over TCP. Each request line gets exactly one response line.

```text
-> {"Put":{"key":"color","value":"blue"}}
<- {"Value":null}
-> {"Get":{"key":"color"}}
<- {"Value":"blue"}
```

`Put` and `Delete` return the previous value; `Get` returns the current value
(`null` if the key doesn't exist).

Cluster clients wrap requests with a client id and request number, so a request
retried after a leader change runs at most once. A node that isn't the leader
says where the leader is:

```text
-> {"client":8812,"seq":0,"req":{"Put":{"key":"color","value":"blue"}}}
<- {"NotLeader":{"leader":"127.0.0.1:7002"}}
```
