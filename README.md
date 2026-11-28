# RaftKV

A linearizable, fault-tolerant key-value store in Rust, built from scratch on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf). There is no consensus library;
leader election, log replication, snapshots, durable storage, the network layer, and the
testing infrastructure are all implemented here, in about 4,700 lines.

The core Raft implementation is a pure state machine with no I/O. That lets the exact same code
run in a **deterministic simulator**, where it has been tested against more than 100,000 randomized
fault scenarios with a **linearizability checker**, and in a real **tokio/TCP cluster**.

## Highlights

- **Raft from the paper:** leader election, log replication with conflict back-off, the
  current-term commit rule (Figure 8), snapshots with `InstallSnapshot`, and log compaction.
- **Linearizable reads and writes**, verified by a Wing-Gong/Lowe checker (the approach used by
  Knossos and Porcupine) over every client operation in every simulated run.
- **Exactly-once semantics:** clients number their requests, and the state machine deduplicates
  retries and network duplicates (Raft dissertation, section 6.3).
- **Deterministic simulation testing:** a single seed controls message loss, duplication, delay and
  reordering, network partitions, node crashes (including mid-step crashes that lose unsynced writes)
  and restarts, and client behaviour. Any failure replays exactly.
- **Durability:** a checksummed write-ahead log with group commit, torn-write recovery and background
  compaction. No acknowledged write is lost to `kill -9`.
- **Bounded resources:** bounded queues with peer traffic first, capped client connections and request
  sizes, and client sessions that expire deterministically by leader timestamps in the log.
- **Leader failover in about 430 ms** under load, with zero lost writes.
- **Benchmarked against etcd** on the same hardware, using the same load generator.

## Architecture

```
            clients (CLI, benchmark, library)
                         |
                  JSON lines over TCP
                         |
   +---------------------v----------------------+
   |               raftkv-server                |     one process per node
   |                                            |
   |   connection tasks --> 2 bounded queues    |
   |                            |               |
   |                     +------v------+        |
   |      10 ms tick --> |  RaftNode   | -----> peer sender tasks --> other nodes
   |                     | (raft.rs)   |        |
   |                     +------+------+        |
   |                            |               |
   |          KvStore (kv.rs)   |   FileDisk (storage.rs)
   |          applied commands  |   term, vote, log, snapshots
   |                            |   on a checksummed WAL (wal.rs)
   +--------------------------------------------+
```

- **`RaftNode` has no I/O.** Time advances only through `tick()`, messages arrive only through
  `step()`, and output is drained with `take_messages()` and `take_applied()`. Storage is behind a
  small `Disk` trait, with an in-memory implementation for the simulator and a file-backed one for
  the server.
- **One driver task owns the node.** It processes a batch of events, fsyncs **once** for the whole
  batch, and only then sends messages and answers clients (group commit).
- **Durability before visibility.** A node never sends a message that depends on state it hasn't
  fsynced, and a leader counts its own copy of an entry towards a majority only once it's durable.
- **Reads go through the log**, which makes them linearizable without relying on clocks.

## Correctness testing

`cargo test` runs 56 tests, including:

| Test | What it checks |
|---|---|
| Crash recovery | 8 clients write while the single-node server is `kill -9`ed five times; every acknowledged write must survive. |
| Election safety | 10,000 seeded simulations on lossy, partitioned networks: never two leaders in a term, and a single stable leader once the network heals. |
| State machine safety | 10,000 seeds: every apply on every node is cross-checked, so no two nodes ever apply different commands at the same index. |
| Linearizability | 10,000 seeds with loss, duplication, partitions, crashes (some mid-step, losing unsynced writes) and restarts: the full client history must be linearizable. |
| Failover | 3 real server processes under load; the leader is force-killed. Writes must resume quickly and every acknowledged write must read back. |
| Snapshots | 10,000 seeds snapshotting every 1-50 entries, plus a real cluster where a node that missed 20,000 writes catches up by snapshot (in under a second). |
| Hardening | Real processes: a leader that steps down answers waiting clients at once; a cut-off leader times requests out; forged peer connections are refused; oversized requests are refused; nodes compacting every 200 entries survive `kill -9` under load. Simulated: client sessions expire safely. |

**The checks are themselves tested.** The simulator can switch on deliberately planted bugs
(double voting, skipping the log-matching check, stale local reads, ignoring snapshot data, sending
messages before the disk is synced, a session lifetime too short to be safe), and the test suite
asserts that each one is caught.

Beyond the test suite, 110,000 simulated seeds were run from the command line with no violations:
11.8 million client operations checked, 786,698 node crashes (471,869 of them mid-step), and 7,725
client sessions expired.

### Bugs found by testing

Testing found real bugs during development. These are written up in [`docs/`](docs/):

- **Duplicate execution:** a request that the network delivered twice was applied twice, which broke
  linearizability. Fixed with client sessions and per-client deduplication.
- **Unsafe client retry logic:** a client treated a "not leader" reply to one copy of a request as proof
  that no copy had run. Fixed by always retrying the same numbered request.
- **Leader durability:** the leader counted its own un-fsynced entry towards a majority, so a crash could
  lose a committed write. Fixed by tracking the durable index separately.
- **Liveness:** with message delays longer than the election timeout, lagging nodes kept forcing
  elections. Diagnosed by replaying the failing seed.
- **Reused request number:** after a timeout, the cluster client gave its next request the same number.
  If the timed-out request had run, the next one was taken for a retry: it got the old answer and never
  ran. Found in the Phase 7 review and fixed, with a regression test.

## Benchmarks

3-node RaftKV and 3-node etcd v3.7.4 clusters on the same machine (Intel Core i5-14400F, NVMe SSD,
Windows 11), both driven by the same load generator: 1,000 keys, 100-byte values, median of three
10-second runs, zero errors. All reads are linearizable.

| Workload | RaftKV ops/s | RaftKV p50 / p99 (ms) | etcd ops/s | etcd p50 / p99 (ms) |
|---|---:|---:|---:|---:|
| Writes, 1 client | 177 | 5.86 / 7.21 | 190 | 4.89 / 12.67 |
| Writes, 16 clients | 968 | 16.86 / 22.25 | 793 | 19.80 / 38.02 |
| Writes, 64 clients | 3,512 | 18.18 / 26.95 | 2,453 | 25.72 / 50.02 |
| Reads, 64 clients | 3,532 | 18.03 / 36.43 | 6,793 | 8.22 / 31.64 |
| 50/50 mix, 64 clients | 3,516 | 18.07 / 32.36 | 2,013 | 28.95 / 67.00 |

- **Concurrent writes:** RaftKV achieves about 43% more throughput and about half the p99 latency. Both systems
  batch fsyncs. etcd also maintains a multi-version store on disk, so it does more work per write.
- **Reads:** etcd is about 2x faster, because it serves linearizable reads with ReadIndex (confirming
  leadership with a quorum, without writing to the log), while RaftKV sends reads through the log.
- **Caveats:** etcd was driven through its JSON HTTP gateway rather than native gRPC, so its numbers are
  likely conservative. All processes shared one machine and loopback networking, and Windows fsync
  latency dominates single-client writes for both systems.

Full method and analysis: [`docs/phase-6.md`](docs/phase-6.md).

**Failover under load** (32 clients, leader force-killed at t=8s):

```
t=  8s     1866 ops/s  p50   15.95 ms  p99   20.98 ms
t=  9s     1514 ops/s  p50   14.29 ms  p99  438.85 ms    <- leader killed, new leader elected
t= 10s     2351 ops/s  p50   14.01 ms  p99   17.94 ms
total: 43397 ops in 20s, 0 errors; longest stall 427 ms
```

## Getting started

Requires a stable [Rust toolchain](https://rustup.rs/).

```sh
cargo build --release
cargo test
```

Start a 3-node cluster (one terminal per node):

```sh
cargo run --release --bin raftkv-server -- --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
cargo run --release --bin raftkv-server -- --id 2 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
cargo run --release --bin raftkv-server -- --id 3 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

Use it (the client finds the leader and follows redirects):

```sh
export RAFTKV_CLUSTER=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
cargo run --release --bin raftkv-cli -- put color blue
cargo run --release --bin raftkv-cli -- get color
cargo run --release --bin raftkv-cli -- status
```

Load-test it:

```sh
cargo run --release --bin raftkv-bench -- --cluster $RAFTKV_CLUSTER --clients 32 --seconds 20
```

Run the deterministic simulator, or replay a single seed step by step:

```sh
cargo run --release --bin raftkv-sim -- --seeds 10000
cargo run --release --bin raftkv-sim -- --seed 7 --verbose
cargo run --release --bin raftkv-sim -- --seed 1 --bug-stale-reads --verbose   # watch a planted bug get caught
```

On Windows, `scripts/failover-demo.ps1` runs the failover demo above, and `scripts/benchmark.ps1`
reproduces the benchmark table (pass `-Etcd path\to\etcd.exe` to include etcd).

A `Dockerfile` and a 3-node `docker-compose.yml` are included and tested (election, reads and writes,
a force-killed leader under load, and restarts from the data volumes):

```sh
docker compose up -d --build
docker compose run --rm cli status
docker compose run --rm cli put color blue
docker compose down -v
```

Inside Compose the nodes know each other as `n1:7000` to `n3:7000`, and "not the leader" replies name
those addresses, so use the `cli` and `bench` services (which run on the same network) rather than a
client on the host.

## Server options

| Flag | Meaning | Default |
|---|---|---|
| `--id N` | This node's id | required |
| `--peers 1=HOST:PORT,...` | Every node in the cluster, including this one | required |
| `--listen HOST:PORT` | Address to bind | this node's address in `--peers` |
| `--data DIR` | Where the Raft log and snapshots are stored | `data/n<id>` |
| `--snapshot-every N` | Snapshot and compact after N applied entries | 10,000 |
| `--request-timeout-ms N` | Give up on a request whose entry hasn't committed after N ms (the client retries safely) | 5,000 |
| `--cluster-token TOKEN` | Shared secret peers must present (or set `RAFTKV_CLUSTER_TOKEN`, which keeps it out of the process list) | none |

Client sessions (which stop retries running twice) expire after an hour unused, by leader timestamps
written into the log, so every node expires the same ones.

## Client protocol

Newline-delimited JSON over TCP; each request line gets one response line. Cluster clients include
a client id and sequence number so that retries are applied at most once:

```text
-> {"client":8812,"seq":0,"req":{"Put":{"key":"color","value":"blue"}}}
<- {"NotLeader":{"leader":"127.0.0.1:7002"}}
-> {"client":8812,"seq":0,"req":{"Put":{"key":"color","value":"blue"}}}
<- {"Value":null}
```

`Put` and `Delete` return the previous value, and `Get` returns the current value. `Status` reports a
node's role, term, leader, commit index and snapshot index.

## Project layout

```
src/
  raft.rs               Raft: elections, replication, commit, snapshots (pure state machine)
  storage.rs            Disk trait; file-backed and in-memory implementations
  wal.rs                Checksummed write-ahead log with torn-write recovery and atomic rewrite
  kv.rs                 Key-value state machine with per-client deduplication
  linearizability.rs    Linearizability checker (Wing-Gong search with memoization)
  sim.rs                Deterministic cluster simulator with fault injection
  client.rs             Single-node and cluster clients
  protocol.rs           Wire types
  bin/
    raftkv-server.rs    Cluster node (tokio + TCP)
    raftkv-cli.rs       Command-line client
    raftkv-bench.rs     Load generator (RaftKV or etcd)
    raftkv-sim.rs       Simulator runner and seed replay
    raftkv-single.rs    Single-node server (no replication)
tests/                  Integration tests (simulated and multi-process)
scripts/                Failover demo and benchmark scripts
docs/                   Design notes and test results for each stage of development
```

## Design notes

[`docs/`](docs/) documents how the system was built, one stage at a time. Each note covers what was
added, how it was tested, and what went wrong along the way:

1. [Single-node store and write-ahead log](docs/phase-1.md)
2. [Leader election and the deterministic simulator](docs/phase-2.md)
3. [Log replication and commit](docs/phase-3.md)
4. [Linearizability checking and fault injection](docs/phase-4.md)
5. [Networked cluster and failover](docs/phase-5.md)
6. [Snapshots, compaction and benchmarks](docs/phase-6.md)
7. [Hardening: crash testing, bounded resources, peer checks, Docker](docs/phase-7.md)

## Limitations and future work

- **Reads go through the log.** ReadIndex or leader leases would make linearizable reads about as cheap
  as etcd's (see benchmarks).
- **Fixed membership.** Cluster membership changes (joint consensus or single-server changes) are not
  implemented.
- **No pre-vote.** A node that rejoins after a partition can force an unnecessary election.
- **Single Raft group.** Sharding the keyspace across multiple Raft groups would scale writes.
- **Snapshots are sent in one message**, and the state machine is serialized as JSON. That suits small
  datasets; large ones would need chunked transfer and a compact binary format. Compaction writes its
  file in the background, but serializing the map still pauses the node (about 100 ms at a million keys).
- **No client authentication or encryption.** The cluster token only keeps stray processes from posing as
  peers.
- **Session expiry trusts leader clocks** to agree to within much less than the session lifetime (an hour).

## License

MIT; see [LICENSE](LICENSE).
