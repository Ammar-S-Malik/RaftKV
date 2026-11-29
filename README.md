# RaftKV

A linearizable, fault-tolerant key-value store in Rust, built from scratch on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf). There is no consensus library;
leader election, log replication, snapshots, membership changes, durable storage, the network
layer, and the testing infrastructure are all implemented here, in about 5,600 lines (not counting
tests), with no dependencies beyond serde, tokio, rand and crc32fast.

The core Raft implementation is a pure state machine with no I/O. That lets the exact same code
run in a **deterministic simulator**, where it has been tested against more than 100,000 randomized
fault scenarios with a **linearizability checker**, and in a real **tokio/TCP cluster**.

## Highlights

- **Raft from the paper and the dissertation:** leader election with **pre-vote** and
  **check-quorum**, log replication with conflict back-off, the current-term commit rule (Figure 8),
  log compaction, and snapshots in a checksummed binary format, sent in chunks.
- **Membership changes**, one server at a time: new nodes catch up as non-voting learners before
  they count, and a removed leader steps down once its removal commits.
- **Linearizable reads and writes**, verified by a Wing-Gong/Lowe checker (the approach used by
  Knossos and Porcupine) over every client operation in every simulated run. Reads use
  **ReadIndex**: no log entry, just a heartbeat round, which makes them about 45 times faster.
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
- **Benchmarked against etcd** on the same hardware. On Linux, with etcd over native gRPC, RaftKV
  reached 3.4x etcd's write throughput at a third of its p99 latency ([`bench/`](bench/)).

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
- **Reads use ReadIndex.** The leader confirms with a majority that it still leads, waits until it
  has applied everything committed when the read arrived (and every entry already in its log, so a
  read always sees writes sent before it), and answers from its map. That's linearizable without
  relying on clocks, and writes nothing to the log (`--read-path log` keeps the old way).
- **Binary on the inside.** Log records and peer messages use a compact varint encoding
  ([`wire.rs`](src/wire.rs)); only the client protocol is JSON.

## Correctness testing

`cargo test` runs 101 tests, including:

| Test | What it checks |
|---|---|
| Crash recovery | 8 clients write while the single-node server is `kill -9`ed five times; every acknowledged write must survive. |
| Election safety | 10,000 seeded simulations on lossy, partitioned networks: never two leaders in a term, and a single stable leader once the network heals. |
| State machine safety | 10,000 seeds: every apply on every node is cross-checked, so no two nodes ever apply different commands at the same index. |
| Linearizability | 10,000 seeds with loss, duplication, partitions, crashes (some mid-step, losing unsynced writes) and restarts: the full client history must be linearizable. |
| Failover | 3 real server processes under load; the leader is force-killed. Writes must resume quickly and every acknowledged write must read back. |
| Snapshots | 10,000 seeds snapshotting every 1-50 entries, plus a real cluster where a node that missed 20,000 writes catches up by snapshot (in under a second). |
| Hardening | Real processes: a leader that steps down answers waiting clients at once; a cut-off leader times requests out; forged peer connections are refused; oversized requests are refused; nodes compacting every 200 entries survive `kill -9` under load. Simulated: client sessions expire safely. |
| Phase 8 features | Simulated: ReadIndex reads with and without check-quorum, snapshots in 16-byte to 1 MiB chunks, and random membership changes during faults, all under every check above. Real processes: gets write nothing to the log, a cut-off leader never answers a read, a node catches up through 110+ snapshot chunks, and a cluster grows from 3 to 5 nodes (losing its leader in between) and shrinks back to 3 with no acknowledged write lost. |

**The checks are themselves tested.** The simulator can switch on deliberately planted bugs, and
the test suite asserts that each one is caught:

- double voting
- skipping the log-matching check
- stale local reads
- ignoring snapshot data
- sending messages before the disk is synced
- a session lifetime too short to be safe
- granting pre-votes while a leader is active
- answering ReadIndex reads without the majority check
- taking snapshot chunks in any order
- overlapping membership changes
- going by the latest committed config instead of the latest one in the log
- answering an old term's heartbeat with its read round, so it confirms a later read

Beyond the test suite, 110,000 simulated seeds were run from the command line with no violations:

- 12.3 million client operations checked (4.15 million of them reads answered by ReadIndex)
- 780,342 node crashes, 465,550 of them mid-step
- 128,158 membership changes
- 7,161 client sessions expired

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
- **Repeating anonymous client ids:** plain requests got ids that started again on every node and after
  every restart, so a new request could be taken for an old one and never run. Fixed in Phase 8.
- **Membership liveness:** the first version of membership changes could get stuck with no leader in
  three different ways (a leader removing itself, then losing leadership; removed nodes disrupting
  through a lagging member). Each was found by a simulator seed and fixed; see
  [`docs/phase-8.md`](docs/phase-8.md).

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
- **Reads:** in this run etcd was about 2x faster, because it served linearizable reads with ReadIndex
  while RaftKV sent reads through the log. RaftKV now uses ReadIndex too (see below).
- **Caveats:** etcd was driven through its JSON HTTP gateway rather than native gRPC, so its numbers are
  likely conservative. All processes shared one machine and loopback networking, and Windows fsync
  latency dominates single-client writes for both systems.

Full method and analysis: [`docs/phase-6.md`](docs/phase-6.md).

**ReadIndex (Phase 8).** The same script, RaftKV only, three 10-second runs on one night, before and
after switching reads to ReadIndex:

| Workload | Before (reads through the log) | After (ReadIndex) |
|---|---:|---:|
| Reads, 64 clients | 3,432 / 3,552 / 3,284 ops/s | 158,990 / 160,221 / 160,875 ops/s |
| Reads p50 / p99 | about 18 / 27 ms | 0.41 / 0.68 ms |
| Writes, 64 clients | 3,474 / 3,430 / 3,387 ops/s | 3,158 / 3,124 / 3,684 ops/s |
| 50/50 mix, 64 clients | 3,558 / 3,766 / 3,067 ops/s | 3,449 / 3,660 / 3,315 ops/s |

The 50/50 mix doesn't improve. The heartbeat that confirms a read also carries the writes' new
entries, and followers answer only after fsyncing them. etcd wasn't run again (it isn't on this
machine), so the etcd column above is still the Phase 6 run. Comparing it with these numbers would
mix two different days and etcd's slower HTTP gateway. Details: [`docs/phase-8.md`](docs/phase-8.md).

**Linux rerun, etcd over native gRPC.** 3-node clusters on a 2-vCPU Linux machine, etcd v3.7.4 with
default settings, clients connected to each leader, median of three 10-second runs, zero errors:

| Workload | RaftKV ops/s | RaftKV p99 (ms) | etcd ops/s | etcd p99 (ms) |
|---|---:|---:|---:|---:|
| Writes, 1 client | 1,733 | 1.08 | 1,148 | 1.79 |
| Writes, 16 clients | 12,186 | 2.93 | 4,473 | 7.65 |
| Writes, 64 clients | 28,676 | 4.88 | 8,318 | 14.83 |
| Reads, 64 clients | 73,454 | 1.68 | 17,680 | 8.11 |
| 50/50 mix, 64 clients | 29,315 | 4.94 | 9,423 | 13.88 |

This run is CPU-bound (fsync takes 0.17 ms on this machine), so it measures work per operation: RaftKV
does about a third of etcd's. Expect a smaller gap on machines with many cores. The HTTP gateway and
follower forwarding used in Phase 6 cost etcd about 1.5x on writes. Method, raw data and scripts:
[`bench/`](bench/README.md).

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

Grow the cluster: start a fourth node with `--join` (its `--peers` lists the existing cluster and
itself), then add it. It catches up as a non-voter first. `remove-node` takes a node out.

```sh
cargo run --release --bin raftkv-server -- --id 4 --join --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003,4=127.0.0.1:7004
cargo run --release --bin raftkv-cli -- add-node 4 127.0.0.1:7004
cargo run --release --bin raftkv-cli -- status        # lists the members
cargo run --release --bin raftkv-cli -- remove-node 4
```

Run the deterministic simulator, or replay a single seed step by step:

```sh
cargo run --release --bin raftkv-sim -- --seeds 10000
cargo run --release --bin raftkv-sim -- --seed 7 --verbose
cargo run --release --bin raftkv-sim -- --seed 1 --bug-stale-reads --verbose   # watch a planted bug get caught
cargo run --release --bin raftkv-sim -- --seeds 10000 --membership             # add and remove nodes in every seed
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
| `--peers 1=HOST:PORT,...` | Every node in the cluster, including this one (once a membership change is in the log, that's used instead) | required |
| `--listen HOST:PORT` | Address to bind | this node's address in `--peers` |
| `--data DIR` | Where the Raft log and snapshots are stored | `data/n<id>` |
| `--snapshot-every N` | Snapshot and compact after N applied entries | 10,000 |
| `--snapshot-chunk BYTES` | Most snapshot bytes per message when sending a snapshot to a follower (at most 4 MiB) | 1 MiB |
| `--request-timeout-ms N` | Give up on a request whose entry hasn't committed after N ms (the client retries safely) | 5,000 |
| `--cluster-token TOKEN` | Shared secret peers must present (or set `RAFTKV_CLUSTER_TOKEN`, which keeps it out of the process list) | none |
| `--read-path index\|log` | Answer gets with ReadIndex, or through the log | `index` |
| `--no-pre-vote` | Start elections without asking for pre-votes first | pre-vote on |
| `--no-check-quorum` | Keep leading even when a majority can't be reached | check-quorum on |
| `--join` | Start as a node waiting to be added to an existing cluster | off |

Client sessions (which stop retries running twice) expire after an hour unused, by leader timestamps
written into the log, so every node expires the same ones.

## Client protocol

Newline-delimited JSON over TCP; each request line gets one response line, in order. Requests may be
pipelined (up to 256 waiting per connection); pipelined requests are concurrent, except that a get
always sees the writes sent before it. Cluster clients include
a client id and sequence number so that retries are applied at most once:

```text
-> {"client":8812,"seq":0,"req":{"Put":{"key":"color","value":"blue"}}}
<- {"NotLeader":{"leader":"127.0.0.1:7002"}}
-> {"client":8812,"seq":0,"req":{"Put":{"key":"color","value":"blue"}}}
<- {"Value":null}
```

Requests without a number are run at most once too, but the server keeps no session for them, so
they can't be retried safely on another connection. A numbered request older than its client's latest
is not run, and gets an `Error` saying so.

`Put` and `Delete` return the previous value, and `Get` returns the current value. `Status` reports a
node's role, term, leader, commit index, snapshot index and the cluster's members. `AddNode` and
`RemoveNode` change the members, and are answered once the change is committed.

## Project layout

```
src/
  raft.rs               Raft: elections, replication, commit, snapshots, ReadIndex, membership (pure state machine)
  storage.rs            Disk trait; file-backed and in-memory implementations
  wal.rs                Checksummed write-ahead log (headers too) with torn-write recovery and atomic rewrite
  kv.rs                 Key-value state machine with per-client deduplication; binary snapshot format
  codec.rs              Varints, length-prefixed strings and base64 (hand-written)
  wire.rs               Binary encoding of log entries and peer messages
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
bench/                  Linux benchmark against etcd over native gRPC, with raw results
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
8. [Pre-vote, ReadIndex, binary chunked snapshots and membership changes](docs/phase-8.md)
9. [Review fixes: a ReadIndex bug, binary encoding, WAL v2, pipelining](docs/phase-9.md)

## Limitations and future work

- **Reads in a mixed workload** wait for followers to fsync, because the heartbeat that confirms them
  also carries new entries. Separate, empty heartbeats for read rounds would fix that.
- **Single-server membership changes only** (no joint consensus), and no leadership transfer. Nodes
  being added are tracked only by the leader, so if the leader changes during an add, the operator
  retries it.
- **Single Raft group.** Sharding the keyspace across multiple Raft groups would scale writes.
- **Serializing the map still pauses the node** during compaction (about 93 ms at a million keys); the
  file itself is written in the background. The binary format is only about 4% smaller than JSON for
  text values, though it loads twice as fast.
- **No client authentication or encryption.** The cluster token only keeps stray processes from posing as
  peers. A node that has no leader, or is waiting to join, also lets in peers it hasn't heard of (a new
  member may be leading), so then the token is the only check.
- **Session expiry trusts leader clocks** to agree to within much less than the session lifetime (an hour).
- **No rolling upgrades across peer protocol versions.** Phase 9 nodes speak peer protocol 2 (binary)
  and refuse older nodes, so upgrade every node together. Data directories from older versions are
  read as they are and rewritten in the new format when opened.

## License

MIT; see [LICENSE](LICENSE).
