# Phase 6: Snapshots, log compaction, and benchmarks against etcd

**Done when:** you have a throughput and latency table.

## Like you're 5

Every friend's diary keeps growing, one line per request, forever. After a million requests,
the diary is huge, and a friend who's been away for a week would have to copy every single
line they missed.

So every so often, each friend **takes a photo of their toy box** (a snapshot). The photo shows
exactly what's in every drawer right now, so all the diary pages before it can go in the bin.
The diary stays short.

When a friend comes back after a long time away, the boss doesn't read them a week of diary
pages. It just **hands them the photo**: "Here's what the toy box looks like now. Copy this,
then I'll read you the last few lines." They're caught up in under a second.

Then we have a race. A famous, grown-up toy box called **etcd** (it's what Kubernetes uses to
remember everything) does the same jobs as ours, on the same computer, and we time both.

## What was built

| File | What changed |
|---|---|
| `src/raft.rs` | After every N applied entries (`snapshot_every`, default 10,000), a node saves its whole key-value map as a snapshot and drops the log entries it covers. A leader whose follower needs entries that are already gone sends `InstallSnapshot` instead. A follower that receives one replaces its state with it, keeping any later log entries that still agree. |
| `src/storage.rs` | Snapshots on disk. Taking one **atomically rewrites** the log file as (snapshot, term and vote, remaining entries): write a new file, fsync it, rename it over the old one. A crash leaves either the old file or the new one, never half of each. On restart, a node loads the snapshot and replays only what comes after it. |
| `src/kv.rs` | Unchanged, but worth noting: the snapshot includes each client's last request number and answer, so "run each request at most once" still holds across snapshots. |
| `src/sim.rs` | Most seeds now snapshot every 5, 20 or 100 entries, so snapshots (and sending them to lagging followers) happen constantly under every kind of fault. A new check makes sure a node only ever installs a snapshot of entries the cluster really committed. |
| `src/bin/raftkv-server.rs` | `--snapshot-every N`, and the snapshot position in `status`. Clients whose requests were folded into an installed snapshot are told to retry, which is safe thanks to request numbering. |
| `src/bin/raftkv-bench.rs` | `--etcd`: the same workload, sent to etcd through its JSON HTTP API, so both systems are measured by the same code. |
| `scripts/benchmark.ps1` | Runs five workloads against a 3-node raftkv cluster, then a 3-node etcd cluster, and prints the table. |
| `tests/phase6_snapshots.rs` | Snapshot tests: simulated and with real processes. |

### What changed from Phase 5

Phase 5's cluster worked, but its diary grew forever. A node that missed 25,000 entries had
to copy them back 64 at a time. Now the log stays short, the disk stays small, and a node that
was away for any length of time catches up by receiving a single snapshot.

## How snapshots were tested

- **10,000 simulated seeds** with every node snapshotting every 1 to 50 entries, under the full
  Phase 4 fault mix (loss, duplicates, partitions, crashes, restarts): zero failures. 73,307 snapshots
  were sent to followers that had fallen too far behind, and 1.4 million client operations were
  checked for linearizability. An extra 20,000 seeds of the normal mix (112,938 snapshots installed)
  also passed.
- **A planted bug** (a follower that ignores the data in a snapshot it receives) was caught in 515 of
  1,000 seeds, both by the "everyone has the same map at the end" check and by the linearizability checker.
- **Real processes:** a 3-node cluster that snapshots every 500 entries took 20,000 writes with one node
  switched off. Afterwards, each running node's log file was about **63-70 KB**. Then the third node
  was started with an empty disk. The entries it needed were long gone, so the leader sent its snapshot,
  and the node **caught up to index 20,001 in 0.82 seconds**. It then served reads correctly with
  another node switched off.
- Unit tests cover a far-behind follower getting a snapshot, restarting from a snapshot, and the disk
  format surviving a compaction plus later writes.

## The benchmark

Both systems ran as 3-node clusters on the same machine, one after the other, with their data on the
same disk. Both were driven by `raftkv-bench`: 1,000 keys, 100-byte values, 10 seconds per workload.
Every number is the **median of three full runs**. All runs finished with **zero errors**.

**Machine:** Intel Core i5-14400F (10 cores, 16 threads), 16 GB RAM, Lexar NQ7A1 1 TB NVMe SSD, Windows 11.
**Versions:** raftkv (this repo, release build) and etcd v3.7.4 (official Windows release, default settings).

| Workload | System | Throughput (ops/s) | p50 latency (ms) | p99 latency (ms) |
|---|---|---:|---:|---:|
| Writes, 1 client | raftkv | 177 | 5.86 | 7.21 |
| | etcd | 190 | 4.89 | 12.67 |
| Writes, 16 clients | raftkv | 968 | 16.86 | 22.25 |
| | etcd | 793 | 19.80 | 38.02 |
| Writes, 64 clients | raftkv | 3,512 | 18.18 | 26.95 |
| | etcd | 2,453 | 25.72 | 50.02 |
| Reads, 64 clients | raftkv | 3,532 | 18.03 | 36.43 |
| | etcd | 6,793 | 8.22 | 31.64 |
| 50/50 mix, 64 clients | raftkv | 3,516 | 18.07 | 32.36 |
| | etcd | 2,013 | 28.95 | 67.00 |

Every read is linearizable in both systems (etcd's default for reads).

### What the numbers say

- **One client at a time, writes:** etcd is a little quicker (190 vs 177 per second). With one client,
  each write is pure waiting: two fsyncs in a row, on the leader and then on a follower. Both systems
  spend about 5 ms per write doing exactly that.
- **Many clients, writes:** raftkv is ahead (3,512 vs 2,453 per second at 64 clients) and has about half
  the p99 latency. Both systems batch many writes into each fsync. etcd also does more work per write: it
  keeps every old version of every key (for its "watch" and "history" features) in a B-tree database
  on disk, as well as its log. raftkv only keeps the latest value in memory.
- **Reads:** etcd is about **twice as fast**, at a third of the latency. This is the biggest difference,
  and it has a clear cause. raftkv sends every read through the log, so a read waits for the same fsyncs
  as a write. etcd uses **ReadIndex**: the leader checks with a majority that it's still the leader, then
  answers from memory, with no disk write at all. It's just as linearizable and much cheaper. It's the
  roadmap's stretch goal ("fast reads through leader leases"), and the obvious next improvement.

### Caveats

- **etcd was driven through its JSON HTTP gateway**, not its native gRPC API, because the gateway is easy
  to speak from the shared benchmark tool. Real etcd clients use gRPC, which is likely faster, so these
  etcd numbers are probably on the low side.
- **One machine, loopback network.** All six processes shared the same CPU and the same SSD. On real
  separate machines, network round trips would add latency to both systems.
- **Windows fsync is slow**, and fsync dominates the write numbers for both systems. Linux numbers would
  be different for both.
- **etcd does more.** It offers versions, watches, leases and transactions; raftkv is a plain key-value
  store. This is a comparison of the same basic job, not of everything etcd can do.
- A 3-second trial run showed etcd reads at about 22,000 per second, but every 10-second run landed
  between 6,500 and 6,900. The table uses the 10-second runs.

## Try it

```powershell
powershell -ExecutionPolicy Bypass -File scripts\benchmark.ps1
```

```powershell
powershell -ExecutionPolicy Bypass -File scripts\benchmark.ps1 -Etcd C:\path\to\etcd.exe
```

The first benchmarks raftkv on its own. The second also benchmarks etcd, given the path to an `etcd.exe`
from etcd's official releases.
