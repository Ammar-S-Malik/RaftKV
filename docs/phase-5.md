# Phase 5: A real networked cluster

**Done when:** you can kill the leader mid-benchmark and the cluster recovers.

## Like you're 5

Until now, the friends lived in a pretend playground where we controlled every note they
passed. Now they move into **real houses** (separate programs) and talk on **real
telephones** (TCP connections). Nothing is pretend any more: real disks, real network, real
clocks.

Then we do the scariest test there is. While lots of people are shouting requests at the
friends as fast as they can, we **unplug the boss's house** with no warning. The other
friends notice the boss has gone quiet, hold a vote, pick a new boss, and carry on. The people
shouting requests barely notice. They wait less than half a second and keep going. Nothing anyone
was told "done!" about gets lost. When the old boss's house is plugged back in, it reads its
diary from disk, finds out who the new boss is, and copies whatever it missed.

## What was built

| File | What it is |
|---|---|
| `src/bin/raftkv-server.rs` | A cluster node. One task (the "driver") owns the same `RaftNode` that was tested in the simulator. Around it, tokio tasks accept connections, read requests and peer messages, and keep a connection open to each peer. Each batch of events is fsynced **once** before any message goes out or any client is answered (group commit). |
| `src/storage.rs` | `FileDisk`: Raft's term, vote and log stored in the write-ahead log from Phase 1, fsynced before anything that depends on them leaves the node, and replayed on restart. |
| `src/raft.rs` | A durability fix for real disks: the leader now counts its own copy of an entry towards a majority only after that copy is fsynced (more below). |
| `src/protocol.rs` | Requests can now carry a client id and request number (`Call`), plus a `Status` request and a "not the leader, try this address" reply. |
| `src/client.rs` | `ClusterClient`: finds the leader, follows redirects, skips dead nodes quickly, and retries the **same numbered request** so a retry never runs twice. |
| `src/bin/raftkv-cli.rs` | `--cluster a,b,c` to talk to a cluster, and `status` to see every node's role, term and log position. |
| `src/bin/raftkv-bench.rs` | Load generator: many clients in parallel, a line of stats every second, and the **longest stall** (how long no request finished, which is the failover time as clients felt it). |
| `tests/phase5_failover.rs` | The "done when" test, with real processes. |
| `scripts/failover-demo.ps1` | The same thing as a demo you can watch. |
| `Dockerfile`, `docker-compose.yml` | A 3-node cluster in Docker. |

### What changed from Phase 4

The Raft logic itself barely changed. That was the point of writing it as pure logic with no
I/O: the code that passed 110,000 simulated disasters is the code running on the network now.
What's new is everything around it: TCP, real disks, a real clock (one tick = 10 ms), real
client and benchmark tools, and Docker. The exactly-once request numbering from Phase 4 is what
makes it safe for real clients to retry after a leader dies.

### A durability bug that only real disks could have

In the simulator, every write to "disk" is instantly safe. On a real machine it isn't safe until
it's fsynced. The leader used to count **itself** as one of the "more than half" copies of a new
entry as soon as it wrote the entry, before the fsync. With 3 nodes: the leader (not yet fsynced)
plus one follower (fsynced) is 2 of 3, so the entry is "committed" and the client is told "done!".
If the leader then crashes, its copy is gone, only 1 of 3 nodes has the entry, and the other two can
elect a leader without it. A promise would be broken. Now the leader counts its own copy only once
it's fsynced, which costs nothing extra, because the leader fsyncs each batch anyway.

## How it was tested

**`tests/phase5_failover.rs`** starts three real server processes, has 16 client threads write as
fast as they can, force-kills the leader (no warning, no cleanup), keeps writing, then restarts it.
Over four runs:

| Run | Leader killed | Writes before | Writes after | First write after the kill |
|---|---|---|---|---|
| 1 | node 1 | 2,119 | 2,861 | 432 ms |
| 2 | node 2 | 2,104 | 2,793 | 432 ms |
| 3 | node 3 | 2,129 | 2,903 | 433 ms |
| 4 | node 2 | 2,116 | 2,825 | 433 ms |

Every time, every acknowledged write (3,200 keys) read back with the right value, and the restarted
node caught up to the leader. About 430 ms is what you'd expect: up to 300 ms for followers to
notice the silence (the election timeout), plus the vote, plus clients finding the new leader.

**The demo** (`scripts/failover-demo.ps1`): 32 clients for 20 seconds, leader killed at t=8s:

```
t=  7s     2102 ops/s  p50   15.78 ms  p99   20.99 ms
t=  8s     1866 ops/s  p50   15.95 ms  p99   20.98 ms
>>> killed the leader, node 1
t=  9s     1514 ops/s  p50   14.29 ms  p99  438.85 ms
t= 10s     2351 ops/s  p50   14.01 ms  p99   17.94 ms
...
total: 43397 ops in 20s = 2170 ops/s, 0 errors
longest stall (no request finished): 427 ms
```

Writes run at about 2,100 per second with 32 clients on this Windows laptop. Each write waits for
two fsyncs in a row (the leader's and a follower's), and fsync is slow on Windows. Phase 6 measures
performance properly.

Two Windows-specific slowdowns were found and fixed along the way. Connecting to a dead port on
localhost takes about 2 seconds on Windows, so both the client and the peer links now give up on a
connection after 300 ms and move on. Before that fix, a write right after a leader died took 2 seconds
instead of 0.4.

**Docker:** the `Dockerfile` and `docker-compose.yml` were written but **not run**, because Docker
isn't installed on the development machine. They use only standard features, but treat them as untested.

## Try it

Start a cluster in three terminals:

```powershell
cargo run --release --bin raftkv-server -- --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

```powershell
cargo run --release --bin raftkv-server -- --id 2 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

```powershell
cargo run --release --bin raftkv-server -- --id 3 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

Then, from a fourth:

```powershell
cargo run --release --bin raftkv-cli -- --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 put color blue
```

```powershell
cargo run --release --bin raftkv-cli -- --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 status
```

Or run the whole kill-the-leader demo:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\failover-demo.ps1
```

With Docker (untested, see above):

```powershell
docker compose up -d --build
```

```powershell
docker compose run --rm bench
```
