# Phase 7: Hardening

**Done when:** the eight weak spots found in the project review are fixed, each with a test that
fails without the fix.

## Like you're 5

Our friends with their diaries and toy boxes work. Phase 7 is the safety inspection: checking the
things that only go wrong on a bad day.

- **The pretend crashes were too gentle.** When we pretended a friend fainted, they always fainted
  *after* writing in their diary in pen. Real people can faint while the ink is still wet. Now the
  pretend faints happen at the worst moment too, and wet ink can smudge away.
- **A boss who got replaced kept people waiting.** If a friend stopped being the boss, the children
  queuing at their desk were never told. Now they're sent to the new boss straight away, and nobody
  waits forever, even at a desk nobody visits any more.
- **The boss kept re-sending the photo.** A friend who was far behind got a photo of the whole toy box
  every 50 milliseconds until they said "got it". Now the boss sends one and waits.
- **Taking the photo made everybody freeze.** While the boss copied the photo into the diary, nobody
  could ask it anything. Now a helper does the copying in the background.
- **Locks on the doors.** Anyone could knock, say "I'm friend number 2", and be believed. Now a friend
  has to be on the list, has to say only things as themselves, and can be asked for a password.
- **The "who asked what" notebook never got cleaned out.** Every child who ever asked anything stayed in
  it forever. Now a child who hasn't been seen for an hour is crossed out, and every friend crosses out
  the same children at the same moment, because they all go by the clock written in the diary, not by
  their own watches.
- **And one real bug:** if a child gave up on a question and asked a new one, the new question got the
  same number as the old one. If the old one had actually been answered, the friends thought the new
  question was the old one asked again, gave the old answer, and never did the new thing.

## What was built

| File | What changed |
|---|---|
| `src/storage.rs` | `MemDisk` (the simulator's disk) now behaves like a real one: writes sit in a cache until `sync`, and a crash keeps only some of the oldest unsynced writes. A new `Disk::compact` lets a disk write a compaction in the background; `FileDisk` does so on another thread while the old log keeps taking writes, then swaps the new file in. |
| `src/wal.rs` | The atomic rewrite is split in two, write a new file and then swap it in, so the first half can run on another thread. |
| `src/sim.rs` | Crashes can hit a node after it changed state but before it synced. Clients give up on a request after 1,000 ticks and move on, as real clients do, and sometimes pause long enough for their session to expire. A node that panics counts as a failed seed instead of stopping the whole run. Reports snapshots sent and sessions expired. |
| `src/raft.rs` | The leader remembers which followers have a snapshot on the way and doesn't resend it for 100 ticks. Local compaction uses `Disk::compact` and no longer marks anything as durable. Commands carry the leader's clock (`Payload::Cmd.time`). New planted bug: `send_before_sync`. |
| `src/kv.rs` | Client sessions expire after `session_ttl` (default 1 hour) without use, measured by the times in the log, so every node expires the same sessions at the same point. |
| `src/client.rs` | **Bug fix:** a `ClusterClient` request that times out no longer leaves its number for the next request. Random client ids stay below 2^62, clear of the ids the server gives anonymous connections. |
| `src/bin/raftkv-server.rs` | Waiting clients get "not the leader" the moment a leader steps down, and an error after `--request-timeout-ms` (default 5 s). Peer connections are checked (`--cluster-token`). Two bounded queues replace one unbounded one, with peer messages first. At most 4,096 client connections, and at most 1 MiB per request line. |
| `tests/phase7_hardening.rs` | Eight new tests, five of them with real server processes. |
| `LICENSE`, `.github/workflows/ci.yml`, `rustfmt.toml` | MIT license; CI that checks formatting, runs clippy with warnings as errors, runs every test and builds the Docker image; a formatter config matching the existing style. |

### What changed from Phase 6

Phase 6 made the system complete. Phase 7 makes it harder to break: the simulator now explores
crashes it couldn't before, the server can't be made to grow without limit or to trust a stranger,
and the stalls and wasted copies around snapshots are gone or much smaller.

## The eight fixes, and how each was tested

### 1. Crashes that lose unsynced writes

The old simulator always synced a node's disk straight after every step, and only crashed nodes
between steps, so there was never anything unsynced to lose. That meant it could not catch a node
that sends a message before its disk is synced, one of the easiest durability mistakes to make.

- **Now:** 20,000 seeds pass with **86,856 crashes landing mid-step**, each one losing a random
  suffix of the unsynced writes.
- **A new planted bug,** `send_before_sync`, is caught in **288 of 1,000 seeds**. With the old
  simulator, no seed could ever catch it.
- **What it found:** one simulator bookkeeping gap (not a Raft bug). A node could apply entries, save
  a snapshot of them (snapshots are durable at once) and crash before the simulator recorded the
  applies. Another node later installed that snapshot, and the check "someone applied this" fired.
  Seed 6283 replayed it. The simulator now records what a crashing node applied in memory, which also
  means more applies get checked.

### 2. A leader that steps down answers waiting clients

Before, a client waiting on a leader that lost its job only got an answer if the new leader happened
to overwrite its entry. A leader cut off from everyone never finds out it was replaced (there is no
"check quorum"), so its clients could wait forever.

- Now, the moment a node stops being leader, every waiting client gets "not the leader".
- Every request also has a deadline (`--request-timeout-ms`, default 5 s). Retrying after either
  answer is safe, because requests are numbered.
- **Tests:** a leader that loses both followers holds a put, the followers come back and elect a new
  leader, and the put is answered with "not the leader" in about 0.8 s. A cut-off leader answers
  "timed out" after 1.5 s when the deadline is 1.5 s.
- The first version of the step-down test failed in 3 of 6 runs. That turned out to be correct Raft
  behaviour: the restarted followers sometimes heard the old leader's heartbeat before their own
  election timer fired, so they rejoined it and the put simply succeeded. The test now restarts them on
  new ports, which the old leader can't reach, forcing a real election every time. It passed 8 of 8 runs.

### 3. No more snapshot on every heartbeat

A follower that needed a snapshot got the leader's whole map again every 50 ms until it answered.
Now the leader sends one and waits up to 100 ticks (about a second) before resending.

| 20,000 simulated seeds | Before | After |
|---|---:|---:|
| Snapshots sent | 844,652 | 159,542 (-81%) |
| Snapshots installed | 99,604 | 93,924 |

A unit test cuts a follower off for 300 ticks: it now gets 1 to 4 snapshots instead of 58.

### 4. Compaction in the background

Taking a snapshot used to freeze the node while it serialized the map, rewrote the log file, fsynced
it and renamed it. Measured on this machine:

| Keys in the map | Snapshot size | Node frozen, before | Node frozen, after |
|---:|---:|---:|---:|
| 10,000 | 1 MB | about 14 ms | about 2 ms |
| 100,000 | 11 MB | about 38 ms | about 12 ms |
| 1,000,000 | 114 MB | about 330 ms | about 116 ms |

330 ms is longer than an election timeout (150 to 300 ms): a big enough leader could cause an
election just by compacting. Now only turning the map into JSON (about 97 ms at a million keys)
happens on the node's own task. Writing, fsyncing and renaming happen on another thread, while new
writes keep going to the old log, which still holds everything. When the new file is ready, the next
sync adds whatever arrived in the meantime and swaps it in.

- Installing a snapshot from the leader stays synchronous, because the follower tells the leader it
  has it, so it must be on disk first.
- **Tests:** writes made during a background compaction survive it. A crash before the swap leaves the
  old, complete log. A real 3-node cluster compacting every 200 entries had nodes `kill -9`ed four
  times under load, with no acknowledged write lost (3 of 3 runs, about 2,000 keys each).
- The simulator models it too: a crash may or may not have swapped a compaction in.
- With this change, the `send_before_sync` bug sometimes made a leader hit its own internal assertion
  ("leader has its own log") and panic, which stopped the whole test run. The simulator now turns a
  panic into a violation for that seed, which is the right result for a planted bug.

### 5. Unchecked runs no longer count as passes

When the linearizability checker runs out of budget, it says "unknown". The Phase 4 sweep already
refused any unknowns, but the Phase 6 snapshot sweep counted them as passes. It now fails on any
(0 of 10,000 today), and `raftkv-sim` prints a warning with example seeds if one appears.

### 6. Peer connections are checked

Any connection that started with `{"peer":N}` used to be trusted, and the sender written inside each
message was never compared with N. Now:

- N must be another member of the cluster.
- Every message on the connection must be from N and addressed to this node.
- With `--cluster-token` (or the `RAFTKV_CLUSTER_TOKEN` environment variable), the peer must present
  the same token. It is compared in constant time.

Anything else is logged and disconnected. **The test** forges five kinds of peer: wrong token, no
token, a non-member, one claiming to be the node itself, and one sending messages as a third node.
Each sends a vote request for term 1000. Every connection is dropped and the leader's term doesn't
move. With the checks switched off, the same test fails.

This keeps out stray or misconfigured processes. It is not encryption, and clients are still not
authenticated.

### 7. Nothing grows without limit

- **Queues:** peer messages and client requests wait in two bounded queues instead of one unbounded
  one. A full queue makes the sender wait, which slows down its TCP connection. Peer messages are taken
  first, so heartbeats never wait behind a crowd of clients.
- **Connections and requests:** at most 4,096 client connections are open at once (peers don't count,
  so a flood of clients can't lock them out), and a request line is at most 1 MiB. A test sends a 2 MiB
  line and gets "line too long".
- **Client sessions:** the table that stops retries running twice used to keep every client forever.
  Now a session unused for an hour is dropped. A node's own clock can't decide that, or nodes would
  disagree about which retries are new, so the leader writes its clock into each command, and every node
  expires sessions by those times when it applies them (the approach in section 6.3 of the Raft
  dissertation).
  - It's safe because a client gives up on a request within seconds, far less than an hour, so no old
    copy of a request can still be around when its session goes.
  - In the simulator, clients now give up after 1,000 ticks, and some pause long enough for their
    session to expire: **1,376 sessions expired over 20,000 seeds**, with no failures.
  - **A planted mistake,** a lifetime (0.5 s) shorter than the clients' retry window, makes retries run
    twice. It is caught in **696 of 1,000 seeds**.

### The bug found along the way

`ClusterClient` only moved to the next request number when a request succeeded. After a timeout, the
next request reused the number. If the timed-out request had in fact run, the cluster took the new
request for a retry of the old one: it returned the old answer, and the new request never ran. The
caller got a success for a write that never happened.

The fix is to move to the next number either way. **The test** uses a small fake server that keeps
answering "no leader" to the first request, so it times out, and then records the number on the
second request. On the old client the test fails ("reused number 0"); on the new one it passes. The
simulator never caught this, because its clients were written separately, and correctly.

### 8. Cleanup

- **Clippy:** fixed the last warning; CI now treats any warning as an error.
- **rustfmt:** a `rustfmt.toml` at 120 columns (the style the code already used). Formatting only
  re-wrapped lines (+78/-106), in its own commit.
- **License:** MIT.
- **CI:** a GitHub Actions workflow (formatting, clippy, all tests, Docker image build). It hasn't run
  on GitHub yet, but the same steps were run in a Linux container (`rust:1`) and all passed.
- **Client ids:** random ids could in theory clash with the ids the server gives anonymous connections.
  Now they can't.
- **Docker, tested for the first time:**
  - The image builds, and `docker compose up` gives a 3-node cluster that elects a leader and serves
    reads and writes.
  - With a 20-second benchmark running, the leader container was force-killed (SIGKILL): a new leader
    took over, the longest stall was 606 ms, and there were 0 errors.
  - The killed node restarted from its volume and caught up from entry 3,088 to 7,365 within 3 seconds.
  - After a full stop and start, the data was still there.
  - Throughput inside Docker Desktop was much lower than native (366 writes/s with 16 clients), because
    its disks are virtualized. That's not a benchmark.

## The full run

With everything in place, `cargo test` runs **56 tests** (up from 40), and all pass on Windows and,
in a Linux container, the same steps CI runs. Then 110,000 simulated seeds were run from the command
line:

- **110,000 passed, 0 failed**, in 31 seconds.
- 786,698 node crashes, **471,869 of them mid-step** (losing unsynced writes).
- 448,680 snapshots installed, 782,058 sent.
- **7,725 client sessions expired.**
- 11.8 million client operations checked for linearizability (125,079 of them given up on by their
  client, so checked as "may or may not have happened"), and 0 histories too large to check.

## Did anything get slower?

The server's main loop changed (items 2 and 7), so the benchmark was re-run. The old code (tagged
`pre-phase-7`) was rebuilt and measured right next to the new code, because this machine was slower on
the night than on the day of the Phase 6 table:

| Writes, 10 s runs | Before Phase 7 | After Phase 7 |
|---|---|---|
| 1 client | 181, 178 ops/s | 185, 177 ops/s |
| 16 clients | 902, 852 ops/s | 844, 815, 816 ops/s |
| 64 clients | 3,842, 3,418 ops/s | 3,486 ops/s |

The 16-client results may be about 6% lower, which is about the same as the old code's own
run-to-run spread, and 64 clients shows no consistent difference. All runs had zero errors.

## Still not done

These need the binary format or other bigger changes, and are left for Phase 8:

- **ReadIndex** for cheaper linearizable reads, **pre-vote**, and **membership changes**.
- **Turning the map into JSON** still happens on the node's own task during compaction (about 97 ms
  at a million keys). A binary format, or a map that can be copied cheaply, would move that off too.
- **Clients are not authenticated**, and nothing is encrypted.
- **Session expiry trusts the leaders' clocks** to agree to within much less than the session
  lifetime (an hour by default).

## Try it

```powershell
cargo run --release --bin raftkv-sim -- --seeds 20000
```

```powershell
cargo run --release --bin raftkv-sim -- --seeds 1000 --bug-send-before-sync
```

```powershell
docker compose up -d --build
```

```powershell
docker compose run --rm cli status
```
