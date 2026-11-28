# Phase 8: Pre-vote, ReadIndex, binary snapshots and membership changes

**Done when:** the four features left over from Phase 7 work in the simulator and in real server
processes, each with a planted bug that the tests catch, plus two bugs from the review fixed with
regression tests.

## Like you're 5

Our friends with their diaries and toy boxes are hard to break now. Phase 8 teaches them four new
tricks, and fixes two small things first.

- **Two small fixes.** Children who didn't say their name were given a made-up name, but the made-up
  names started again from "child 1" at every desk and every morning, so a new child could be
  mistaken for one from yesterday and told yesterday's answer. Now the made-up names never repeat.
  And if one page in the middle of a diary was smudged, the friend used to tear out that page and
  everything after it. Now they stop and say "my diary is damaged" instead of quietly losing pages.
- **Ask before you shout "election!".** A friend who was out of the room used to come back and shout
  "new boss vote!", which interrupted everyone even though the boss was fine. Now they first whisper
  "would you vote for me?" and only call a vote if most friends say yes. And a boss who can't reach
  most friends any more stops being boss by themselves.
- **Reading without writing it down.** To answer "what's in the red box?", the boss used to write the
  question in the diary and wait for most friends to copy it. Now the boss just checks that most
  friends still agree it's the boss, then looks in the box. That's about 45 times faster.
- **A smaller photo, sent in pieces.** The photo of the whole toy box used to be one huge picture sent
  in one go. Now it's a compact one with a checksum, and it's sent a piece at a time. A piece that goes
  missing is simply asked for again.
- **New friends can join, old ones can leave.** A new friend first sits and copies the diary without
  voting. Only once they've caught up do they get a vote. Only one friend joins or leaves at a time,
  so two groups can never both think they're in charge.

## What was built

| File | What changed |
|---|---|
| `src/bin/raftkv-server.rs` | Anonymous client ids mix in a random per-process number. `--read-path index\|log`, `--snapshot-chunk`, `--no-pre-vote`, `--no-check-quorum` and `--join`. Add-node and remove-node requests. Peer senders follow the config; a peer's hello carries its address. The peer line limit drops from 1 GiB to 8 MiB. |
| `src/wal.rs` | Records over 512 MiB are refused when written. On open, a bad record with valid data after it is reported as corruption (the node won't start) instead of being cut off with everything after it. |
| `src/raft.rs` | Pre-vote (`PreVote` messages, a `PreCandidate` role) and check-quorum. ReadIndex (`read`, `take_reads`). Chunked `InstallSnapshot` with an `InstallSnapshotResponse`. Membership changes (`Payload::Config`, `propose_change`, learners). AppendEntries batches are capped at 1 MiB. Five new planted bugs. |
| `src/codec.rs` | New: hand-written varints, length-prefixed strings and base64, so no new crates were needed. |
| `src/kv.rs` | `KvStore::encode` / `decode`: the binary snapshot format. Old JSON snapshots still load. The map also keeps the latest committed config, so snapshots carry it. |
| `src/storage.rs` | Snapshot records in the WAL are binary. Old JSON snapshot records are still read. |
| `src/sim.rs` | Gets go through ReadIndex in four seeds out of five. Snapshot chunks are 16 bytes, 64 bytes or 1 MiB. In half the seeds an operator adds and removes nodes at random during the faults. |
| `src/protocol.rs`, `src/bin/raftkv-cli.rs` | `AddNode` and `RemoveNode` requests. `Status` shows the members. CLI `add-node`, `remove-node`, and `status` lists the members. |
| `tests/phase8_features.rs`, `tests/phase8_sim.rs` | New: 6 multi-process tests and 7 simulator tests. |

`cargo test` now runs **90 tests**, up from 56. Six commits, one per item, each passing formatting,
clippy (warnings as errors) and every test.

## 0. Two bug fixes from the review

### Anonymous client ids repeated

A connection that doesn't number its requests gets a made-up client id. That id was
`(1 << 62) | connection number`, and the connection number restarts at 1 on every node and after
every restart. Sessions live in the replicated map, so the first plain put on a fresh node looked
exactly like a repeat of an old one: it got the old answer and **never ran**.

- **Fix:** a 30-bit random number picked once per process goes into the id. Bit 62 stays set and
  bit 63 clear, so the ids still never clash with `ClusterClient` ids, which are below 2^62.
- **Test:** a one-node cluster takes a plain put, restarts, and takes another plain put on its first
  connection. The second put failed before the fix, and passes now.

### A corrupt record in the middle of the WAL wiped the log

Records bigger than `MAX_RECORD` (512 MiB) could be written, but on open they looked like a torn
final write, so the log was cut there, along with everything after it.

- **Fix:** writing an oversized record (append, rewrite or compaction) is now an error. On open,
  only a torn last record (one that runs past the end of the file, is bad and last, or is followed
  only by zeros) is cut off. A bad record with valid data after it is reported as corruption, and
  the file is left alone. That's what etcd does too: the operator wipes that node's directory and it
  catches up from the others.
- **Tests:** 3 new WAL tests. The Phase 1 `kill -9` test still passes.

## 1. Pre-vote and check-quorum (dissertation 9.6)

- **Pre-vote:** when its election timer fires, a node first asks the others "would you vote for me
  in the next term?" without changing its own term. A node says yes only if the asker's log is at
  least as up to date as its own and it hasn't heard from a leader within the minimum election
  timeout. A real election starts only after a majority says yes.
- **Check-quorum:** a leader that hasn't heard from a majority within an election timeout steps
  down.
- **Both are on by default.** `--no-pre-vote` and `--no-check-quorum` turn them off. The simulator
  turns pre-vote off in one seed in four, and check-quorum off in one in three, so both paths stay
  tested.

**What went wrong.** The first regression test cut a follower off completely and brought it back,
and it **didn't catch the planted bug** (pre-votes granted while a leader is active). The returning
node always hears a heartbeat before its own timer fires, so it never asks. The case that really
hurts is a *partial* partition: only the link between the leader and one follower breaks. That
follower can still reach the other follower, which keeps hearing from the leader. The test now does
exactly that, and three things hold:

- With pre-vote on, the term never moves.
- With pre-vote off, the term climbs and the leader is deposed.
- With the planted bug, the leader is deposed too.

Check-quorum made two Phase 7 multi-process tests fail. They checked what a leader that has lost
its followers does with waiting requests, and the leader now stepped down before the test could
look. Those tests now run with `--no-check-quorum`. A new test checks the new behaviour: a
cut-off leader answers "not the leader" within 3 seconds, even with a 60-second request timeout.

## 2. ReadIndex (dissertation 6.4)

A get used to be a log entry like a write: replicated, fsynced on a majority, then applied. Now the
leader answers it from its map, once three things hold:

1. **It has committed an entry of its own term.** Only then does its commit index cover everything
   committed before it was elected. A read that arrives earlier waits for that.
2. **A majority has answered a heartbeat sent after the read arrived.** So no newer leader can have
   committed anything yet. Every AppendEntries carries a round number, and the response echoes it.
   All the reads waiting together share one round.
3. **It has applied everything up to the commit index the read saw.**

`--read-path log` keeps the old way, for comparison.

**Tests:**

- **Unit tests:** a read writes nothing to the log. 50 reads share a single heartbeat round, which
  is one message per follower. A leader cut off from the others (with check-quorum off, so it doesn't
  find out) never answers. Pending reads fail over with "not the leader" when the leader steps down.
- **Simulator:** 3,000 seeds with ReadIndex forced on, with and without check-quorum: about 145,000
  ReadIndex reads each way, all linearizable.
- **Planted bug** (answer without the majority check): caught in **30 of 20,000 seeds** with
  check-quorum off.
- **Multi-process:** 200 gets grow the leader's log by 0 entries with ReadIndex, and by 200 with
  `--read-path log`. A leader whose followers were killed answers a get with an error, never with a
  value.

**What went wrong:** with check-quorum on, the planted bug was caught in 0 of 5,000 seeds.
Check-quorum shrinks the window in which a deposed leader still thinks it leads (it steps down
within an election timeout), and the simulator rarely lands a read in it. That's why the planted-bug
test turns check-quorum off. Being hard to catch doesn't make the bug safe: the window is still
there.

### Benchmark

`scripts/benchmark.ps1`, RaftKV only, 3-node cluster, 64 clients, 1,000 keys, 100-byte values,
10-second runs, all on the same night. Before is the commit just before ReadIndex, with reads through
the log. One extra "before" run happened to be rebuilt mid-way with unfinished code, so it was thrown
away and repeated.

| Workload | Before (log path) | After (ReadIndex) |
|---|---|---|
| Reads, 64 clients | 3,432 / 3,552 / 3,284 ops/s, p50 about 18 ms | 158,990 / 160,221 / 160,875 ops/s, p50 0.41 ms, p99 0.68 ms |
| Writes, 64 clients | 3,474 / 3,430 / 3,387 ops/s | 3,158 / 3,124 / 3,684 ops/s |
| 50/50 mix, 64 clients | 3,558 / 3,766 / 3,067 ops/s | 3,449 / 3,660 / 3,315 ops/s |

- **Reads are about 45 times faster**, with zero errors in every run.
- **Writes are unchanged.** The run-to-run spread is wider than the difference.
- **The 50/50 mix didn't improve.** The heartbeat that confirms a read also carries the new entries
  from the writes, and a follower answers only after fsyncing them. So in a mix, a read waits about
  as long as a write. Sending read rounds as separate, empty heartbeats would fix that; it's left for
  later.
- **Against etcd:** the README's etcd number is 6,793 reads/s. That's from the Phase 6 run, through
  etcd's JSON HTTP gateway. etcd isn't on this machine and wasn't downloaded, so it wasn't run again.
  RaftKV's reads now come out far ahead, but the two numbers were measured on different days, and
  the gateway slows etcd down, so this isn't a fair head-to-head.

## 3. Binary snapshots, sent in chunks

### The format

`KvStore::encode` writes `"RKVS"`, a format version (1), the body length, the body, and a CRC-32 of
everything before it:

- The body uses varints (LEB128) and length-prefixed strings.
- Keys come out sorted, so `decode` builds the maps in one pass.
- `decode` refuses every truncation and every flipped bit (a test tries them all), and refuses a
  newer version.
- Data starting with `{` is read as the old JSON format.
- In the WAL, a snapshot record is `RKVSNAP1`, then the last index and term, then those bytes.
  Old JSON snapshot records are still read: a test writes a WAL the old way, starts a node from it,
  and rewrites it the new way.

**Size and speed** (100-byte values; `cargo test --release --lib -- --ignored --nocapture snapshot_format`):

| Keys | JSON size | JSON write / read | Binary size | Binary write / read |
|---|---|---|---|---|
| 100,000 | 11.33 MB | 10.6 ms / 39.3 ms | 10.91 MB | 9.0 ms / 19.8 ms |
| 1,000,000 | 113.0 MB | 99 ms / 430 ms | 109.0 MB | 93 ms / 210 ms |

To be honest about these numbers: the binary format is only **about 4% smaller**, and writing it is
no faster. With text values, JSON adds only quotes and commas. The first version used fixed 4-byte
lengths and came out **2% bigger** than JSON; switching to varints fixed that. What the format does
win is loading, which is **twice as fast** because the maps are built in one pass. It also brings a
version number and a checksum, and it can be split into chunks safely.

### Chunked InstallSnapshot

`InstallSnapshot` now carries `offset`, `data` and `done`. The follower answers each chunk with
`InstallSnapshotResponse { next_offset }`, the offset it wants next:

- A chunk that is missing, repeated, out of order, or from a different snapshot is turned down with
  the offset the follower actually needs (0 if it has nothing).
- The follower installs only when the last chunk arrives and the whole snapshot decodes.
- The leader keeps one chunk in flight per follower, and resends it after 100 ticks without an
  answer.
- Chunks are 1 MiB by default (`--snapshot-chunk`, at most 4 MiB). Peers still talk JSON lines, so
  chunks travel as base64 (hand-written). That was a smaller, safer change than moving peers to a
  binary framing.
- The peer line limit drops from 1 GiB to 8 MiB. That meant AppendEntries needed a size cap as well
  (1 MiB of keys and values, always at least one entry). Without it, 64 large entries could have
  overflowed the new limit.

**What went wrong:**

- **A liveness bug, found by the simulator.** At first, if the leader took a newer snapshot partway
  through a transfer, it started again with the new one. With frequent snapshots and tiny chunks, a
  transfer never finished. The same could happen with a large map under heavy writes, which is when
  it matters most. Now a transfer keeps the snapshot it started with (shared through an `Arc`, so no
  copy) until it finishes. If the follower still needs more after that, it gets the newer snapshot
  next.
- **The first planted bug was never caught.** It accepted a chunk from a different snapshot, and
  was caught in 0 of 10,000 seeds: with one chunk in flight at a time, chunks from two snapshots
  almost never meet. It was replaced by the bug the design really guards against: a follower that
  takes every chunk as the next one, without checking. That one is caught in **374 of 10,000 default
  seeds**, and in **614 of 2,000** with 16-byte chunks.
- **4-byte chunks were too slow for the test.** With a snapshot every 5 entries, each transfer took
  about 120 ticks, and the follower was still one transfer behind when the 500 calm ticks ran out.
  Each transfer did finish, so the cluster was slow, not stuck. The sweep uses 16-byte, 64-byte and
  1 MiB chunks.
- **Fewer snapshots finish under chaos.** In the 10,000-seed sweep, snapshot installs went from
  31,999 to 23,364, because a chunked transfer takes longer, so more of them are cut short by
  crashes and partitions.

**Tests:**

- A unit test feeds chunks out of order.
- A 7-byte-chunk catch-up in the unit tests.
- Sweeps with 16-byte, 64-byte and 1 MiB chunks, snapshotting every 5 entries (2,000 seeds each).
- The planted bug.
- A multi-process test: a node that missed 2,000 writes catches up through a snapshot of about
  450 KB, sent as 4 KB chunks (110+ of them) over real TCP.

## 4. Membership changes, one server at a time (dissertation 4.1-4.2)

### How it works

- **Config entries.** A `Payload::Config` entry lists the members and their addresses. A node goes
  by the latest config in its log, whether or not it's committed. If there's none in its log, it
  goes by the config last applied to the map, which came with a snapshot; failing that, by
  `--peers`.
- **One change at a time.** A leader refuses a change while an earlier one is uncommitted. It also
  refuses any change until it has committed an entry of its own term (the fix from Ongaro's 2015
  note).
- **Adding a node.** The node first becomes a learner, kept only on the leader. The learner gets
  the log but doesn't vote. Once its match index reaches the commit index, the leader writes the
  config that makes it a voter.
- **Removing a node, including the leader.** A leader that removes itself stops counting its own
  copy and vote, and steps down once the removal commits.
- **Counting.** Votes, commits, check-quorum and ReadIndex confirmations count only voters.

**Server and CLI:**

- `--join` starts a node that isn't a member yet. Its `--peers` lists the existing cluster and
  itself.
- `raftkv-cli add-node ID ADDR` and `raftkv-cli remove-node ID` answer once the change is
  committed.
- `status` shows the members, whether a change is in progress, and any learners.
- Peer sender tasks come and go with the config.

**Simulator:** in half the seeds, the cluster starts with about two thirds of the nodes as members.
During the chaos half, an operator then asks a leader to add or remove a random node, about 6 times
per run. That gives **about 11,400 committed membership changes per 10,000 seeds**, with every
existing check (one leader per term, the same applied log everywhere, linearizability) still
running. At the end, the members must agree on the members and on everything else. Nodes that
aren't members may be anywhere.

### What went wrong

The first version broke **three times in the simulator**, all liveness problems, not safety. Each
was found by a seed that ended with no leader, and fixed only after replaying it with `--verbose`.

- **Seed 170 (2 nodes).** Leader 2 removed itself, then lost the leadership before the removal
  committed, so it alone held the new config `{1}`. The rule said "only members stand for election",
  so node 2 never stood. Node 1, still on `{1, 2}`, needed node 2's vote, and node 2 refused because
  its log was longer. Stuck for good. **Fix:** a node whose latest config is still uncommitted may
  stand even if that config leaves it out. It counts only the new config's votes, never its own, so
  this is still safe.
- **Seed 3033.** To keep removed nodes from interfering, a node turned down vote requests from
  anyone not in its config. Here that blocked the one node holding an uncommitted change: the others
  didn't list it, so they wouldn't vote for it. Turning those down isn't needed for safety. **Fix:**
  the dissertation's rule (4.2.3) instead. A vote request is ignored, without taking its term, only
  while a leader is being heard.
- **Seed 2520 (pre-vote off).** Two removed nodes kept starting elections. A member that had fallen
  far behind still had an old config listing them, so it took their ever-higher terms. That member
  then turned down the real leader's heartbeats, which deposed it, again and again, so the member
  never caught up. **Fix:** the same 4.2.3 rule, applied to every vote request, not just those from
  non-members. Pre-votes keep their own check, so the planted pre-vote bug from item 1 is still
  caught.

A fourth problem was a crash in my own code: a reply handler kept using a follower after a
step-down had just removed it from the leader's maps. It's now guarded.

On real TCP there were **two more problems**, found by the multi-process test failing about one run
in four:

- **A new member that became leader was refused.** Peer connections were only accepted from nodes
  in `--peers` or the config, and a joining node didn't yet know about a node added after it was
  started. A lagging member could hit the same thing. **Fix:** a node lets in peers it hasn't heard
  of only while it isn't a member yet or has no leader. The Phase 7 forged-peer test (a stranger
  with the right token, sent to a working leader) is still refused.
- **The joining node couldn't answer that leader.** Answers go out over a node's own connections,
  and it had no address for a leader missing from its config. **Fix:** a peer's hello now carries
  its address, and every node keeps a sender to its current leader. After both fixes the test
  passed 15 runs out of 15.

### Tests

- **Unit tests:** an added node gets no vote until it has caught up, then counts. A four-member
  cluster commits with one member cut off. A second change is refused while the first is in
  progress. A removed leader steps down and then stays quiet: its term doesn't keep climbing.
- **Simulator:** 5,000 seeds with membership changes in every one, all passing. Two planted bugs:
  - Overlapping changes: caught in **156 of 20,000 seeds**.
  - Going by the latest *committed* config instead of the latest one in the log: caught in **541 of
    20,000 seeds**.
  Both produce a real safety violation: two nodes apply different entries at the same index.
- **Multi-process:** start 3 nodes with a writer running and add nodes 4 and 5, killing the leader
  between the two adds. Then remove the dead node and one live node, which shrinks the cluster to
  3, and stop the removed node. Every acknowledged write (about 120 to 250 per run) reads back with
  its value.

## The full run

`cargo test --release` runs **90 tests**, and all pass. `cargo fmt --check` and
`cargo clippy --release --all-targets -- -D warnings` are clean. Then, from the command line:

- **110,000 seeds passed, 0 failed**, in 31 seconds:
  - 780,342 node crashes, 465,550 of them mid-step.
  - 199,518 snapshots installed (517,937 transfers started).
  - **128,158 membership changes** committed.
  - 7,161 client sessions expired.
  - 12.3 million client operations checked for linearizability, **4.15 million of them reads
    answered by ReadIndex**. 117,183 of them were given up on by their client; 0 histories were too
    large to check.
- **Another 20,000 seeds with membership changes in every seed** (`--membership`): all passed, with
  42,395 changes committed.

## Still not done

- **The map is still serialized on the node's own task** when it compacts: about 93 ms at a
  million keys. The file is written in the background; the encoding isn't.
- **Reads in a mixed workload** wait for followers to fsync, because the confirming heartbeat also
  carries entries (see the benchmark above).
- **Learners live only on the leader.** If the leader changes during an add, the add is dropped,
  and the operator's request times out or is redirected. Retrying is safe.
- **No leadership transfer.** A leader that removes itself keeps leading until the removal commits,
  then the others hold an election.
- **The peer check is weaker during elections and on joining nodes**, because unknown node ids are
  let in then. The cluster token still applies.
- **Clients are not authenticated**, and nothing is encrypted.

## Try it

```powershell
cargo run --release --bin raftkv-sim -- --seeds 20000 --membership
```

```powershell
cargo run --release --bin raftkv-sim -- --seeds 10000 --bug-config-on-commit
```

```powershell
cargo test --release --lib -- --ignored --nocapture snapshot_format
```
