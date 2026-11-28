# Phase 3: Log replication and commit

**Done when:** every node applies the same commands in the same order, under message loss. ✅

## Like you're 5

In Phase 2 the friends learned to pick a boss. Now the boss actually does the job.

1. **You tell the boss:** "put the red car in the *cars* drawer."
2. **The boss writes it on the next line of their diary**, say line 12, and shouts it to everyone.
3. **Each friend copies it onto their own line 12**, but only if their line 11 matches the
   boss's line 11. If it doesn't, they say "my diary looks different before that line," and
   the boss backs up and resends from earlier until they find where the diaries agree.
4. **Once more than half the friends have line 12, it's official** (committed). It can never
   be erased now, because any future boss has to win votes from more than half the friends,
   and at least one of them has line 12. Friends only vote for someone whose diary is at least
   as complete as theirs.
5. **Everyone does what line 12 says** to their own toy box, in order. Line 11 first, then 12,
   then 13. Nobody skips ahead.

What if a boss wrote some lines, then got cut off before anyone copied them? The new boss
has different lines there, so the friends **cross out** the unofficial lines and copy the new
boss's instead. That's fine, because nobody was ever told those lines were official.

One subtle rule: a new boss starts its turn by writing a **blank line** (a "no-op"). A boss is
only allowed to declare its *own* lines official by counting copies. Older lines become official
when the boss's first line after them does. Without this rule, a line could be declared official
and later erased (it's Figure 8 in the Raft paper).

## What was built

| File | What changed |
|---|---|
| `src/raft.rs` | The node now has a real log. The leader appends commands (`propose`), sends them to followers in batches, tracks how far each follower has got (`next_index`, `match_index`), commits once a majority has an entry, and applies committed entries to its key-value map. Followers check that logs match before accepting entries, and replace conflicting uncommitted entries. |
| `src/sim.rs` | The simulator now sends commands (put, get, delete) to random nodes during the chaos half. It checks every single apply on every node against a cluster-wide record. |
| `src/bin/raftkv-sim.rs` | Reports commits and applies, and has a second deliberate bug to try (`--bug-skip-log-check`). |
| `tests/phase3_replication.rs` | The 10,000-seed test, a 50%-loss test, the replay test and the bug-catching test. |

### What changed from Phase 2

Phase 2's friends could pick a boss, but their diaries stayed empty. Phase 3 gives the boss
something to do: fill the diaries and keep them identical. Heartbeats aren't just "I'm still
here!" any more. They also carry any lines a friend is missing, so lost messages get re-sent
automatically. A friend who crashes and comes back rebuilds their toy box by re-reading their diary
as the boss tells them which lines are official.

## How it was tested

The simulator checks two rules **every time any node applies anything**:

- **Same thing at the same spot:** if two nodes both apply line N, it must be the exact same
  entry (same term, same command).
- **No skipping, no repeats:** each node applies lines 1, 2, 3, ... in order.

At the end of every game, after the calm period, every node must have applied the leader's whole
log and have an identical key-value map.

Results:

- **10,000 seeds:** zero failures. 1.16 million commands were accepted by leaders, 1.03 million
  entries committed, and 4.4 million applies checked. (Fewer commit than are accepted because a
  leader that's cut off before copying an entry loses it. That's allowed: no one was told it worked.)
- **50,000 more seeds** (10,000 to 60,000) also passed, as did 500 seeds with **50% message loss**.
- **Catching a bug on purpose:** with followers allowed to skip the "does line 11 match?" check,
  the simulator caught nodes applying different commands at the same line in 178 of 500 seeds.

### A problem the simulator found along the way

The first full run had 5 seeds out of 10,000 where the cluster never settled down, even on
a healthy network. This wasn't a safety problem: no node ever applied the wrong thing. Replaying
seed 1362 showed why. Messages took up to 11 ticks each way, so a round trip (22 ticks) was
longer than the shortest election timer (15 ticks). Nodes that had fallen behind during a
partition couldn't win elections (their diaries were too short), but kept starting new ones,
knocking out each new boss.

Raft only promises progress when messages are much faster than the election timeout. So the calm
half of each game now uses a healthy network (1–3 tick delays), while the chaos half still uses the
slow, nasty one. The safety checks run the whole time either way. A future improvement called
**pre-vote** would stop hopeless candidates from disrupting the cluster even on slow networks.

## Try it

```powershell
cargo run --release --bin raftkv-sim -- --seeds 10000
```

```powershell
cargo run --release --bin raftkv-sim -- --seed 3 --verbose
```

```powershell
cargo run --release --bin raftkv-sim -- --seed 1 --bug-skip-log-check --verbose
```
