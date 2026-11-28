# Phase 2: Leader election, tested in a simulator

**Done when:** exactly one leader per term, across 10,000 random seeds. ✅

## Like you're 5

Now there isn't just one toy box. There are several friends, each with their own box.
To keep the boxes the same, they need a **boss** who decides what goes in next.

How they pick the boss:

- Every friend has a **kitchen timer**, each set to a slightly different random time.
- The boss keeps shouting "I'm still here!" (a **heartbeat**), which resets everyone's timer.
- If someone's timer goes off without hearing the boss, they say "I want to be boss
  of **round** 5!" and ask everyone for a vote.
- Each friend gets **one vote per round** and writes down who they voted for, so even
  if they fall asleep and wake up, they can't vote twice.
- Whoever gets votes from **more than half** of the friends is boss of that round.
- If someone shows up talking about a **bigger round number**, everyone moves to that
  round. Old bosses step down.

Because you need more than half the votes, and everyone votes only once per round, two
friends can't both get more than half. So there's **never more than one boss per round**.

The random timers mean one friend usually wakes up first and wins before anyone else
starts, so elections don't keep tying.

## The pretend playground (the simulator)

Testing this on real computers is slow, and bugs that need bad luck are hard to
reproduce. So the friends live in a **pretend playground** that we control completely:

- Messages can be **lost**, **delayed**, **duplicated** or arrive **out of order**.
- Friends can be split into **groups that can't hear each other** (a network partition).
- Everything is decided by one number, the **seed**. The same seed always plays out
  exactly the same game, so if seed 4,812 breaks something, we can watch it again and again.

Each game has two halves:

1. **Chaos** (1,500 ticks): up to 30% of messages lost, up to 10% duplicated, random
   delays, partitions that keep changing. Clusters of 3, 5 or 7 nodes.
2. **Calm** (500 ticks): a perfect network. Everyone must settle on one boss.

## What was built

| File | What it is |
|---|---|
| `src/raft.rs` | The Raft node: terms, votes, heartbeats, election timers. It does no I/O itself, so the same code runs in the simulator and, later, on real servers. |
| `src/storage.rs` | What must survive a crash (current term, who we voted for, the log) and an in-memory "disk" the simulator keeps when it crashes a node. |
| `src/sim.rs` | The deterministic simulator and its checks. |
| `src/bin/raftkv-sim.rs` | Command-line tool to run thousands of seeds or replay one. |
| `tests/phase2_election.rs` | The 10,000-seed test, the replay test and the bug-catching test. |

### What changed from Phase 1

Phase 1 was a single server with a diary. Phase 2 doesn't touch that server. It adds
the first piece of Raft, **choosing a leader**, and a playground to test it in. The
nodes don't store any data yet; that's Phase 3. The ideas from Phase 1 carry over:
a node saves its term and vote to "disk" before it sends any message that depends on them.

## How it was tested

- **10,000 seeds:** no term ever had two leaders, checked after every single message.
  That covered 87,128 elected terms and 22.6 million delivered messages, in under a second.
- **Liveness:** in every seed, once the network calmed down, all nodes agreed on one leader.
- **Replay:** running the same seed twice gives byte-for-byte identical results.
- **Catching a bug on purpose:** with a deliberate bug that lets nodes vote twice per term,
  the simulator caught two leaders in the same term in 152 of 200 seeds.

## Try it

```powershell
cargo run --release --bin raftkv-sim -- --seeds 10000
```

```powershell
cargo run --release --bin raftkv-sim -- --seed 7 --verbose
```

```powershell
cargo run --release --bin raftkv-sim -- --seed 0 --bug-vote-twice --verbose
```
