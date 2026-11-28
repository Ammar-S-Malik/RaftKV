# Phase 4: Linearizability checker and fault injection

**Done when:** thousands of seeded runs with no violations, and any failing seed replays exactly.

## Like you're 5

Phases 2 and 3 checked the friends' diaries from the *inside*: one boss per round, and the
same lines in the same order. But the people who actually use the toy box don't see diaries.
They ask questions and get answers. So now we add a **referee** who only watches the questions
and answers, and asks one thing:

> Could every answer have come from **one single toy box**, where each request happened in an
> instant, one at a time, somewhere between when it was asked and when it was answered?

If yes, the store is **linearizable**: from the outside, it's impossible to tell that there are
really five toy boxes and a lot of shouting behind the scenes. If no, something is broken.

For example: Alice puts a red car in the drawer and hears "done!" *Afterwards*, Bob looks in the
drawer and is told it's empty. No single toy box could do that, so the referee blows the whistle.

At the same time, the playground gets meaner. Friends don't just miss notes any more. They
**suddenly fall asleep** and forget everything that isn't written in their diary (a crash), then
**wake up** later and catch up (a restart).

## What was built

| File | What it is |
|---|---|
| `src/linearizability.rs` | The referee. Given every operation the clients saw (when it was sent, when it was answered, and the answer), it searches for one order that explains everything. It checks each key on its own, which keeps the search fast, and remembers states it has already tried. This is the Wing-Gong algorithm with Lowe's improvements, the same idea used by the Jepsen/Knossos and Porcupine checkers. |
| `src/sim.rs` | The simulator now has **clients** that send get, put and delete requests over the faulty network and record exactly what they saw. Nodes **crash** (memory gone, disk kept) and **restart** from disk. |
| `src/kv.rs` | **Exactly-once requests.** Each client numbers its requests, and the store remembers the last number (and answer) per client, so a repeated request is answered without running again. |
| `src/raft.rs` | Log entries carry the client's id and request number, so every node can spot repeats in the same way. |
| `src/bin/raftkv-sim.rs` | Reports client operations, crashes and the linearizability result, plus a third deliberate bug to try (`--bug-stale-reads`). |
| `tests/phase4_linearizability.rs` | The 10,000-seed test, the bug-catching test, and the exact-replay tests. |

### What changed from Phase 3

In Phase 3, commands were dropped straight into the leader by the simulator, and the checks only
looked inside the nodes. Now:

- Commands come from **clients** over the same unreliable network, which may lose, delay or
  duplicate their requests and the replies.
- Clients **retry**: if they don't hear back, or are told "I'm not the leader", they send the
  **same numbered request** to another node until they get an answer.
- Nodes **crash and restart**, rebuilding their key-value map from their diary.
- A **referee** checks the whole history from the clients' point of view.

## Two bugs the referee found

The first runs failed in about 1 in 20 seeds, which is what this phase is for. Both bugs are now fixed.

### 1. A request that ran twice (a real bug in the store)

One history contained this line:

```
call 101  return 102  client 0  Put("c0-28") -> previous value "c0-28"
```

Client 0 wrote `c0-28`, and the store said the value *before* that was already `c0-28`. The
request had run **twice**: the network delivered the client's message two times, the leader
put two copies in the log, and both were applied. A repeated write can overwrite somebody
else's newer write, which breaks linearizability.

**The fix** is the one the Raft paper describes in section 6.3: every request carries the
client's id and a sequence number, and the store remembers the last one it ran for each client.
A repeat gets the saved answer and doesn't run again. This also makes it safe for clients to retry.

### 2. A client that jumped to conclusions (a bug in the test clients)

In another history, a value turned up that no recorded operation had written. The network had
delivered one request twice. The first copy reached the leader and ran. The second copy reached
the same node after it had stopped being leader, and was told "I'm not the leader". The client
took that as "my request definitely didn't happen" and dropped it from the history, but the other
copy *had* happened.

**The fix:** a "no" to one copy proves nothing about the other copies. So clients now keep
retrying the same numbered request until they get a real answer, which is safe thanks to fix #1.

Along the way, clients were also told to stop starting new requests during the last 200 ticks
of each run. Otherwise the run always ended with a brand-new entry that hadn't been copied yet,
and the "everyone agrees at the end" check failed for reasons that had nothing to do with Raft.

## How it was tested

Every seed picks a cluster size (3, 5 or 7), 1 to 6 clients, 1 to 4 keys (fewer keys means more
clashes), a loss rate up to 30%, duplicates up to 10%, random delays, changing partitions, and a
crash rate. Every check from Phases 2 and 3 still runs, plus the referee at the end.

- **10,000 seeds** (the test): zero failures. 1.41 million client operations checked, 32,936 crashes.
- **100,000 more seeds** (10,000 to 110,000, from the command line): zero failures. 14.2 million
  client operations checked, 330,552 crashes, 88 million applies cross-checked. It took about 2 minutes.
- **The referee catches real bugs:** with a deliberate bug where any node answers reads from its own
  (possibly out-of-date) copy, the referee caught impossible histories in 86 of 1,000 seeds.
- **Failing seeds replay exactly:** the first failing seed with that bug (seed 1) was run four times
  and produced the identical failure and the identical trace fingerprint every time.
- The referee has its own unit tests with hand-made good and bad histories (stale reads, reads going
  back in time, writes taking effect before they were sent, and more).

## Try it

```powershell
cargo run --release --bin raftkv-sim -- --seeds 10000
```

```powershell
cargo run --release --bin raftkv-sim -- --seed 21 --verbose
```

```powershell
cargo run --release --bin raftkv-sim -- --seed 1 --bug-stale-reads --verbose
```

The last one prints the impossible history for the key that broke, one operation per line:
when it was sent, when it was answered, who sent it, what it was, and the answer.
