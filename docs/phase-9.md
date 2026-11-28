# Phase 9: Review fixes

**Done when:** every finding from an outside code review is fixed, with a regression test for each
one that could be tested (and a planted bug for the safety one).

## Like you're 5

Someone read all our friends' rules and found one real mistake, plus a few smaller things.

- **The mistake.** When the boss asks "am I still boss?", friends answer with a number so the boss
  knows which question they're answering. But a boss who stopped being boss and then became boss
  again starts counting from 1 again. A friend answering a very old question (from the first time)
  could give an old number that looked like an answer to a new question. Then the boss might answer
  "what's in the red box?" without really checking, and give an old answer. Now friends never repeat
  the number from an old question.
- **Shorter notes.** Friends wrote their diaries and their messages to each other in long sentences.
  Now they use a short code that says the same thing in far fewer letters.
- **A checked page number.** Each diary page says how long it is. If that number got smudged, a
  friend could think the diary ended there and throw away good pages after it. Now the number has a
  check of its own, so a smudge is spotted.
- **Many questions at once.** A child had to wait for each answer before asking the next question.
  Now they can ask many at once and get the answers back in order.
- **Forgetting strangers.** The boss kept a little card for every child who never said their name,
  for an hour, though those children never come back. Now there's no card for them.
- **Saying "too late".** If a child's old question turned up after a newer one, it was quietly
  ignored and the child was told "done". Now they're told "that one was skipped".

## 1. ReadIndex could be confirmed by an answer from before the read

The safety bug. `read_round` numbers the heartbeat rounds that confirm reads, and starts at 0 each
time a node becomes leader. A follower that turned down an `AppendEntries` from an older term echoed
that message's round in its answer, with the follower's current term on it. So:

1. Node 1 leads term 1 and sends a heartbeat for round 1. It is delayed.
2. Node 1 leads again in term 3, where rounds start over.
3. Node 3, now in term 3, gets the old heartbeat and turns it down: term 3, round 1.
4. A read reaches node 1 (round 1 of term 3). Its own heartbeats are lost.
5. Node 3's answer arrives and confirms the read with a majority (nodes 1 and 3).

Node 3 sent that answer before the read existed, so it says nothing about who leads now. If nodes 2
and 3 have since elected a term-4 leader and committed a write, node 1 answers with the old value.

**Fix:** an answer to an older term's message carries round 0, which confirms nothing
([`raft.rs`](../src/raft.rs), `step_inner`, rule 2).

**Tests:** `old_terms_heartbeat_answer_does_not_confirm_a_read` replays exactly the steps above
against real `RaftNode`s and checks the read is not answered. The planted bug
`echo_stale_read_round` (`raftkv-sim --bug-echo-stale-read-round`) puts the old behaviour back, and
the same test asserts that it is caught.

The randomized simulator never hit this in 110,000 seeds. It needs a node to be elected again in a
later term while one of its heartbeats from the first time is still in flight, and then a write
committed by a third leader, all before a check-quorum round notices.

## 2. A flaky test

`grow_to_five_and_shrink_to_three_without_losing_writes` asserted that more than 50 writes got
through. On a Mac (where fsync means `F_FULLFSYNC`, which is slow) it saw 49. It now waits until at
least one new write is acknowledged at each stage (before the changes, after the leader is killed,
and on the final three nodes), with a 10-second limit, instead of counting.

## 3. Binary log records and peer messages

Log entries were JSON in the WAL, and peer messages were JSON lines, with snapshot chunks in base64
on top. [`wire.rs`](../src/wire.rs) encodes the same data with the varints from `codec.rs`: a
one-byte tag per enum, varint integers, and strings and bytes as a length plus the bytes. Measured
sizes, JSON then binary:

| Message | JSON bytes | Binary bytes |
|---|---:|---:|
| AppendEntries with 64 puts (100-byte values) | 15,481 | 8,130 |
| InstallSnapshot chunk of 256 bytes | 468 | 268 |
| AppendEntriesResponse | 109 | 8 |

- **WAL records** start with a tag byte (1: hard state, 2: entries). JSON records always start with
  `{` and snapshot records with `R`, so old data directories still load.
- **Peers** still open with a JSON hello line (that's how a node tells a peer from a client), which
  now carries `"proto": 2`. After it come frames: a u32 length, then an encoded `Envelope`, at most
  8 MiB. A node refuses a hello without the right protocol, so mixed old and new nodes refuse each
  other cleanly instead of misreading each other.

Every message type round-trips in a unit test, and every truncation of every message is an error,
never a panic.

## 4. WAL v2: a checksum on each record's length

The header was `[len][crc32(payload)]`. If a bit flip in the middle of the file made a length point
past the end, `open` took it for the torn last write and cut the file there, quietly dropping synced
records after it (the CRC check from Phase 8 only caught a damaged payload).

Files now start with `RKVWAL2\n`, and each header is `[len][crc32(len)][crc32(payload)]`. A header
whose own checksum fails is only taken as a torn tail if no intact record can be found anywhere after
it. Checking a header is cheap, so that's one pass over the rest of the file. Otherwise `open` refuses,
as it does for a damaged payload. Old files are read the old way and rewritten in the new format
(atomically) when opened.

Tests: a damaged length mid-file is refused and the file left untouched; garbage at the end is
truncated; an old-format file with a torn tail opens, is upgraded, and takes new appends.

## 5. Client connections

- **Pipelining.** A connection used to read a request, wait for its answer, then read the next. Now
  one task keeps reading (up to 256 requests waiting) and another writes the answers back in order.
- **Reads see earlier writes.** With pipelining, a get sent right after a put on the same connection
  could be answered before the put committed. That's linearizable (the two were concurrent), but
  surprising. A ReadIndex read now also waits until everything already in the leader's log when it
  arrived is applied. It costs little: the heartbeat round that confirms the read carries those
  entries anyway.
- **No sessions for unnumbered requests.** Each plain connection got a made-up client id and a
  session in the replicated map that lived for an hour, though such requests are never retried.
  Ids with bit 62 set (`kv::ANONYMOUS_CLIENT`) now get no session. They still run at most once,
  because the server proposes each request line exactly once.
- **Superseded requests say so.** A numbered request older than its client's latest isn't run (it
  could undo a newer write). It used to answer `Value(null)`, as if it had worked; now it answers an
  `Error`.

## 6. Smaller things

- **Commit index.** `maybe_commit` scanned down from the end of the log and counted copies at every
  index, on every acknowledgement. It now sorts the voters' match indexes and takes the quorum-th
  highest: one sort of a handful of numbers.
- **Client reply timeout.** `ClusterClient` waited 2 s for a reply, less than the server's 5 s
  `--request-timeout-ms`, so a slow commit made it hang up and resend elsewhere. It now waits 6 s
  (`reply_timeout`, capped by the request's overall deadline). A dead node still fails fast, because
  its connection resets.

## Not done

Leadership transfer, joint consensus, TLS and client authentication, and empty heartbeats for read
rounds are still open (see the README). The benchmarks in the README predate this phase: binary
encoding and pipelining should help, but haven't been measured yet.
