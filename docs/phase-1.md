# Phase 1: A single-node store that survives crashes

**Done when:** it survives `kill -9` without losing acknowledged writes. ✅

## Like you're 5

You have a toy box with labelled drawers, plus a diary. Every time someone asks you
to put a toy in a drawer, you **write it in the diary first** and press the page flat
so the ink is dry. Only then do you say "done!" If the lights suddenly go out and the
toy box tips over, you read the diary from the first page and put every toy back.
Anything you said "done!" about is in the diary, so nothing is ever lost.

## What was built

| File | What it is | Toy-box version |
|---|---|---|
| `src/kv.rs` | The state machine: a sorted map of keys to values with `get`, `put`, `delete` | The toy box |
| `src/wal.rs` | Write-ahead log: append-only file of records, each with a length and a CRC32 checksum, `fsync` to force it to disk | The diary |
| `src/protocol.rs` | Client protocol: one JSON request per line, one JSON response per line | How you ask for things |
| `src/client.rs` | A small blocking client library | A friend who asks for you |
| `src/bin/raftkv-single.rs` | The server | You, running the toy box |
| `src/bin/raftkv-cli.rs` | Command-line tool | Shouting requests across the room |
| `tests/phase1_crash_recovery.rs` | The `kill -9` test | Turning the lights off on purpose |

### Key ideas

- **Write-ahead.** A write goes into the log and is fsynced *before* it touches
  the map or gets acknowledged. Recovery replays the log into an empty map.
- **Torn writes.** If the power dies mid-write, the last record may be half
  written. Each record carries its length and a checksum; on startup the log is read
  until the first record that is short or fails its checksum, and the file is cut
  there. That record was never fsynced, so it was never acknowledged, so it's safe to drop.
- **Group commit.** fsync is slow (milliseconds). One writer thread grabs every
  write that's waiting, appends them all, fsyncs **once**, then acknowledges them all.
  Under load, hundreds of writes share one fsync.
- **Reads** come straight from the in-memory map, which only ever holds durable writes.

## How it was tested

- Unit tests for the map and the log (round-trip, torn tail, flipped byte, rewrite).
- `acknowledged_writes_survive_kill_9`: 8 client threads hammer the server while it is
  force-killed (no cleanup). This happens 5 times in a row on the same data. After every
  restart, every acknowledged write must be there exactly. A typical run checks about
  7,000 acknowledged writes across 5 crashes.
- **The test was checked against a deliberately broken server** that says "done" before
  writing to the log. The test failed on the first restart, which shows it really
  catches lost writes.

## Try it

```powershell
cargo run --bin raftkv-single -- --addr 127.0.0.1:7000 --data data/single
```

```powershell
cargo run --bin raftkv-cli -- put color blue
```

```powershell
cargo run --bin raftkv-cli -- get color
```

```powershell
cargo test
```
