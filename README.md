# Raft Key-Value Store

A distributed key-value store written in Rust, built from scratch on the
[Raft consensus algorithm](https://raft.github.io/). It is being built in phases,
each with a concrete, tested definition of "done".

## The idea in one picture

Picture three friends, each with their own copy of the same notebook. One friend
is the **leader**: everyone tells the leader what to write, and the leader tells
the others. Something only counts as written once **most** of the friends have
copied it down. If the leader falls asleep, the rest **vote** for a new one. As
long as most of the friends are awake, the notebook is never lost and never
disagrees with itself.

That's Raft. The notebook is a log of commands (`put`, `get`, `delete`), and each
node replays that log into its own in-memory key-value map.

## Roadmap

| Phase | What gets built | Done when | Status |
|---|---|---|---|
| 1 | Single-node store: get/put/delete, client protocol, write-ahead log with `fsync` | It survives `kill -9` without losing acknowledged writes | ✅ Done |
| 2 | Raft leader election, run in a deterministic simulator | Exactly one leader per term, across 10,000 random seeds | ⏳ Next |
| 3 | Log replication and commit | Every node applies the same commands in the same order, under message loss | |
| 4 | Linearizability checker plus fault injection: partitions, crashes, restarts | Thousands of seeded runs with no violations, and any failing seed replays exactly | |
| 5 | Real networked cluster with tokio and TCP, a CLI client, Docker Compose 3-node setup | You can kill the leader mid-benchmark and the cluster recovers | |
| 6 | Snapshots and log compaction, then benchmarks against etcd on the same hardware | A throughput and latency table | |
| Stretch | Fast reads through leader leases, membership changes, sharding with multiple Raft groups | | |

Each finished phase has a plain-English write-up in [`docs/`](docs/):

- [Phase 1: A single-node store that survives crashes](docs/phase-1.md)

## Quick start

Requires a recent stable [Rust toolchain](https://rustup.rs/).

Start the server:

```sh
cargo run --release --bin raftkv-single -- --addr 127.0.0.1:7000 --data data/single
```

Talk to it from another terminal:

```sh
cargo run --release --bin raftkv-cli -- put color blue
cargo run --release --bin raftkv-cli -- get color
cargo run --release --bin raftkv-cli -- del color
```

Kill the server however you like (even `kill -9`), start it again with the same
`--data` directory, and every write it acknowledged will still be there.

## Running the tests

```sh
cargo test
```

This includes the Phase 1 crash test: eight clients write to the server while it
is force-killed five times in a row, and every acknowledged write must survive
each restart.

## Project layout

```
src/
  kv.rs                 the state machine: an in-memory map of keys to values
  wal.rs                write-ahead log: checksummed, fsynced, recovers from torn writes
  protocol.rs           client protocol: one JSON request/response per line over TCP
  client.rs             blocking client library
  bin/
    raftkv-single.rs    single-node server with group commit
    raftkv-cli.rs       command-line client
tests/
  phase1_crash_recovery.rs
docs/
  phase-1.md
```

## Client protocol

Newline-delimited JSON over TCP. Each request line gets exactly one response line.

```text
-> {"Put":{"key":"color","value":"blue"}}
<- {"Value":null}
-> {"Get":{"key":"color"}}
<- {"Value":"blue"}
```

`Put` and `Delete` return the previous value; `Get` returns the current value
(`null` if the key doesn't exist).
