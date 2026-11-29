# Benchmarks: RaftKV vs etcd on Linux

A head-to-head comparison of RaftKV and etcd v3.7.4. Both run as 3-node clusters on the same Linux machine with the same closed-loop workload. etcd is driven over its native gRPC API, with clients connected to the leader.

This rerun follows up on the Windows benchmark in [`docs/phase-6.md`](../docs/phase-6.md), which drove etcd through its JSON HTTP gateway and spread its clients across all members.

## Layout

```
bench/
  run.sh              Starts a fresh 3-node cluster and runs 5 workloads x 3 runs, writing a CSV
  cpu.sh              CPU per process under 64-client write load
  etcd-grpc-bench/    Closed-loop etcd load generator over native gRPC (Rust, etcd-client crate)
  results/
    2026-11-29-linux-2vcpu/
      raftkv.csv              RaftKV, driven by raftkv-bench
      etcd_grpc.csv           etcd over native gRPC, clients on the leader
      etcd_http_leader.csv    etcd through the HTTP gateway, clients on the leader
      etcd_http_all.csv       etcd through the HTTP gateway, clients spread across all members (the Phase 6 setup)
```

## Results (Linux, 2 vCPUs, 29 Nov 2026)

Each figure is the median of 3 runs of 10 seconds, with 0 errors in every run. The workload uses 1,000 keys, 100-byte values and linearizable reads, and every client has one request in flight.

| Workload | RaftKV | etcd (native gRPC) | RaftKV vs etcd |
|---|---:|---:|---|
| Writes, 1 client | 1,733 ops/s, p99 1.08 ms | 1,148 ops/s, p99 1.79 ms | 1.5× throughput |
| Writes, 16 clients | 12,186 ops/s, p99 2.93 ms | 4,473 ops/s, p99 7.65 ms | 2.7× |
| Writes, 64 clients | 28,676 ops/s, p99 4.88 ms | 8,318 ops/s, p99 14.83 ms | 3.4×, ⅓ the p99 |
| Reads, 64 clients | 73,454 ops/s, p99 1.68 ms | 17,680 ops/s, p99 8.11 ms | 4.2× |
| 50/50 mix, 64 clients | 29,315 ops/s, p99 4.94 ms | 9,423 ops/s, p99 13.88 ms | 3.1× |

etcd through its HTTP/JSON gateway, as in Phase 6, for reference:

| Workload | etcd gRPC, leader | etcd HTTP, leader | etcd HTTP, all members |
|---|---:|---:|---:|
| Writes, 64 clients | 8,318 ops/s | 6,342 ops/s | 5,542 ops/s |
| Reads, 64 clients | 17,680 ops/s | 11,946 ops/s | 9,608 ops/s |

The gateway costs etcd about 1.3–1.5× compared with gRPC. Sending requests through followers costs a further 10–15%. So the Phase 6 setup understated etcd by about 1.5× on writes, but RaftKV still leads by a wide margin once both effects are removed.

## Method

- **Clusters:** 3 RaftKV nodes and 3 etcd members on loopback. Each system ran alone on a freshly started cluster, and etcd used its default settings.
- **Durability:** both systems fsync their write-ahead log before acknowledging a write. On this machine, `fdatasync` took 0.17 ms on average.
- **Load generators:**
  - RaftKV is driven by `raftkv-bench`.
  - etcd is driven by `etcd-grpc-bench/`. It has the same shape as `raftkv-bench`: one connection per client and one request in flight. It preloads all keys first.
  - Under 64-client write load, both load generators used about 30% CPU.
- **Bottleneck:** the machine was about 90% busy during both systems' 64-client runs (measured with `cpu.sh`). These results therefore measure CPU cost per operation, not disk speed.

## Caveats

- These results come from a CPU-constrained 2-vCPU machine with fast fsync. On a machine with many cores, etcd has more room for its per-request work, so expect the gap to shrink there. With slow fsync, disk waits dominate both systems: on Windows (Phase 6) the gap was 1.4×.
- etcd provides more than RaftKV does: MVCC revisions, watches, leases, transactions and auth. Part of its per-request cost pays for those features.
- etcd's official `benchmark` tool was not used, because it couldn't be built in the test environment. `etcd-grpc-bench` stands in for it.

## Reproducing

You need Linux (or WSL2), a Rust toolchain, `protoc`, `python3` and `bc`.

```bash
# from the repo root
cargo build --release
(cd bench/etcd-grpc-bench && cargo build --release)   # needs protoc on PATH, or PROTOC=/path/to/protoc

# download and extract etcd-v3.7.4-linux-amd64 from the etcd GitHub releases page, then:
export ETCD_DIR=/path/to/etcd-v3.7.4-linux-amd64
cd bench
OUT=results/$(date +%F)-$(hostname)
mkdir -p "$OUT"
./run.sh raftkv    "$OUT/raftkv.csv"
./run.sh etcd-grpc "$OUT/etcd_grpc.csv"
./run.sh etcd-http "$OUT/etcd_http_leader.csv"
./run.sh etcd-all  "$OUT/etcd_http_all.csv"
./cpu.sh raftkv; ./cpu.sh etcd-grpc
```

Set `SECS=` to change the run length (the default is 10 s). Each run starts a fresh cluster in a temp directory, removes it afterwards, and leaves no servers running.
