#!/usr/bin/env bash
# Usage: ETCD_DIR=/path/to/etcd-v3.7.4-linux-amd64 ./run.sh raftkv|etcd-grpc|etcd-http|etcd-all OUTFILE
# Starts a fresh 3-node cluster, runs 5 workloads x 3 runs x SECS seconds, prints CSV.
set -u
SYS=$1; OUT=$2; SECS=${SECS:-10}
HERE=$(cd "$(dirname "$0")" && pwd)
RK=${RK:-$HERE/../target/release}
ETCD=${ETCD_DIR:?set ETCD_DIR to an extracted etcd release, e.g. etcd-v3.7.4-linux-amd64}
D=$(mktemp -d)
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done; wait 2>/dev/null; rm -rf "$D"; }
trap cleanup EXIT

if [ "$SYS" = raftkv ]; then
  P=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
  for i in 1 2 3; do $RK/raftkv-server --id $i --peers $P --data $D/n$i 2>$D/log$i & PIDS+=($!); done
  sleep 3
  TARGET="--cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
else
  INIT=e1=http://127.0.0.1:2380,e2=http://127.0.0.1:22380,e3=http://127.0.0.1:32380
  for m in "e1 2379 2380" "e2 22379 22380" "e3 32379 32380"; do set -- $m
    $ETCD/etcd --name $1 --data-dir $D/$1 --listen-client-urls http://127.0.0.1:$2 --advertise-client-urls http://127.0.0.1:$2 \
      --listen-peer-urls http://127.0.0.1:$3 --initial-advertise-peer-urls http://127.0.0.1:$3 \
      --initial-cluster $INIT --initial-cluster-state new --log-level error 2>$D/$1.log & PIDS+=($!)
  done
  sleep 5
  EPS=127.0.0.1:2379,127.0.0.1:22379,127.0.0.1:32379
  LEADER=$($ETCD/etcdctl --endpoints=$EPS endpoint status -w json | python3 -c 'import json,sys; s=json.load(sys.stdin); print([x["Endpoint"] for x in s if x["Status"]["leader"]==x["Status"]["header"]["member_id"]][0])')
  echo "etcd leader: $LEADER" >&2
  if [ "$SYS" = etcd-grpc ]; then GRPC=${LEADER}; fi
  if [ "$SYS" = etcd-http ]; then TARGET="--etcd --cluster ${LEADER#http://}"; else TARGET="--etcd --cluster $EPS"; fi
fi

echo "system,workload,run,ops_s,p50,p99,errors" > "$OUT"
for w in "w1 1 0.0" "w16 16 0.0" "w64 64 0.0" "r64 64 1.0" "mix64 64 0.5"; do set -- $w
  for run in 1 2 3; do
    if [ "$SYS" = etcd-grpc ]; then
      res=$($HERE/etcd-grpc-bench/target/release/etcd-grpc-bench $GRPC $2 $3 $SECS 1000 100 2>&1)
    else
      res=$($RK/raftkv-bench $TARGET --clients $2 --reads $3 --seconds $SECS --keys 1000 --value-size 100 2>&1)
    fi
    ops=$(echo "$res" | sed -n 's/^total:.*= \([0-9]*\) ops\/s.*/\1/p')
    err=$(echo "$res" | sed -n 's/^total:.*, \([0-9]*\) errors.*/\1/p')
    p50=$(echo "$res" | sed -n 's/^latency: p50 \([0-9.]*\) ms.*/\1/p')
    p99=$(echo "$res" | sed -n 's/.* p99 \([0-9.]*\) ms.*/\1/p')
    echo "$SYS,$1,$run,$ops,$p50,$p99,$err" | tee -a "$OUT"
  done
done
