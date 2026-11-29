#!/usr/bin/env bash
# Usage: cpu.sh raftkv|etcd-grpc  — 64-client write load, CPU% per process over 5 s.
set -u
SYS=$1
HERE=$(cd "$(dirname "$0")" && pwd)
RK=${RK:-$HERE/../target/release}
ETCD=${ETCD_DIR:?set ETCD_DIR to an extracted etcd release, e.g. etcd-v3.7.4-linux-amd64}
D=$(mktemp -d); PIDS=()
trap 'for p in "${PIDS[@]}"; do kill -9 $p 2>/dev/null; done; wait 2>/dev/null; rm -rf $D' EXIT
if [ "$SYS" = raftkv ]; then
  P=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
  for i in 1 2 3; do $RK/raftkv-server --id $i --peers $P --data $D/n$i 2>/dev/null & PIDS+=($!); done; sleep 3
  $RK/raftkv-bench --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --clients 64 --seconds 12 >/dev/null 2>&1 & LG=$!
else
  INIT=e1=http://127.0.0.1:2380,e2=http://127.0.0.1:22380,e3=http://127.0.0.1:32380
  for m in "e1 2379 2380" "e2 22379 22380" "e3 32379 32380"; do set -- $m
    $ETCD/etcd --name $1 --data-dir $D/$1 --listen-client-urls http://127.0.0.1:$2 --advertise-client-urls http://127.0.0.1:$2 \
      --listen-peer-urls http://127.0.0.1:$3 --initial-advertise-peer-urls http://127.0.0.1:$3 \
      --initial-cluster $INIT --initial-cluster-state new --log-level error 2>/dev/null & PIDS+=($!); done; sleep 5
  L=$($ETCD/etcdctl --endpoints=127.0.0.1:2379,127.0.0.1:22379,127.0.0.1:32379 endpoint status -w json | python3 -c 'import json,sys; s=json.load(sys.stdin); print([x["Endpoint"] for x in s if x["Status"]["leader"]==x["Status"]["header"]["member_id"]][0])')
  $HERE/etcd-grpc-bench/target/release/etcd-grpc-bench $L 64 0.0 12 >/dev/null 2>&1 & LG=$!
fi
PIDS+=($LG); sleep 4
tick() { for p in "${PIDS[@]}"; do awk '{print $14+$15}' /proc/$p/stat 2>/dev/null || echo 0; done; }
a=($(tick)); idle1=$(awk '/^cpu /{print $5}' /proc/stat); sleep 5; b=($(tick)); idle2=$(awk '/^cpu /{print $5}' /proc/stat)
HZ=$(getconf CLK_TCK); names=(node1 node2 node3 loadgen)
for i in 0 1 2 3; do printf "%s %s: %.0f%%\n" $SYS ${names[$i]} $(echo "(${b[$i]}-${a[$i]})*100/$HZ/5" | bc -l); done
printf "%s machine idle: %.0f%% of 2 CPUs\n" $SYS $(echo "($idle2-$idle1)*100/$HZ/5/2" | bc -l)
