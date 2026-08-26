#!/usr/bin/env bash
# Starts a cluster, kills a node, shows the cluster keeps working, brings it back and lets it
# catch up. Run it with: make demo
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PEERS="n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103"
CTL="$ROOT/build/cpp/dkvctl --peers $PEERS"
BENCH="$ROOT/build/cpp/dkvbench --peers $PEERS"

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
note() { printf '   %s\n' "$*"; }

cleanup() { "$ROOT/scripts/stop_cluster.sh" >/dev/null 2>&1 || true; }
trap cleanup EXIT

step "0. build"
make -C "$ROOT" build

step "1. start a 3-node cluster (replication factor 3)"
rm -rf "$ROOT/data"
"$ROOT/scripts/stop_cluster.sh" >/dev/null 2>&1 || true
"$ROOT/scripts/run_cluster.sh" 3 7101

step "2. write and read through the C++ client"
$CTL put user:1 alice --cl quorum
note "value read back: $($CTL get user:1 --cl quorum)"
note "replica set for user:1:"
$CTL owners user:1 | sed 's/^/   /'

step "3. the write reached every replica (reading each node's local copy)"
for n in n1 n2 n3; do
    note "$n: $($CTL --node "$n" raw RGET user:1)"
done

step "4. kill n3"
kill "$(cat "$ROOT/run/n3.pid")"
rm -f "$ROOT/run/n3.pid"
sleep 2
$CTL --node n1 status | sed 's/^/   /'

step "5. the cluster keeps serving writes and reads with one replica down"
$CTL put user:1 alice-updated --cl quorum
note "read back at QUORUM: $($CTL get user:1 --cl quorum)"
note "n1 is holding hints for n3:"
$CTL --node n1 status | sed 's/^/   /'

step "6. load while degraded (C++ benchmark, 4 threads, 5s)"
$BENCH --threads 4 --duration 5 --read-pct 70 --cl quorum || true

step "7. restart n3 - hinted handoff and anti-entropy repair it"
"$ROOT/scripts/run_cluster.sh" 3 7101
for _ in $(seq 1 60); do
    line="$($CTL --node n3 raw RGET user:1 || true)"
    case "$line" in
        *alice-updated*) break ;;
    esac
    sleep 0.5
done
note "n3's local copy after recovery: $($CTL --node n3 raw RGET user:1)"
note "what the logs say:"
grep -hE 'recovered' "$ROOT/logs/n3.log" | tail -2 | sed 's/^/   /' || true
grep -hE 'is UP|handed off|anti-entropy' "$ROOT"/logs/n1.log "$ROOT"/logs/n2.log \
    | tail -6 | sed 's/^/   /' || true

step "8. healthy-cluster benchmark for comparison (4 threads, 5s)"
$BENCH --threads 4 --duration 5 --read-pct 70 --cl quorum

step "9. durability: stop everything and restart from the write-ahead logs"
"$ROOT/scripts/stop_cluster.sh"
"$ROOT/scripts/run_cluster.sh" 3 7101
note "after a full cluster restart: $($CTL get user:1 --cl quorum)"

step "done"
