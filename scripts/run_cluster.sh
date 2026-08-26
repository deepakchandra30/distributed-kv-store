#!/usr/bin/env bash
# Starts N nodes in the background.
#   scripts/run_cluster.sh [nodes] [base-port]
# logs -> logs/nN.log, pids -> run/nN.pid, data -> data/nN/
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NODES="${1:-3}"
BASE_PORT="${2:-7101}"
RF="${RF:-3}"

if [ ! -d "$ROOT/build/java" ]; then
    echo "build/java is missing - run 'make java' first" >&2
    exit 1
fi

peers=""
for i in $(seq 1 "$NODES"); do
    peers+="n${i}=127.0.0.1:$((BASE_PORT + i - 1)),"
done
peers="${peers%,}"

mkdir -p "$ROOT/run" "$ROOT/logs" "$ROOT/data"

for i in $(seq 1 "$NODES"); do
    id="n${i}"
    if [ -f "$ROOT/run/${id}.pid" ] && kill -0 "$(cat "$ROOT/run/${id}.pid")" 2>/dev/null; then
        echo "$id already running (pid $(cat "$ROOT/run/${id}.pid"))"
        continue
    fi
    java -cp "$ROOT/build/java" dkv.Main \
        --id "$id" --peers "$peers" --rf "$RF" --data-dir "$ROOT/data" \
        > "$ROOT/logs/${id}.log" 2>&1 &
    echo $! > "$ROOT/run/${id}.pid"
done

# wait for the ports to come up
for i in $(seq 1 "$NODES"); do
    port=$((BASE_PORT + i - 1))
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            exec 3<&- 3>&-
            break
        fi
        sleep 0.1
    done
done

echo "cluster up: $peers  (rf=$RF)"
echo "$peers" > "$ROOT/run/peers"
