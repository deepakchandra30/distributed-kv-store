#!/usr/bin/env bash
# Both sides dump their routing for the same keys and we diff it. Any drift in the hash, the
# vnode layout or the preference list walk shows up here.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NODES="${1:-n1,n2,n3,n4,n5}"
RF="${2:-3}"
KEYS="${3:-2000}"

java -cp "$ROOT/build/java" dkv.RingDump "$NODES" "$RF" "$KEYS" > "$ROOT/build/ring-java.txt"
"$ROOT/build/cpp/dkv_ringdump" "$NODES" "$RF" "$KEYS" > "$ROOT/build/ring-cpp.txt"

if diff -u "$ROOT/build/ring-java.txt" "$ROOT/build/ring-cpp.txt" > "$ROOT/build/ring.diff"; then
    echo "ring parity ok: $KEYS keys over [$NODES], rf=$RF"
else
    echo "ring parity FAILED, see build/ring.diff" >&2
    head -20 "$ROOT/build/ring.diff" >&2
    exit 1
fi
