#!/usr/bin/env bash
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BENCH_DIR="${BENCH_DIR:-$ROOT/../bench-data}"
RAFT="127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002"
HTTP="127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002"
DURATION="${DURATION:-5s}"
REPEAT="${REPEAT:-5}"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

mkdir -p "$BENCH_DIR/bin"
cd "$ROOT"
go build -o "$BENCH_DIR/bin/lsmkv" ./cmd/lsmkv || exit 1
go build -o "$BENCH_DIR/bin/kvbench" ./cmd/kvbench || exit 1

PIDS=""
stop_cluster() {
  for pid in $PIDS; do kill "$pid" 2>/dev/null; done
  wait 2>/dev/null
  PIDS=""
}
trap stop_cluster EXIT

start_cluster() {
  rm -rf "$BENCH_DIR"/node*
  for id in 0 1 2; do
    "$BENCH_DIR/bin/lsmkv" -id "$id" -raft "$RAFT" -http "$HTTP" -dir "$BENCH_DIR/node$id" -sync="$1" >"$BENCH_DIR/node$id.log" 2>&1 &
    PIDS="$PIDS $!"
  done
}

for sync in true false; do
  say "three nodes on this machine, fsync on every write = $sync, data in $BENCH_DIR"
  start_cluster "$sync"
  for clients in 1 8 32 128; do
    "$BENCH_DIR/bin/kvbench" -clients "$clients" -duration "$DURATION" -repeat "$REPEAT" -writes 1.0
  done
  "$BENCH_DIR/bin/kvbench" -clients 32 -duration "$DURATION" -repeat "$REPEAT" -writes 0.5
  stop_cluster
done
