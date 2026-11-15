#!/usr/bin/env bash
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEMO_DIR="${DEMO_DIR:-$ROOT/../demo-data}"
RAFT="127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002"
HTTP="127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002"
NODES="http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

rm -rf "$DEMO_DIR"
mkdir -p "$DEMO_DIR/bin"
cd "$ROOT"
go build -o "$DEMO_DIR/bin/lsmkv" ./cmd/lsmkv || exit 1
go build -o "$DEMO_DIR/bin/kvctl" ./cmd/kvctl || exit 1
KV="$DEMO_DIR/bin/kvctl -nodes $NODES"

start_node() {
  "$DEMO_DIR/bin/lsmkv" -id "$1" -raft "$RAFT" -http "$HTTP" -dir "$DEMO_DIR/node$1" >>"$DEMO_DIR/node$1.log" 2>&1 &
  echo $! >"$DEMO_DIR/node$1.pid"
  disown
}

cleanup() {
  for id in 0 1 2; do
    [ -f "$DEMO_DIR/node$id.pid" ] && kill "$(cat "$DEMO_DIR/node$id.pid")" 2>/dev/null
  done
}
trap cleanup EXIT

leader_id() {
  $KV status 2>/dev/null | awk '/role=leader/ {print $2}' | head -n 1
}

wait_for_leader() {
  for _ in $(seq 1 100); do
    id="$(leader_id)"
    if [ -n "$id" ]; then echo "$id"; return 0; fi
    sleep 0.2
  done
  return 1
}

say "starting three nodes (each is a separate process with its own disk directory)"
for id in 0 1 2; do start_node "$id"; done
LEADER="$(wait_for_leader)" || { echo "no leader elected"; exit 1; }
$KV status
echo "leader is node $LEADER"

say "writing 30 keys through the leader, each write is replicated to a majority and fsynced"
for i in $(seq 1 30); do $KV put "user:$i" "name-$i" || exit 1; done
$KV append journal "first;"
$KV append journal "second;"
echo "user:7 -> $($KV get user:7)"
echo "journal -> $($KV get journal)"

say "kill -9 the leader (node $LEADER): no shutdown code runs, the process just disappears"
kill -9 "$(cat "$DEMO_DIR/node$LEADER.pid")"
sleep 0.2
$KV status

say "the two survivors elect a new leader"
NEW="$(wait_for_leader)" || { echo "no new leader"; exit 1; }
$KV status
echo "new leader is node $NEW"

say "every acknowledged write must still be there, and writes keep working"
MISSING=0
for i in $(seq 1 30); do
  [ "$($KV get "user:$i")" = "name-$i" ] || MISSING=$((MISSING + 1))
done
echo "keys missing after the crash: $MISSING out of 30"
$KV append journal "third;"
for i in $(seq 31 40); do $KV put "user:$i" "name-$i" || exit 1; done
echo "journal -> $($KV get journal)"

say "restarting node $LEADER: it replays its disk log and catches up from the new leader"
start_node "$LEADER"
for _ in $(seq 1 100); do
  line="$($KV status | grep "node $LEADER ")"
  case "$line" in *applied=0*|"") sleep 0.2 ;; *) break ;; esac
done
sleep 1
$KV status

say "reading everything back, the restarted node is part of the group again"
MISSING=0
for i in $(seq 1 40); do
  [ "$($KV get "user:$i")" = "name-$i" ] || MISSING=$((MISSING + 1))
done
echo "keys missing at the end: $MISSING out of 40"
echo "journal -> $($KV get journal)"
[ "$MISSING" -eq 0 ] && echo "DEMO OK" || { echo "DEMO FAILED"; exit 1; }
