#!/usr/bin/env bash
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BENCH_DIR="${BENCH_DIR:-$ROOT/../bench-data}"
RAFT="127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002"
HTTP="127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002"
ROUNDS="${ROUNDS:-6}"
DURATION="${DURATION:-5s}"
CLIENTS="${CLIENTS:-32}"
SYNC="${SYNC:-true}"
WRITES="${WRITES:-1.0}"
FIRST="${FIRST:-1}"
SECOND="${SECOND:-3}"

mkdir -p "$BENCH_DIR/bin"
cd "$ROOT"
go build -o "$BENCH_DIR/bin/lsmkv" ./cmd/lsmkv || exit 1
go build -o "$BENCH_DIR/bin/kvbench" ./cmd/kvbench || exit 1
RESULTS="$BENCH_DIR/shards.txt"
: >"$RESULTS"

PIDS=""
stop_cluster() {
  for pid in $PIDS; do kill "$pid" 2>/dev/null; done
  wait 2>/dev/null
  PIDS=""
}
trap stop_cluster EXIT

measure() {
  shards="$1"
  rm -rf "$BENCH_DIR"/node*
  for id in 0 1 2; do
    "$BENCH_DIR/bin/lsmkv" -id "$id" -raft "$RAFT" -http "$HTTP" -dir "$BENCH_DIR/node$id" -shards "$shards" -sync="$SYNC" >"$BENCH_DIR/node$id.log" 2>&1 &
    PIDS="$PIDS $!"
  done
  line=$("$BENCH_DIR/bin/kvbench" -clients "$CLIENTS" -duration "$DURATION" -repeat 1 -writes "$WRITES" -shards "$shards" | head -1)
  stop_cluster
  ops=$(echo "$line" | sed -E 's/.*median ([0-9]+) ops\/s.*/\1/')
  failed=$(echo "$line" | sed -E 's/.*, ([0-9]+) failed.*/\1/')
  echo "shards$shards $ops" >>"$RESULTS"
  printf '  round %s  %s shard(s) %6s ops/s   (%s failed)\n' "$2" "$shards" "$ops" "$failed"
}

printf 'fsync=%s clients=%s writes=%s %s per run, %s rounds, order flips every round\n' "$SYNC" "$CLIENTS" "$WRITES" "$DURATION" "$ROUNDS"
for round in $(seq 1 "$ROUNDS"); do
  if [ $((round % 2)) -eq 1 ]; then
    measure "$FIRST" "$round"
    measure "$SECOND" "$round"
  else
    measure "$SECOND" "$round"
    measure "$FIRST" "$round"
  fi
done

echo
for shards in "$FIRST" "$SECOND"; do
  grep "^shards$shards " "$RESULTS" | awk '{print $2}' | sort -n | awk -v shards="$shards" '
    { values[NR] = $1 }
    END {
      middle = (NR % 2) ? values[(NR + 1) / 2] : (values[NR / 2] + values[NR / 2 + 1]) / 2
      printf "%s shard(s) median %.0f ops/s   min %d   max %d   (%d runs)\n", shards, middle, values[1], values[NR], NR
    }'
done
