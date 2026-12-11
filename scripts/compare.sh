#!/usr/bin/env bash
set -u

if [ $# -ne 2 ]; then
  echo "usage: compare.sh BEFORE_LSMKV_BINARY AFTER_LSMKV_BINARY"
  exit 2
fi

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BENCH_DIR="${BENCH_DIR:-$ROOT/../bench-data}"
BEFORE="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
AFTER="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"
RAFT="127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002"
HTTP="127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002"
ROUNDS="${ROUNDS:-6}"
DURATION="${DURATION:-5s}"
CLIENTS="${CLIENTS:-32}"
SYNC="${SYNC:-true}"

mkdir -p "$BENCH_DIR/bin"
cd "$ROOT"
go build -o "$BENCH_DIR/bin/kvbench" ./cmd/kvbench || exit 1
RESULTS="$BENCH_DIR/compare.txt"
: >"$RESULTS"

PIDS=""
stop_cluster() {
  for pid in $PIDS; do kill "$pid" 2>/dev/null; done
  wait 2>/dev/null
  PIDS=""
}
trap stop_cluster EXIT

measure() {
  name="$1"
  binary="$2"
  rm -rf "$BENCH_DIR"/node*
  for id in 0 1 2; do
    "$binary" -id "$id" -raft "$RAFT" -http "$HTTP" -dir "$BENCH_DIR/node$id" -sync="$SYNC" >"$BENCH_DIR/node$id.log" 2>&1 &
    PIDS="$PIDS $!"
  done
  line=$("$BENCH_DIR/bin/kvbench" -clients "$CLIENTS" -duration "$DURATION" -repeat 1 -writes "${WRITES:-1.0}" | head -1)
  stop_cluster
  ops=$(echo "$line" | sed -E 's/.*median ([0-9]+) ops\/s.*/\1/')
  terms=$(echo "$line" | sed -E 's/.*leader term ([0-9]+ -> [0-9]+).*/\1/')
  echo "$name $ops" >>"$RESULTS"
  printf '  round %s  %-7s %6s ops/s   (leader term %s)\n' "$3" "$name" "$ops" "$terms"
}

printf 'fsync=%s clients=%s %s per run, %s rounds, order flips every round\n' "$SYNC" "$CLIENTS" "$DURATION" "$ROUNDS"
for round in $(seq 1 "$ROUNDS"); do
  if [ $((round % 2)) -eq 1 ]; then
    measure before "$BEFORE" "$round"
    measure after "$AFTER" "$round"
  else
    measure after "$AFTER" "$round"
    measure before "$BEFORE" "$round"
  fi
done

echo
for name in before after; do
  grep "^$name " "$RESULTS" | awk '{print $2}' | sort -n | awk -v name="$name" '
    { values[NR] = $1 }
    END {
      middle = (NR % 2) ? values[(NR + 1) / 2] : (values[NR / 2] + values[NR / 2 + 1]) / 2
      printf "%-7s median %.0f ops/s   min %d   max %d   (%d runs)\n", name, middle, values[1], values[NR], NR
    }'
done
