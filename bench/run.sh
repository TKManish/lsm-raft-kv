#!/usr/bin/env bash
set -u

HERE="$(cd "$(dirname "$0")" && pwd)"
BENCH_DIR="${BENCH_DIR:-$HERE/../../bench-data}"
DURATION="${DURATION:-5s}"
REPEAT="${REPEAT:-3}"
WORKERS="${WORKERS:-32}"

mkdir -p "$BENCH_DIR/bin"
cd "$HERE"
go build -o "$BENCH_DIR/bin/storebench" . || exit 1

run() {
  rm -rf "$BENCH_DIR/store"
  "$BENCH_DIR/bin/storebench" -store "$1" -dir "$BENCH_DIR/store" -workload "$2" -sync="$3" -workers "$4" -duration "$DURATION" -repeat "$REPEAT"
}

for store in ours bbolt bbolt-batch badger; do
  printf '\n\033[1m== %s\033[0m\n' "$store"
  run "$store" write true 1
  run "$store" write true "$WORKERS"
  run "$store" write false "$WORKERS"
  run "$store" read false "$WORKERS"
done
rm -rf "$BENCH_DIR/store"
