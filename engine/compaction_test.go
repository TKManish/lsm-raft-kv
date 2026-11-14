package engine

import (
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TKManish/lsm-raft-kv/sstable"
)

func tablesOfSize(sizes ...int64) []*table {
	tables := make([]*table, len(sizes))
	for index, size := range sizes {
		tables[index] = &table{number: uint64(len(sizes) - index), size: size}
	}
	return tables
}

func TestPickRun(t *testing.T) {
	cases := []struct {
		name    string
		sizes   []int64
		trigger int
		start   int
		end     int
		found   bool
	}{
		{"too few tables", []int64{10, 10, 10}, 4, 0, 0, false},
		{"four equal tables", []int64{10, 10, 10, 10}, 4, 0, 4, true},
		{"newest window wins", []int64{10, 11, 12, 10, 10, 10}, 4, 0, 4, true},
		{"skips a big table at the front", []int64{500, 10, 10, 10, 10}, 4, 1, 5, true},
		{"no similar window", []int64{10, 100, 10, 100, 10}, 4, 0, 0, false},
		{"exactly twice as large is similar", []int64{10, 20, 10, 20}, 4, 0, 4, true},
		{"more than twice is not", []int64{10, 21, 10, 20}, 4, 0, 0, false},
		{"trigger below two never picks", []int64{10, 10}, 1, 0, 0, false},
		{"merged tiers", []int64{40, 10, 10, 10, 10}, 4, 1, 5, true},
	}
	for _, c := range cases {
		start, end, found := pickRun(tablesOfSize(c.sizes...), c.trigger)
		if found != c.found || (found && (start != c.start || end != c.end)) {
			t.Fatalf("%s: got %d..%d found=%v want %d..%d found=%v", c.name, start, end, found, c.start, c.end, c.found)
		}
	}
}

func TestCompactionKeepsEveryKeyCorrect(t *testing.T) {
	dir := t.TempDir()
	db := openWith(t, dir, compactingOptions(8<<10))
	model := map[string]string{}
	random := rand.New(rand.NewSource(21))

	check := func(label string) {
		for number := 0; number < 1500; number++ {
			key := fmt.Sprintf("key-%04d", number)
			value, found := mustGet(t, db, []byte(key))
			want, exists := model[key]
			if found != exists || (found && string(value) != want) {
				t.Fatalf("%s: key %s got %q found=%v want %q exists=%v", label, key, value, found, want, exists)
			}
		}
	}

	for step := 0; step < 40000; step++ {
		key := fmt.Sprintf("key-%04d", random.Intn(1500))
		if random.Intn(10) < 7 {
			value := fmt.Sprintf("value-%d", step)
			if err := db.Put([]byte(key), []byte(value)); err != nil {
				t.Fatal(err)
			}
			model[key] = value
		} else {
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatal(err)
			}
			delete(model, key)
		}
		if step%5000 == 4999 {
			check(fmt.Sprintf("step %d", step))
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	check("after Compact")

	stats := db.Stats()
	amplification := float64(stats.FlushBytes+stats.CompactionBytes) / float64(stats.FlushBytes)
	t.Logf("flushes %d, compactions %d, tables %d, flushed %d bytes, compacted %d bytes, write amplification %.2f",
		stats.Flushes, stats.Compactions, stats.Tables, stats.FlushBytes, stats.CompactionBytes, amplification)
	if stats.Compactions == 0 {
		t.Fatal("no compaction ran")
	}
	if stats.Tables*2 >= stats.Flushes {
		t.Fatalf("%d tables after %d flushes, compaction is not keeping the count down", stats.Tables, stats.Flushes)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	again := openWith(t, dir, compactingOptions(8<<10))
	db = again
	check("after reopen")
	db.Close()
}

func tombstonesInDirectory(t *testing.T, dir string) (int, int) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil {
		t.Fatal(err)
	}
	tombstones, live := 0, 0
	for _, path := range files {
		reader, err := sstable.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		iterator := reader.NewIterator()
		for iterator.First(); iterator.Valid(); iterator.Next() {
			if iterator.Entry().Deleted {
				tombstones++
			} else {
				live++
			}
		}
		if iterator.Err() != nil {
			t.Fatal(iterator.Err())
		}
		reader.Close()
	}
	return tombstones, live
}

func flushWith(t *testing.T, db *DB, operations ...func(*DB)) {
	t.Helper()
	for _, operation := range operations {
		operation(db)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
}

func putOp(key, value string) func(*DB) {
	return func(db *DB) { db.Put([]byte(key), []byte(value)) }
}

func deleteOp(key string) func(*DB) {
	return func(db *DB) { db.Delete([]byte(key)) }
}

func TestTombstonesAreDroppedOnlyWhenTheOldestTableTakesPart(t *testing.T) {
	dir := t.TempDir()
	db := openSmall(t, dir, 1<<20)
	defer db.Close()

	flushWith(t, db, putOp("a", "1"), putOp("b", "1"), putOp("c", "1"))
	flushWith(t, db, deleteOp("a"), putOp("d", "1"))
	flushWith(t, db, putOp("e", "1"))
	flushWith(t, db, putOp("f", "1"))
	flushWith(t, db, deleteOp("b"))
	if db.Stats().Tables != 5 {
		t.Fatalf("expected 5 tables, got %d", db.Stats().Tables)
	}

	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if db.Stats().Tables != 2 || db.Stats().Compactions != 1 {
		t.Fatalf("expected one compaction leaving 2 tables, got %d tables %d compactions", db.Stats().Tables, db.Stats().Compactions)
	}
	tombstones, _ := tombstonesInDirectory(t, dir)
	if tombstones != 2 {
		t.Fatalf("the oldest table was not part of the merge, both tombstones must stay, found %d", tombstones)
	}
	for _, key := range []string{"a", "b"} {
		if _, found := mustGet(t, db, []byte(key)); found {
			t.Fatalf("key %s should be deleted", key)
		}
	}

	flushWith(t, db, putOp("g", "1"))
	flushWith(t, db, putOp("h", "1"))
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if db.Stats().Tables != 1 {
		t.Fatalf("expected the final compaction to leave 1 table, got %d", db.Stats().Tables)
	}
	tombstones, live := tombstonesInDirectory(t, dir)
	if tombstones != 0 {
		t.Fatalf("the oldest table took part, all tombstones should be gone, found %d", tombstones)
	}
	if live != 6 {
		t.Fatalf("expected 6 live keys (c d e f g h), found %d", live)
	}
	for _, key := range []string{"a", "b"} {
		if _, found := mustGet(t, db, []byte(key)); found {
			t.Fatalf("key %s came back after its tombstone was dropped", key)
		}
	}
	for _, key := range []string{"c", "d", "e", "f", "g", "h"} {
		if _, found := mustGet(t, db, []byte(key)); !found {
			t.Fatalf("key %s lost", key)
		}
	}
}

func copyDirectory(t *testing.T, source, destination string) {
	t.Helper()
	if err := os.MkdirAll(destination, 0o755); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if file.IsDir() || strings.HasSuffix(file.Name(), ".wal") {
			continue
		}
		in, err := os.Open(filepath.Join(source, file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out, err := os.Create(filepath.Join(destination, file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			t.Fatal(err)
		}
		in.Close()
		out.Close()
	}
}

func TestCompactionIsCrashSafeAtEveryStep(t *testing.T) {
	dir := t.TempDir()
	options := smallOptions(1 << 20)
	db := openWith(t, dir, options)
	model := map[string]string{}
	random := rand.New(rand.NewSource(33))

	for table := 0; table < 9; table++ {
		for i := 0; i < 400; i++ {
			key := fmt.Sprintf("key-%03d", random.Intn(500))
			if random.Intn(10) < 6 {
				value := fmt.Sprintf("table-%d-op-%d", table, i)
				db.Put([]byte(key), []byte(value))
				model[key] = value
			} else {
				db.Delete([]byte(key))
				delete(model, key)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	startingTables := db.Stats().Tables
	if startingTables != 9 {
		t.Fatalf("expected 9 tables, got %d", startingTables)
	}

	snapshots := []string{}
	snapshot := func() {
		target := filepath.Join(t.TempDir(), "state")
		copyDirectory(t, dir, target)
		snapshots = append(snapshots, target)
	}
	snapshot()
	db.compactionStep = snapshot
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	db.compactionStep = nil
	if len(snapshots) < 6 {
		t.Fatalf("only %d states captured, expected many steps", len(snapshots))
	}
	t.Logf("%d tables compacted down to %d, checked %d on-disk states", startingTables, db.Stats().Tables, len(snapshots))
	db.Close()

	for index, state := range snapshots {
		reopened := openWith(t, state, options)
		for number := 0; number < 500; number++ {
			key := fmt.Sprintf("key-%03d", number)
			value, found := mustGet(t, reopened, []byte(key))
			want, exists := model[key]
			if found != exists || (found && string(value) != want) {
				t.Fatalf("state %d of %d: key %s got %q found=%v want %q exists=%v", index, len(snapshots), key, value, found, want, exists)
			}
		}
		reopened.Close()
	}
}

func TestCompactAlsoWorksWhenBackgroundCompactionIsOff(t *testing.T) {
	dir := t.TempDir()
	db := openSmall(t, dir, 1<<20)
	defer db.Close()
	for round := 0; round < 4; round++ {
		flushWith(t, db, putOp(fmt.Sprintf("key-%d", round), "v"))
	}
	if db.Stats().Compactions != 0 || db.Stats().Tables != 4 {
		t.Fatalf("background compaction should be off: %+v", db.Stats())
	}
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if db.Stats().Tables != 1 {
		t.Fatalf("Compact left %d tables", db.Stats().Tables)
	}
	for round := 0; round < 4; round++ {
		if _, found := mustGet(t, db, []byte(fmt.Sprintf("key-%d", round))); !found {
			t.Fatalf("key-%d lost", round)
		}
	}
}
