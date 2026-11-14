package engine

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/TKManish/lsm-raft-kv/skiplist"
	"github.com/TKManish/lsm-raft-kv/sstable"
	"github.com/TKManish/lsm-raft-kv/wal"
)

func smallOptions(memtableSize int64) Options {
	return Options{
		Sync:              false,
		MemtableSize:      memtableSize,
		CompactionTrigger: -1,
		Table:             sstable.Options{BlockSize: 512, FalsePositiveRate: 0.01},
	}
}

func compactingOptions(memtableSize int64) Options {
	options := smallOptions(memtableSize)
	options.CompactionTrigger = 4
	return options
}

func openWith(t *testing.T, dir string, options Options) *DB {
	t.Helper()
	db, err := Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func openSmall(t *testing.T, dir string, memtableSize int64) *DB {
	t.Helper()
	return openWith(t, dir, smallOptions(memtableSize))
}

func countFiles(t *testing.T, dir, suffix string) int {
	t.Helper()
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, file := range files {
		if strings.HasSuffix(file.Name(), suffix) {
			count++
		}
	}
	return count
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func writeLog(t *testing.T, path string, records ...wal.Record) {
	t.Helper()
	log, err := wal.Open(path, false, func(wal.Record) {})
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if err := log.Append(record); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func put(key, value string) wal.Record {
	return wal.Record{Op: wal.OpPut, Key: []byte(key), Value: []byte(value)}
}

func remove(key string) wal.Record {
	return wal.Record{Op: wal.OpDelete, Key: []byte(key)}
}

func TestFlushWritesTablesAndSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db := openSmall(t, dir, 4<<10)
	for i := 0; i < 3000; i++ {
		key := []byte(fmt.Sprintf("key-%05d", i))
		if err := db.Put(key, []byte(fmt.Sprintf("value-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	stats := db.Stats()
	if stats.Tables < 5 {
		t.Fatalf("only %d tables after 3000 writes into a 4 KiB memtable", stats.Tables)
	}
	if countFiles(t, dir, ".sst") != stats.Tables {
		t.Fatalf("%d table files but %d tables in use", countFiles(t, dir, ".sst"), stats.Tables)
	}
	for i := 0; i < 3000; i++ {
		value, found := mustGet(t, db, []byte(fmt.Sprintf("key-%05d", i)))
		if !found || string(value) != fmt.Sprintf("value-%d", i) {
			t.Fatalf("key %d: %q found=%v", i, value, found)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	again := openSmall(t, dir, 4<<10)
	defer again.Close()
	if again.Stats().Tables != stats.Tables {
		t.Fatalf("tables after reopen %d want %d", again.Stats().Tables, stats.Tables)
	}
	for i := 0; i < 3000; i++ {
		value, found := mustGet(t, again, []byte(fmt.Sprintf("key-%05d", i)))
		if !found || string(value) != fmt.Sprintf("value-%d", i) {
			t.Fatalf("after reopen key %d: %q found=%v", i, value, found)
		}
	}
}

func TestNewestVersionWinsAcrossTables(t *testing.T) {
	dir := t.TempDir()
	db := openSmall(t, dir, 1<<20)
	key := []byte("k")

	db.Put(key, []byte("old"))
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	db.Put(key, []byte("new"))
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if value, found := mustGet(t, db, key); !found || string(value) != "new" {
		t.Fatalf("got %q found=%v want new", value, found)
	}

	db.Put(key, []byte("newest"))
	if value, _ := mustGet(t, db, key); string(value) != "newest" {
		t.Fatalf("memtable should win, got %q", value)
	}
	db.Close()

	again := openSmall(t, dir, 1<<20)
	defer again.Close()
	if value, _ := mustGet(t, again, key); string(value) != "newest" {
		t.Fatalf("after reopen got %q want newest", value)
	}
}

func TestTombstonesHideOlderTables(t *testing.T) {
	dir := t.TempDir()
	db := openSmall(t, dir, 1<<20)
	key := []byte("k")

	db.Put(key, []byte("v"))
	db.Flush()
	if _, found := mustGet(t, db, key); !found {
		t.Fatal("flushed key not found")
	}

	db.Delete(key)
	if _, found := mustGet(t, db, key); found {
		t.Fatal("tombstone in the memtable did not hide the table value")
	}
	db.Flush()
	if _, found := mustGet(t, db, key); found {
		t.Fatal("tombstone in a newer table did not hide the older table value")
	}
	db.Close()

	again := openSmall(t, dir, 1<<20)
	if _, found := mustGet(t, again, key); found {
		t.Fatal("deleted key came back after reopen")
	}
	again.Put(key, []byte("back"))
	again.Flush()
	if value, found := mustGet(t, again, key); !found || string(value) != "back" {
		t.Fatalf("rewritten key: %q found=%v", value, found)
	}
	again.Close()
}

func TestOpenRemovesLeftoverTemporaryFiles(t *testing.T) {
	dir := t.TempDir()
	leftover := filepath.Join(dir, "000005.sst.tmp")
	if err := os.WriteFile(leftover, []byte("half written table"), 0o644); err != nil {
		t.Fatal(err)
	}
	db := openSmall(t, dir, 1<<20)
	defer db.Close()
	if fileExists(leftover) {
		t.Fatal("temporary file from an interrupted flush was not removed")
	}
}

func TestOpenDropsLogAlreadyCoveredByTable(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, filepath.Join(dir, "000001.wal"), put("x", "fromLog"))

	writer, err := sstable.NewWriter(filepath.Join(dir, "000001.sst"), 1, sstable.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(skiplist.Entry{Key: []byte("x"), Value: []byte("fromTable")}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Finish(); err != nil {
		t.Fatal(err)
	}

	db := openSmall(t, dir, 1<<20)
	defer db.Close()
	if value, found := mustGet(t, db, []byte("x")); !found || string(value) != "fromTable" {
		t.Fatalf("got %q found=%v want fromTable", value, found)
	}
	if fileExists(filepath.Join(dir, "000001.wal")) {
		t.Fatal("log already covered by a table was not removed")
	}
}

func TestOpenReplaysSeveralLogsInOrder(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, filepath.Join(dir, "000001.wal"), put("a", "1"), put("b", "1"), put("c", "1"))
	writeLog(t, filepath.Join(dir, "000002.wal"), put("b", "2"), remove("a"))

	db := openSmall(t, dir, 1<<20)
	defer db.Close()

	if _, found := mustGet(t, db, []byte("a")); found {
		t.Fatal("a was deleted in the newer log but came back")
	}
	if value, _ := mustGet(t, db, []byte("b")); string(value) != "2" {
		t.Fatalf("b got %q want 2", value)
	}
	if value, _ := mustGet(t, db, []byte("c")); string(value) != "1" {
		t.Fatalf("c got %q want 1", value)
	}
	if fileExists(filepath.Join(dir, "000001.wal")) || fileExists(filepath.Join(dir, "000002.wal")) {
		t.Fatal("replayed logs were not removed")
	}
	if !fileExists(filepath.Join(dir, "000002.sst")) {
		t.Fatal("recovered data was not written to a table")
	}
	if !fileExists(filepath.Join(dir, "000003.wal")) {
		t.Fatal("new log was not started after the highest existing number")
	}
}

func TestModelWithFlushesAndReopens(t *testing.T) {
	checkModelWithReopens(t, smallOptions(8<<10))
}

func TestModelWithCompactionAndReopens(t *testing.T) {
	checkModelWithReopens(t, compactingOptions(8<<10))
}

func checkModelWithReopens(t *testing.T, options Options) {
	dir := t.TempDir()
	db := openWith(t, dir, options)
	model := map[string]string{}
	random := rand.New(rand.NewSource(9))

	for step := 0; step < 30000; step++ {
		key := fmt.Sprintf("key-%04d", random.Intn(1500))
		switch action := random.Intn(10); {
		case action < 5:
			value := fmt.Sprintf("value-%d", step)
			if err := db.Put([]byte(key), []byte(value)); err != nil {
				t.Fatal(err)
			}
			model[key] = value
		case action < 7:
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatal(err)
			}
			delete(model, key)
		default:
			value, found := mustGet(t, db, []byte(key))
			want, exists := model[key]
			if found != exists || (found && string(value) != want) {
				t.Fatalf("step %d key %s got %q found=%v want %q exists=%v", step, key, value, found, want, exists)
			}
		}
		if step%2500 == 2499 {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = openWith(t, dir, options)
			for key, want := range model {
				value, found := mustGet(t, db, []byte(key))
				if !found || string(value) != want {
					t.Fatalf("after reopen at step %d key %s got %q found=%v want %q", step, key, value, found, want)
				}
			}
		}
	}
	t.Logf("finished with %d tables in the last session", db.Stats().Tables)
	db.Close()
}

func TestReadersNeverLoseAcknowledgedKeysDuringFlushes(t *testing.T) {
	checkReadersDuringBackgroundWork(t, smallOptions(4<<10))
}

func TestReadersNeverLoseAcknowledgedKeysDuringCompaction(t *testing.T) {
	checkReadersDuringBackgroundWork(t, compactingOptions(4<<10))
}

func checkReadersDuringBackgroundWork(t *testing.T, options Options) {
	const total = 6000
	dir := t.TempDir()
	db := openWith(t, dir, options)

	var written atomic.Int64
	var stop atomic.Bool
	var readers sync.WaitGroup
	for reader := 0; reader < 3; reader++ {
		readers.Add(1)
		go func(seed int64) {
			defer readers.Done()
			random := rand.New(rand.NewSource(seed))
			for !stop.Load() {
				limit := int(written.Load())
				if limit == 0 {
					continue
				}
				number := random.Intn(limit)
				key := []byte(fmt.Sprintf("key-%05d", number))
				value, found, err := db.Get(key)
				if err != nil || !found || string(value) != fmt.Sprintf("value-%d", number) {
					t.Errorf("acknowledged key %d missing or wrong: %q found=%v err=%v", number, value, found, err)
					return
				}
			}
		}(int64(reader + 1))
	}

	for number := 0; number < total; number++ {
		key := []byte(fmt.Sprintf("key-%05d", number))
		if err := db.Put(key, []byte(fmt.Sprintf("value-%d", number))); err != nil {
			t.Fatal(err)
		}
		written.Store(int64(number + 1))
	}
	stop.Store(true)
	readers.Wait()

	stats := db.Stats()
	t.Logf("flushes %d, compactions %d, tables %d, writer stalls %d", stats.Flushes, stats.Compactions, stats.Tables, stats.Stalls)
	if stats.Flushes < 5 {
		t.Fatalf("only %d flushes, the test needs many", stats.Flushes)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
