package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/TKManish/lsm-raft-kv/skiplist"
)

func makeEntries(count, valueSize int) []skiplist.Entry {
	entries := make([]skiplist.Entry, count)
	for i := range entries {
		entry := skiplist.Entry{Key: []byte(fmt.Sprintf("key-%06d", i*2))}
		if i%7 == 3 {
			entry.Deleted = true
		} else {
			value := []byte(fmt.Sprintf("v%d:", i))
			if len(value) < valueSize {
				value = append(value, bytes.Repeat([]byte("."), valueSize-len(value))...)
			}
			entry.Value = value
		}
		entries[i] = entry
	}
	return entries
}

func writeTable(t *testing.T, path string, entries []skiplist.Entry, options Options) {
	t.Helper()
	writer, err := NewWriter(path, len(entries), options)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := writer.Add(entry); err != nil {
			writer.Abort()
			t.Fatal(err)
		}
	}
	if err := writer.Finish(); err != nil {
		t.Fatal(err)
	}
}

func openTable(t *testing.T, path string) *Reader {
	t.Helper()
	reader, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close() })
	return reader
}

func sameEntry(got, want skiplist.Entry) bool {
	return bytes.Equal(got.Key, want.Key) && bytes.Equal(got.Value, want.Value) && got.Deleted == want.Deleted
}

func smallBlocks() Options {
	return Options{BlockSize: 128, FalsePositiveRate: 0.01}
}

func TestGetFindsEveryKeyAndNothingElse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := makeEntries(500, 20)
	writeTable(t, path, entries, smallBlocks())
	reader := openTable(t, path)

	if reader.Count() != 500 {
		t.Fatalf("count %d want 500", reader.Count())
	}
	info, err := os.Stat(path)
	if err != nil || reader.Size() != info.Size() {
		t.Fatalf("size %d but file is %v (%v)", reader.Size(), info, err)
	}
	if len(reader.index) < 20 {
		t.Fatalf("only %d blocks, the test needs many", len(reader.index))
	}
	for _, want := range entries {
		got, found, err := reader.Get(want.Key)
		if err != nil || !found || !sameEntry(got, want) {
			t.Fatalf("key %s: got %+v found=%v err=%v want %+v", want.Key, got, found, err, want)
		}
	}
	for i := 0; i < 500; i++ {
		key := []byte(fmt.Sprintf("key-%06d", i*2+1))
		if _, found, err := reader.Get(key); found || err != nil {
			t.Fatalf("absent key %s: found=%v err=%v", key, found, err)
		}
	}
	for _, key := range []string{"aaa", "zzz", ""} {
		if _, found, err := reader.Get([]byte(key)); found || err != nil {
			t.Fatalf("absent key %q: found=%v err=%v", key, found, err)
		}
	}
}

func TestIteratorWalksEverythingInOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := makeEntries(500, 20)
	writeTable(t, path, entries, smallBlocks())
	reader := openTable(t, path)

	index := 0
	iterator := reader.NewIterator()
	for iterator.First(); iterator.Valid(); iterator.Next() {
		if index >= len(entries) || !sameEntry(iterator.Entry(), entries[index]) {
			t.Fatalf("entry %d differs", index)
		}
		index++
	}
	if iterator.Err() != nil {
		t.Fatal(iterator.Err())
	}
	if index != len(entries) {
		t.Fatalf("iterated %d want %d", index, len(entries))
	}
}

func TestSeekMatchesBinarySearch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := makeEntries(300, 20)
	writeTable(t, path, entries, smallBlocks())
	reader := openTable(t, path)

	var targets []string
	for i := 0; i < 300; i++ {
		targets = append(targets, fmt.Sprintf("key-%06d", i*2), fmt.Sprintf("key-%06d", i*2+1))
	}
	targets = append(targets, "", "aaa", "zzz", "key-000000", "key-999999")

	iterator := reader.NewIterator()
	for _, target := range targets {
		want := sort.Search(len(entries), func(i int) bool {
			return bytes.Compare(entries[i].Key, []byte(target)) >= 0
		})
		iterator.Seek([]byte(target))
		if want == len(entries) {
			if iterator.Valid() {
				t.Fatalf("seek %q should run off the end", target)
			}
			continue
		}
		for offset := 0; want+offset < len(entries) && offset < 3; offset++ {
			if !iterator.Valid() || !sameEntry(iterator.Entry(), entries[want+offset]) {
				t.Fatalf("seek %q step %d differs", target, offset)
			}
			iterator.Next()
		}
	}
	if iterator.Err() != nil {
		t.Fatal(iterator.Err())
	}
}

func TestEmptySingleAndEmptyValueTables(t *testing.T) {
	dir := t.TempDir()

	emptyPath := filepath.Join(dir, "empty.sst")
	writeTable(t, emptyPath, nil, DefaultOptions())
	empty := openTable(t, emptyPath)
	if empty.Count() != 0 {
		t.Fatalf("empty table count %d", empty.Count())
	}
	if _, found, err := empty.Get([]byte("k")); found || err != nil {
		t.Fatalf("empty table get: found=%v err=%v", found, err)
	}
	iterator := empty.NewIterator()
	iterator.First()
	if iterator.Valid() || iterator.Err() != nil {
		t.Fatal("empty table iterator should be invalid without error")
	}
	iterator.Seek([]byte("k"))
	if iterator.Valid() || iterator.Err() != nil {
		t.Fatal("empty table seek should be invalid without error")
	}

	singlePath := filepath.Join(dir, "single.sst")
	single := []skiplist.Entry{
		{Key: []byte("only"), Value: nil},
		{Key: []byte("zzz"), Deleted: true},
	}
	writeTable(t, singlePath, single, DefaultOptions())
	reader := openTable(t, singlePath)
	got, found, err := reader.Get([]byte("only"))
	if err != nil || !found || got.Deleted || len(got.Value) != 0 {
		t.Fatalf("empty value: got %+v found=%v err=%v", got, found, err)
	}
	got, found, err = reader.Get([]byte("zzz"))
	if err != nil || !found || !got.Deleted {
		t.Fatalf("tombstone: got %+v found=%v err=%v", got, found, err)
	}
}

func TestValuesLargerThanBlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := makeEntries(20, 10000)
	writeTable(t, path, entries, Options{BlockSize: 4096, FalsePositiveRate: 0.01})
	reader := openTable(t, path)
	for _, want := range entries {
		got, found, err := reader.Get(want.Key)
		if err != nil || !found || !sameEntry(got, want) {
			t.Fatalf("key %s differs", want.Key)
		}
	}
}

func detectsDamage(path string) bool {
	reader, err := Open(path)
	if err != nil {
		return true
	}
	defer reader.Close()
	iterator := reader.NewIterator()
	for iterator.First(); iterator.Valid(); iterator.Next() {
	}
	return iterator.Err() != nil
}

func TestEveryFlippedByteIsDetected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "table.sst")
	writeTable(t, path, makeEntries(30, 8), smallBlocks())
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if detectsDamage(path) {
		t.Fatal("an undamaged table was reported as damaged")
	}

	damagedPath := filepath.Join(dir, "damaged.sst")
	for offset := range data {
		damaged := bytes.Clone(data)
		damaged[offset] ^= 0xFF
		if err := os.WriteFile(damagedPath, damaged, 0o644); err != nil {
			t.Fatal(err)
		}
		if !detectsDamage(damagedPath) {
			t.Fatalf("flipping byte %d of %d was not detected", offset, len(data))
		}
	}
}

func TestTruncatedFileIsRejected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "table.sst")
	writeTable(t, path, makeEntries(30, 8), smallBlocks())
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cutPath := filepath.Join(dir, "cut.sst")
	for length := 0; length < len(data); length++ {
		if err := os.WriteFile(cutPath, data[:length], 0o644); err != nil {
			t.Fatal(err)
		}
		if !detectsDamage(cutPath) {
			t.Fatalf("file cut to %d of %d bytes was accepted", length, len(data))
		}
	}
}

func TestUnsortedKeysAreRejected(t *testing.T) {
	dir := t.TempDir()
	cases := map[string][]string{
		"descending": {"b", "a"},
		"duplicate":  {"b", "b"},
	}
	for name, keys := range cases {
		writer, err := NewWriter(filepath.Join(dir, name+".sst"), 2, DefaultOptions())
		if err != nil {
			t.Fatal(err)
		}
		var last error
		for _, key := range keys {
			last = writer.Add(skiplist.Entry{Key: []byte(key), Value: []byte("v")})
		}
		writer.Abort()
		if !errors.Is(last, ErrUnsortedKeys) {
			t.Fatalf("%s: got %v want ErrUnsortedKeys", name, last)
		}
	}
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestFinishPublishesAtomically(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "table.sst")

	writer, err := NewWriter(path, 1, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(skiplist.Entry{Key: []byte("a"), Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if exists(path) || !exists(path+".tmp") {
		t.Fatal("before Finish only the temporary file should exist")
	}
	if err := writer.Finish(); err != nil {
		t.Fatal(err)
	}
	if !exists(path) || exists(path+".tmp") {
		t.Fatal("after Finish only the final file should exist")
	}

	aborted := filepath.Join(dir, "aborted.sst")
	second, err := NewWriter(aborted, 1, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	second.Add(skiplist.Entry{Key: []byte("a"), Value: []byte("1")})
	second.Abort()
	if exists(aborted) || exists(aborted+".tmp") {
		t.Fatal("abort should leave nothing behind")
	}
}

func TestBloomSkipsAbsentKeysAndMeasuresFalsePositives(t *testing.T) {
	const keys = 20000
	const probes = 60000
	const rate = 0.01
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := makeEntries(keys, 30)
	writeTable(t, path, entries, Options{BlockSize: 4096, FalsePositiveRate: rate})
	reader := openTable(t, path)

	for i := 0; i < probes; i++ {
		key := []byte(fmt.Sprintf("key-%06dx%d", (i%keys)*2, i/keys))
		if _, found, err := reader.Get(key); found || err != nil {
			t.Fatalf("absent key %s: found=%v err=%v", key, found, err)
		}
	}
	stats := reader.Stats()
	if stats.BloomSkips+stats.BlockReads != probes {
		t.Fatalf("skips %d plus reads %d is not %d probes", stats.BloomSkips, stats.BlockReads, probes)
	}
	measured := float64(stats.BlockReads) / probes
	t.Logf("configured %.3f measured %.5f block reads %d of %d absent lookups", rate, measured, stats.BlockReads, probes)
	if measured < rate*0.7 || measured > rate*1.3 {
		t.Fatalf("configured %.3f but measured %.5f", rate, measured)
	}

	skipsBefore := reader.Stats().BloomSkips
	for _, want := range entries {
		got, found, err := reader.Get(want.Key)
		if err != nil || !found || !sameEntry(got, want) {
			t.Fatalf("present key %s lost", want.Key)
		}
	}
	if reader.Stats().BloomSkips != skipsBefore {
		t.Fatal("the filter skipped a key that is in the table")
	}
}

func TestConcurrentGets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := makeEntries(2000, 20)
	writeTable(t, path, entries, smallBlocks())
	reader := openTable(t, path)

	var group sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			random := rand.New(rand.NewSource(int64(worker)))
			for round := 0; round < 3000; round++ {
				want := entries[random.Intn(len(entries))]
				got, found, err := reader.Get(want.Key)
				if err != nil || !found || !sameEntry(got, want) {
					t.Errorf("key %s differs", want.Key)
					return
				}
				missing := []byte(fmt.Sprintf("key-%06d", random.Intn(2000)*2+1))
				if _, found, _ := reader.Get(missing); found {
					t.Errorf("absent key %s found", missing)
					return
				}
			}
		}(worker)
	}
	group.Wait()
}

type benchTable struct {
	reader *Reader
	hits   [][]byte
	misses [][]byte
}

func newBenchTable(b *testing.B) benchTable {
	const keys = 100000
	dir, err := os.MkdirTemp(os.Getenv("BENCH_DIR"), "sstable-bench-")
	if err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(dir, "table.sst")
	writer, err := NewWriter(path, keys, DefaultOptions())
	if err != nil {
		b.Fatal(err)
	}
	value := bytes.Repeat([]byte("v"), 100)
	table := benchTable{}
	for i := 0; i < keys; i++ {
		key := []byte(fmt.Sprintf("key-%08d", i*2))
		if err := writer.Add(skiplist.Entry{Key: key, Value: value}); err != nil {
			b.Fatal(err)
		}
		table.hits = append(table.hits, key)
		table.misses = append(table.misses, []byte(fmt.Sprintf("key-%08dx", i*2)))
	}
	if err := writer.Finish(); err != nil {
		b.Fatal(err)
	}
	table.reader, err = Open(path)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		table.reader.Close()
		os.RemoveAll(dir)
	})
	random := rand.New(rand.NewSource(1))
	random.Shuffle(len(table.hits), func(i, j int) { table.hits[i], table.hits[j] = table.hits[j], table.hits[i] })
	random.Shuffle(len(table.misses), func(i, j int) { table.misses[i], table.misses[j] = table.misses[j], table.misses[i] })
	return table
}

func BenchmarkGetHit(b *testing.B) {
	table := newBenchTable(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		table.reader.Get(table.hits[i%len(table.hits)])
	}
}

func BenchmarkGetMissWithBloom(b *testing.B) {
	table := newBenchTable(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		table.reader.Get(table.misses[i%len(table.misses)])
	}
}

func BenchmarkGetMissWithoutBloom(b *testing.B) {
	table := newBenchTable(b)
	table.reader.bloom = nil
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		table.reader.Get(table.misses[i%len(table.misses)])
	}
}
