package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func sampleRecords() []Record {
	return []Record{
		{Op: OpPut, Key: []byte("alpha"), Value: []byte("one")},
		{Op: OpPut, Key: []byte("beta"), Value: []byte{}},
		{Op: OpDelete, Key: []byte("alpha")},
		{Op: OpPut, Key: []byte{0, 1, 2, 255}, Value: bytes.Repeat([]byte{7}, 200)},
		{Op: OpPut, Key: []byte("gamma"), Value: []byte("three")},
	}
}

func sameRecords(t *testing.T, label string, got, want []Record) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %d records want %d", label, len(got), len(want))
	}
	for index := range want {
		if got[index].Op != want[index].Op ||
			!bytes.Equal(got[index].Key, want[index].Key) ||
			!bytes.Equal(got[index].Value, want[index].Value) {
			t.Fatalf("%s: record %d differs", label, index)
		}
	}
}

func openCollect(t *testing.T, path string) (*Log, []Record) {
	t.Helper()
	var records []Record
	log, err := Open(path, false, func(record Record) {
		records = append(records, Record{
			Op:    record.Op,
			Key:   append([]byte(nil), record.Key...),
			Value: append([]byte(nil), record.Value...),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return log, records
}

func writeLog(t *testing.T, path string, records []Record) []int64 {
	t.Helper()
	log, _ := openCollect(t, path)
	var ends []int64
	for _, record := range records {
		if err := log.Append(record); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, log.Size())
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	return ends
}

func completeBefore(records []Record, ends []int64, limit int64) ([]Record, int64) {
	var kept []Record
	var good int64
	for index, end := range ends {
		if end <= limit {
			kept = append(kept, records[index])
			good = end
		}
	}
	return kept, good
}

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	records := sampleRecords()
	writeLog(t, path, records)

	log, got := openCollect(t, path)
	defer log.Close()
	sameRecords(t, "round trip", got, records)
	if log.Dropped() != 0 {
		t.Fatalf("dropped %d bytes from a clean log", log.Dropped())
	}
}

func TestMissingFileStartsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	log, got := openCollect(t, path)
	defer log.Close()
	if len(got) != 0 || log.Size() != 0 || log.Dropped() != 0 {
		t.Fatalf("new log not empty: %d records size %d dropped %d", len(got), log.Size(), log.Dropped())
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("log file was not created: %v", err)
	}
}

func TestLargeRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	records := []Record{
		{Op: OpPut, Key: []byte("big"), Value: bytes.Repeat([]byte("x"), 3<<20)},
		{Op: OpPut, Key: []byte("small"), Value: []byte("y")},
	}
	writeLog(t, path, records)
	log, got := openCollect(t, path)
	defer log.Close()
	sameRecords(t, "large record", got, records)
}

func TestTornTailAtEveryLength(t *testing.T) {
	dir := t.TempDir()
	original := filepath.Join(dir, "original.log")
	records := sampleRecords()
	ends := writeLog(t, original, records)
	data, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	total := int64(len(data))
	extra := Record{Op: OpPut, Key: []byte("after"), Value: []byte("crash")}

	for cut := int64(0); cut <= total; cut++ {
		path := filepath.Join(dir, "cut.log")
		if err := os.WriteFile(path, data[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		label := fmt.Sprintf("cut at %d", cut)

		log, got := openCollect(t, path)
		want, good := completeBefore(records, ends, cut)
		sameRecords(t, label, got, want)
		if log.Dropped() != cut-good {
			t.Fatalf("%s: dropped %d want %d", label, log.Dropped(), cut-good)
		}
		if err := log.Append(extra); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}

		again, gotAgain := openCollect(t, path)
		sameRecords(t, label+" after append", gotAgain, append(append([]Record{}, want...), extra))
		again.Close()
		os.Remove(path)
	}
}

func TestFlippedByteStopsReplay(t *testing.T) {
	dir := t.TempDir()
	original := filepath.Join(dir, "original.log")
	records := sampleRecords()
	ends := writeLog(t, original, records)
	data, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	total := int64(len(data))

	for offset := int64(0); offset < total; offset++ {
		damaged := bytes.Clone(data)
		damaged[offset] ^= 0xFF
		path := filepath.Join(dir, "damaged.log")
		if err := os.WriteFile(path, damaged, 0o644); err != nil {
			t.Fatal(err)
		}
		label := fmt.Sprintf("flip at %d", offset)

		log, got := openCollect(t, path)
		want, good := completeBefore(records, ends, offset)
		sameRecords(t, label, got, want)
		if log.Dropped() != total-good {
			t.Fatalf("%s: dropped %d want %d", label, log.Dropped(), total-good)
		}
		log.Close()
		os.Remove(path)
	}
}

func TestConcurrentAppendsKeepPerWriterOrder(t *testing.T) {
	const writers = 8
	const perWriter = 200
	path := filepath.Join(t.TempDir(), "wal.log")
	log, _ := openCollect(t, path)

	var group sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		group.Add(1)
		go func(writer int) {
			defer group.Done()
			key := []byte(fmt.Sprintf("writer-%d", writer))
			for number := 0; number < perWriter; number++ {
				record := Record{Op: OpPut, Key: key, Value: []byte(fmt.Sprintf("%d", number))}
				if err := log.Append(record); err != nil {
					t.Error(err)
					return
				}
			}
		}(writer)
	}
	group.Wait()
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	again, got := openCollect(t, path)
	defer again.Close()
	if len(got) != writers*perWriter {
		t.Fatalf("got %d records want %d", len(got), writers*perWriter)
	}
	seen := map[string]int{}
	for _, record := range got {
		key := string(record.Key)
		if string(record.Value) != fmt.Sprintf("%d", seen[key]) {
			t.Fatalf("writer %s out of order: got %s want %d", key, record.Value, seen[key])
		}
		seen[key]++
	}
}

func TestFailedWriteMarksLogBroken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	log, _ := openCollect(t, path)
	log.file.Close()
	readOnly, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	log.file = readOnly

	record := Record{Op: OpPut, Key: []byte("k"), Value: []byte("v")}
	if err := log.Append(record); err == nil {
		t.Fatal("append on a read only file should fail")
	}
	if err := log.Append(record); !errors.Is(err, ErrBroken) {
		t.Fatalf("second append got %v want ErrBroken", err)
	}
}

func TestRejectsBadRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	log, _ := openCollect(t, path)
	defer log.Close()

	if err := log.Append(Record{Op: 9, Key: []byte("k")}); !errors.Is(err, ErrUnknownOp) {
		t.Fatalf("got %v want ErrUnknownOp", err)
	}

	saved := maxPayloadSize
	maxPayloadSize = 100
	defer func() { maxPayloadSize = saved }()
	big := Record{Op: OpPut, Key: []byte("k"), Value: make([]byte, 200)}
	if err := log.Append(big); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("got %v want ErrTooLarge", err)
	}
}

func TestAppendAfterCloseFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	log, _ := openCollect(t, path)
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if err := log.Append(Record{Op: OpPut, Key: []byte("k")}); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v want ErrClosed", err)
	}
}

func benchmarkPath(b *testing.B) string {
	dir, err := os.MkdirTemp(os.Getenv("BENCH_DIR"), "wal-bench-")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "wal.log")
}

func benchmarkAppend(b *testing.B, syncEveryWrite bool) {
	log, err := Open(benchmarkPath(b), syncEveryWrite, func(Record) {})
	if err != nil {
		b.Fatal(err)
	}
	defer log.Close()
	record := Record{Op: OpPut, Key: make([]byte, 16), Value: make([]byte, 100)}
	b.SetBytes(int64(headerSize + payloadPrefix + 16 + 100))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := log.Append(record); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendSyncEveryWrite(b *testing.B) {
	benchmarkAppend(b, true)
}

func BenchmarkAppendNoSync(b *testing.B) {
	benchmarkAppend(b, false)
}
