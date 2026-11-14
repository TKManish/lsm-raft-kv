package engine

import (
	"fmt"
	"math/rand"
	"os"
	"testing"
)

func benchDirectory(b *testing.B) string {
	dir, err := os.MkdirTemp(os.Getenv("BENCH_DIR"), "engine-bench-")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func benchKey(number int) []byte {
	return []byte(fmt.Sprintf("key-%012d", number))
}

func benchmarkPut(b *testing.B, syncEveryWrite bool) {
	db, err := Open(benchDirectory(b), Options{Sync: syncEveryWrite})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	keys := make([][]byte, b.N)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	value := make([]byte, 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Put(keys[i], value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPutNoSync(b *testing.B) {
	benchmarkPut(b, false)
}

func BenchmarkPutSyncEveryWrite(b *testing.B) {
	benchmarkPut(b, true)
}

func loadedDatabase(b *testing.B, trigger int) (*DB, int) {
	const keys = 300000
	db, err := Open(benchDirectory(b), Options{Sync: false, MemtableSize: 1 << 20, CompactionTrigger: trigger})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	value := make([]byte, 100)
	for _, number := range rand.New(rand.NewSource(7)).Perm(keys) {
		if err := db.Put(benchKey(number*2), value); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	if trigger > 0 {
		if err := db.Compact(); err != nil {
			b.Fatal(err)
		}
	}
	return db, keys
}

func benchmarkGet(b *testing.B, trigger int, present bool) {
	db, keys := loadedDatabase(b, trigger)
	order := rand.New(rand.NewSource(1)).Perm(keys)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		number := order[i%keys] * 2
		if !present {
			number++
		}
		if _, found, err := db.Get(benchKey(number)); err != nil || found != present {
			b.Fatalf("unexpected result: found=%v err=%v", found, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(db.Stats().Tables), "tables")
}

func BenchmarkGetPresentWithoutCompaction(b *testing.B) { benchmarkGet(b, -1, true) }
func BenchmarkGetPresentWithCompaction(b *testing.B)    { benchmarkGet(b, 4, true) }
func BenchmarkGetMissWithoutCompaction(b *testing.B)    { benchmarkGet(b, -1, false) }
func BenchmarkGetMissWithCompaction(b *testing.B)       { benchmarkGet(b, 4, false) }

func benchmarkScan(b *testing.B, trigger int, width int) {
	db, keys := loadedDatabase(b, trigger)
	order := rand.New(rand.NewSource(3)).Perm(keys - width)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := order[i%len(order)] * 2
		pairs, err := db.Scan(benchKey(start), nil, width)
		if err != nil || len(pairs) != width {
			b.Fatalf("got %d pairs err=%v", len(pairs), err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(db.Stats().Tables), "tables")
}

func BenchmarkScan100WithoutCompaction(b *testing.B) { benchmarkScan(b, -1, 100) }
func BenchmarkScan100WithCompaction(b *testing.B)    { benchmarkScan(b, 4, 100) }
