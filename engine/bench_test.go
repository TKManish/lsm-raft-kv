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

func loadedDatabase(b *testing.B) (*DB, int) {
	const keys = 300000
	db, err := Open(benchDirectory(b), Options{Sync: false, MemtableSize: 1 << 20})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	value := make([]byte, 100)
	for i := 0; i < keys; i++ {
		if err := db.Put(benchKey(i*2), value); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	return db, keys
}

func BenchmarkGetPresentAcrossTables(b *testing.B) {
	db, keys := loadedDatabase(b)
	order := rand.New(rand.NewSource(1)).Perm(keys)
	b.ReportMetric(float64(db.Stats().Tables), "tables")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := benchKey(order[i%keys] * 2)
		if _, found, err := db.Get(key); err != nil || !found {
			b.Fatalf("key missing: found=%v err=%v", found, err)
		}
	}
}

func BenchmarkGetMissAcrossTables(b *testing.B) {
	db, keys := loadedDatabase(b)
	order := rand.New(rand.NewSource(2)).Perm(keys)
	b.ReportMetric(float64(db.Stats().Tables), "tables")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := benchKey(order[i%keys]*2 + 1)
		if _, found, err := db.Get(key); err != nil || found {
			b.Fatalf("unexpected result: found=%v err=%v", found, err)
		}
	}
}
