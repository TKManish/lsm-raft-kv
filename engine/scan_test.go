package engine

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
)

func expectedRange(model map[string]string, start, end string, limit int) []Pair {
	keys := make([]string, 0, len(model))
	for key := range model {
		if key >= start && (end == "" || key < end) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	pairs := make([]Pair, len(keys))
	for index, key := range keys {
		pairs[index] = Pair{Key: []byte(key), Value: []byte(model[key])}
	}
	return pairs
}

func samePairs(a, b []Pair) bool {
	if len(a) != len(b) {
		return false
	}
	for index := range a {
		if !bytes.Equal(a[index].Key, b[index].Key) || !bytes.Equal(a[index].Value, b[index].Value) {
			return false
		}
	}
	return true
}

func mustScan(t *testing.T, db *DB, start, end string, limit int) []Pair {
	t.Helper()
	pairs, err := db.Scan([]byte(start), []byte(end), limit)
	if err != nil {
		t.Fatal(err)
	}
	return pairs
}

func TestScanBounds(t *testing.T) {
	db := openSmall(t, t.TempDir(), 1<<20)
	defer db.Close()
	if got := mustScan(t, db, "", "", 0); len(got) != 0 {
		t.Fatalf("empty database returned %d pairs", len(got))
	}
	for _, key := range []string{"b", "d", "f", "h"} {
		db.Put([]byte(key), []byte("v-"+key))
	}
	db.Flush()
	db.Put([]byte("c"), []byte("v-c"))
	db.Put([]byte("g"), []byte("v-g"))

	cases := []struct {
		start, end string
		limit      int
		want       string
	}{
		{"", "", 0, "bcdfgh"},
		{"c", "g", 0, "cdf"},
		{"c", "f", 0, "cd"},
		{"cc", "gg", 0, "dfg"},
		{"", "d", 0, "bc"},
		{"f", "", 0, "fgh"},
		{"", "", 3, "bcd"},
		{"d", "", 2, "df"},
		{"i", "", 0, ""},
		{"a", "b", 0, ""},
		{"d", "d", 0, ""},
	}
	for _, c := range cases {
		var got string
		for _, pair := range mustScan(t, db, c.start, c.end, c.limit) {
			got += string(pair.Key)
			if string(pair.Value) != "v-"+string(pair.Key) {
				t.Fatalf("scan %q..%q key %s wrong value %q", c.start, c.end, pair.Key, pair.Value)
			}
		}
		if got != c.want {
			t.Fatalf("scan %q..%q limit %d got %q want %q", c.start, c.end, c.limit, got, c.want)
		}
	}
}

func TestScanHidesDeletedAndOverwrittenKeys(t *testing.T) {
	db := openSmall(t, t.TempDir(), 1<<20)
	defer db.Close()
	flushWith(t, db, putOp("a", "old"), putOp("b", "old"), putOp("c", "old"))
	flushWith(t, db, putOp("a", "new"), deleteOp("b"))
	db.Put([]byte("d"), []byte("fresh"))
	db.Delete([]byte("c"))

	got := mustScan(t, db, "", "", 0)
	want := []Pair{{[]byte("a"), []byte("new")}, {[]byte("d"), []byte("fresh")}}
	if !samePairs(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func checkScansAgainstModel(t *testing.T, options Options) {
	dir := t.TempDir()
	db := openWith(t, dir, options)
	model := map[string]string{}
	random := rand.New(rand.NewSource(5))

	for step := 0; step < 30000; step++ {
		key := fmt.Sprintf("key-%04d", random.Intn(1500))
		if random.Intn(10) < 7 {
			value := fmt.Sprintf("value-%d", step)
			db.Put([]byte(key), []byte(value))
			model[key] = value
		} else {
			db.Delete([]byte(key))
			delete(model, key)
		}
		if step%1000 == 999 {
			for probe := 0; probe < 5; probe++ {
				start := fmt.Sprintf("key-%04d", random.Intn(1600))
				end := ""
				if random.Intn(4) > 0 {
					end = fmt.Sprintf("key-%04d", random.Intn(1600))
				}
				limit := random.Intn(60)
				got := mustScan(t, db, start, end, limit)
				want := expectedRange(model, start, end, limit)
				if !samePairs(got, want) {
					t.Fatalf("step %d scan %q..%q limit %d: got %d pairs want %d", step, start, end, limit, len(got), len(want))
				}
			}
		}
		if step%7500 == 7499 {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = openWith(t, dir, options)
			if !samePairs(mustScan(t, db, "", "", 0), expectedRange(model, "", "", 0)) {
				t.Fatalf("full scan after reopen at step %d differs from the model", step)
			}
		}
	}
	db.Close()
}

func TestScanMatchesModelWithFlushes(t *testing.T) {
	checkScansAgainstModel(t, smallOptions(8<<10))
}

func TestScanMatchesModelWithCompaction(t *testing.T) {
	checkScansAgainstModel(t, compactingOptions(8<<10))
}

func TestScanWhileWritingAndCompacting(t *testing.T) {
	db := openWith(t, t.TempDir(), compactingOptions(4<<10))
	defer db.Close()

	const total = 6000
	var written atomic.Int64
	var stop atomic.Bool
	var scanners sync.WaitGroup
	for scanner := 0; scanner < 3; scanner++ {
		scanners.Add(1)
		go func() {
			defer scanners.Done()
			for !stop.Load() {
				before := int(written.Load())
				pairs, err := db.Scan(nil, nil, 0)
				if err != nil {
					t.Errorf("scan failed: %v", err)
					return
				}
				if len(pairs) < before {
					t.Errorf("scan saw %d keys but %d were acknowledged before it started", len(pairs), before)
					return
				}
				for index, pair := range pairs {
					if index > 0 && bytes.Compare(pairs[index-1].Key, pair.Key) >= 0 {
						t.Errorf("keys out of order at %d: %s then %s", index, pairs[index-1].Key, pair.Key)
						return
					}
					want := fmt.Sprintf("key-%05d", index)
					if string(pair.Key) != want {
						t.Errorf("position %d holds %s, want %s", index, pair.Key, want)
						return
					}
				}
			}
		}()
	}
	for number := 0; number < total; number++ {
		key := []byte(fmt.Sprintf("key-%05d", number))
		if err := db.Put(key, []byte("v")); err != nil {
			t.Fatal(err)
		}
		written.Store(int64(number + 1))
	}
	stop.Store(true)
	scanners.Wait()
	t.Logf("compactions %d, flushes %d", db.Stats().Compactions, db.Stats().Flushes)
}
