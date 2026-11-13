package skiplist

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPutAndGet(t *testing.T) {
	list := NewWithSeed(1)
	list.Put([]byte("apple"), []byte("red"))
	list.Put([]byte("banana"), []byte("yellow"))

	entry, found := list.Get([]byte("apple"))
	if !found || string(entry.Value) != "red" || entry.Deleted {
		t.Fatalf("apple: got %+v found=%v", entry, found)
	}
	entry, found = list.Get([]byte("banana"))
	if !found || string(entry.Value) != "yellow" {
		t.Fatalf("banana: got %+v found=%v", entry, found)
	}
	if _, found := list.Get([]byte("cherry")); found {
		t.Fatal("cherry should not be found")
	}
}

func TestOverwriteKeepsOneEntry(t *testing.T) {
	list := NewWithSeed(1)
	list.Put([]byte("key"), []byte("first"))
	list.Put([]byte("key"), []byte("second"))

	entry, _ := list.Get([]byte("key"))
	if string(entry.Value) != "second" {
		t.Fatalf("got %q want second", entry.Value)
	}
	if list.Count() != 1 {
		t.Fatalf("count %d want 1", list.Count())
	}
}

func TestDeleteWritesTombstone(t *testing.T) {
	list := NewWithSeed(1)
	list.Put([]byte("key"), []byte("value"))
	list.Delete([]byte("key"))

	entry, found := list.Get([]byte("key"))
	if !found || !entry.Deleted {
		t.Fatalf("expected tombstone, got %+v found=%v", entry, found)
	}

	list.Delete([]byte("never-written"))
	entry, found = list.Get([]byte("never-written"))
	if !found || !entry.Deleted {
		t.Fatalf("expected tombstone for unseen key, got %+v found=%v", entry, found)
	}
}

func TestPutCopiesInput(t *testing.T) {
	list := NewWithSeed(1)
	key := []byte("key")
	value := []byte("value")
	list.Put(key, value)
	key[0] = 'X'
	value[0] = 'X'

	entry, found := list.Get([]byte("key"))
	if !found || string(entry.Value) != "value" {
		t.Fatalf("input mutation leaked: got %+v found=%v", entry, found)
	}
}

func TestSizeTracksBytes(t *testing.T) {
	list := NewWithSeed(1)
	list.Put([]byte("ab"), []byte("cde"))
	if list.Size() != 5 {
		t.Fatalf("size %d want 5", list.Size())
	}
	list.Put([]byte("ab"), []byte("x"))
	if list.Size() != 3 {
		t.Fatalf("size %d want 3", list.Size())
	}
	list.Delete([]byte("ab"))
	if list.Size() != 2 {
		t.Fatalf("size %d want 2", list.Size())
	}
}

func TestIteratorIsSorted(t *testing.T) {
	list := NewWithSeed(7)
	random := rand.New(rand.NewSource(7))
	expected := map[string]bool{}
	for i := 0; i < 5000; i++ {
		key := fmt.Sprintf("%06d", random.Intn(100000))
		expected[key] = true
		list.Put([]byte(key), []byte("v"))
	}

	var got []string
	iterator := list.NewIterator()
	for iterator.First(); iterator.Valid(); iterator.Next() {
		got = append(got, string(iterator.Entry().Key))
	}

	if len(got) != len(expected) {
		t.Fatalf("iterated %d keys want %d", len(got), len(expected))
	}
	if !sort.StringsAreSorted(got) {
		t.Fatal("iteration order is not sorted")
	}
}

func TestSeek(t *testing.T) {
	list := NewWithSeed(1)
	for _, key := range []string{"b", "d", "f"} {
		list.Put([]byte(key), []byte(key))
	}

	cases := []struct {
		target string
		want   string
		valid  bool
	}{
		{"a", "b", true},
		{"b", "b", true},
		{"c", "d", true},
		{"f", "f", true},
		{"g", "", false},
	}
	iterator := list.NewIterator()
	for _, c := range cases {
		iterator.Seek([]byte(c.target))
		if iterator.Valid() != c.valid {
			t.Fatalf("seek %q valid=%v want %v", c.target, iterator.Valid(), c.valid)
		}
		if c.valid && string(iterator.Entry().Key) != c.want {
			t.Fatalf("seek %q got %q want %q", c.target, iterator.Entry().Key, c.want)
		}
	}
}

type modelEntry struct {
	value   string
	deleted bool
}

func TestModelAgainstMap(t *testing.T) {
	list := NewWithSeed(42)
	model := map[string]modelEntry{}
	random := rand.New(rand.NewSource(42))

	for step := 0; step < 200000; step++ {
		key := fmt.Sprintf("%04d", random.Intn(1000))
		switch action := random.Intn(10); {
		case action < 6:
			value := fmt.Sprintf("value-%d", step)
			list.Put([]byte(key), []byte(value))
			model[key] = modelEntry{value: value}
		case action < 8:
			list.Delete([]byte(key))
			model[key] = modelEntry{deleted: true}
		default:
			entry, found := list.Get([]byte(key))
			want, exists := model[key]
			if found != exists {
				t.Fatalf("step %d key %s found=%v want %v", step, key, found, exists)
			}
			if found && (entry.Deleted != want.deleted || string(entry.Value) != want.value) {
				t.Fatalf("step %d key %s got %+v want %+v", step, key, entry, want)
			}
		}
	}

	if list.Count() != int64(len(model)) {
		t.Fatalf("count %d want %d", list.Count(), len(model))
	}

	var wantKeys []string
	var wantSize int64
	for key, entry := range model {
		wantKeys = append(wantKeys, key)
		wantSize += int64(len(key) + len(entry.value))
	}
	sort.Strings(wantKeys)
	if list.Size() != wantSize {
		t.Fatalf("size %d want %d", list.Size(), wantSize)
	}

	index := 0
	iterator := list.NewIterator()
	for iterator.First(); iterator.Valid(); iterator.Next() {
		entry := iterator.Entry()
		if index >= len(wantKeys) || string(entry.Key) != wantKeys[index] {
			t.Fatalf("iteration mismatch at %d", index)
		}
		want := model[wantKeys[index]]
		if entry.Deleted != want.deleted || string(entry.Value) != want.value {
			t.Fatalf("iteration entry %s got %+v want %+v", wantKeys[index], entry, want)
		}
		index++
	}
	if index != len(wantKeys) {
		t.Fatalf("iterated %d want %d", index, len(wantKeys))
	}
}

func TestConcurrentReadersWithWriter(t *testing.T) {
	const total = 20000
	list := NewWithSeed(3)

	order := rand.New(rand.NewSource(3)).Perm(total)
	var finished atomic.Bool
	var failures atomic.Int64
	var readers sync.WaitGroup

	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func(seed int64) {
			defer readers.Done()
			random := rand.New(rand.NewSource(seed))
			rounds := 0
			for !finished.Load() {
				key := fmt.Sprintf("%06d", random.Intn(total))
				entry, found := list.Get([]byte(key))
				if found && string(entry.Value) != "value-"+key {
					failures.Add(1)
				}
				rounds++
				if rounds%200 == 0 {
					var previous []byte
					iterator := list.NewIterator()
					for iterator.First(); iterator.Valid(); iterator.Next() {
						current := iterator.Entry().Key
						if previous != nil && bytes.Compare(previous, current) >= 0 {
							failures.Add(1)
							break
						}
						previous = current
					}
				}
			}
		}(int64(r + 100))
	}

	for _, number := range order {
		key := fmt.Sprintf("%06d", number)
		list.Put([]byte(key), []byte("value-"+key))
	}
	finished.Store(true)
	readers.Wait()

	if failures.Load() != 0 {
		t.Fatalf("readers saw %d inconsistencies", failures.Load())
	}
	if list.Count() != total {
		t.Fatalf("count %d want %d", list.Count(), total)
	}
	for number := 0; number < total; number++ {
		key := fmt.Sprintf("%06d", number)
		entry, found := list.Get([]byte(key))
		if !found || string(entry.Value) != "value-"+key {
			t.Fatalf("missing or wrong key %s", key)
		}
	}
}

func makeKeys(count int) [][]byte {
	random := rand.New(rand.NewSource(1))
	keys := make([][]byte, count)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("%012d", random.Intn(count*4+1)))
	}
	return keys
}

func BenchmarkPut(b *testing.B) {
	list := NewWithSeed(1)
	keys := makeKeys(b.N)
	value := make([]byte, 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		list.Put(keys[i], value)
	}
}

func BenchmarkGet(b *testing.B) {
	list := NewWithSeed(1)
	keys := makeKeys(100000)
	value := make([]byte, 100)
	for _, key := range keys {
		list.Put(key, value)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		list.Get(keys[i%len(keys)])
	}
}

func BenchmarkGetParallel(b *testing.B) {
	list := NewWithSeed(1)
	keys := makeKeys(100000)
	value := make([]byte, 100)
	for _, key := range keys {
		list.Put(key, value)
	}
	b.ResetTimer()
	var workers atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		i := rand.New(rand.NewSource(workers.Add(1))).Intn(len(keys))
		for pb.Next() {
			list.Get(keys[i%len(keys)])
			i++
		}
	})
}
