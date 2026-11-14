package merge

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/TKManish/lsm-raft-kv/skiplist"
)

type sliceSource struct {
	entries  []skiplist.Entry
	position int
	failAt   int
}

func newSliceSource(entries []skiplist.Entry) *sliceSource {
	return &sliceSource{entries: entries, failAt: -1}
}

func (s *sliceSource) Valid() bool {
	return s.position < len(s.entries) && s.Err() == nil
}

func (s *sliceSource) Entry() skiplist.Entry {
	return s.entries[s.position]
}

func (s *sliceSource) Next() {
	s.position++
}

func (s *sliceSource) Err() error {
	if s.failAt >= 0 && s.position >= s.failAt {
		return errors.New("source failed")
	}
	return nil
}

func entry(key, value string, deleted bool) skiplist.Entry {
	return skiplist.Entry{Key: []byte(key), Value: []byte(value), Deleted: deleted}
}

func collect(it *Iterator) []skiplist.Entry {
	var out []skiplist.Entry
	for ; it.Valid(); it.Next() {
		out = append(out, it.Entry())
	}
	return out
}

func sameEntries(got, want []skiplist.Entry) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if !bytes.Equal(got[i].Key, want[i].Key) || !bytes.Equal(got[i].Value, want[i].Value) || got[i].Deleted != want[i].Deleted {
			return false
		}
	}
	return true
}

func TestNewestSourceWinsOnEqualKeys(t *testing.T) {
	newest := newSliceSource([]skiplist.Entry{entry("b", "new", false), entry("d", "", true)})
	middle := newSliceSource([]skiplist.Entry{entry("a", "mid", false), entry("b", "mid", false)})
	oldest := newSliceSource([]skiplist.Entry{entry("b", "old", false), entry("c", "old", false), entry("d", "old", false)})

	got := collect(New([]Source{newest, middle, oldest}, false))
	want := []skiplist.Entry{
		entry("a", "mid", false),
		entry("b", "new", false),
		entry("c", "old", false),
		entry("d", "", true),
	}
	if !sameEntries(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}
}

func TestDropTombstonesRemovesDeletedKeysEntirely(t *testing.T) {
	newest := newSliceSource([]skiplist.Entry{entry("b", "", true), entry("d", "", true)})
	oldest := newSliceSource([]skiplist.Entry{entry("a", "1", false), entry("b", "1", false), entry("d", "1", false)})

	got := collect(New([]Source{newest, oldest}, true))
	want := []skiplist.Entry{entry("a", "1", false)}
	if !sameEntries(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}

	newest = newSliceSource([]skiplist.Entry{entry("b", "", true), entry("d", "", true)})
	oldest = newSliceSource([]skiplist.Entry{entry("a", "1", false), entry("b", "1", false), entry("d", "1", false)})
	kept := collect(New([]Source{newest, oldest}, false))
	if len(kept) != 3 || !kept[1].Deleted || !kept[2].Deleted {
		t.Fatalf("tombstones should be kept: %+v", kept)
	}
}

func TestEmptyAndSingleSources(t *testing.T) {
	if got := collect(New(nil, false)); len(got) != 0 {
		t.Fatalf("no sources gave %+v", got)
	}
	empty := newSliceSource(nil)
	if got := collect(New([]Source{empty, newSliceSource(nil)}, false)); len(got) != 0 {
		t.Fatalf("empty sources gave %+v", got)
	}
	one := []skiplist.Entry{entry("a", "1", false), entry("b", "2", false)}
	got := collect(New([]Source{newSliceSource(nil), newSliceSource(one), newSliceSource(nil)}, false))
	if !sameEntries(got, one) {
		t.Fatalf("single source changed: %+v", got)
	}
}

func TestErrorsStopTheMerge(t *testing.T) {
	good := newSliceSource([]skiplist.Entry{entry("a", "1", false), entry("c", "1", false), entry("e", "1", false)})
	bad := newSliceSource([]skiplist.Entry{entry("b", "1", false), entry("d", "1", false), entry("f", "1", false)})
	bad.failAt = 1

	it := New([]Source{good, bad}, false)
	for ; it.Valid(); it.Next() {
	}
	if it.Err() == nil {
		t.Fatal("source failure was not reported")
	}

	broken := newSliceSource([]skiplist.Entry{entry("a", "1", false)})
	broken.failAt = 0
	it = New([]Source{broken}, false)
	if it.Valid() || it.Err() == nil {
		t.Fatal("a source that fails from the start should fail the merge")
	}
}

func TestMergeMatchesModel(t *testing.T) {
	random := rand.New(rand.NewSource(3))
	for round := 0; round < 300; round++ {
		sourceCount := random.Intn(8)
		var sources []Source
		model := map[string]skiplist.Entry{}
		for index := 0; index < sourceCount; index++ {
			keys := map[string]bool{}
			for i := 0; i < random.Intn(40); i++ {
				keys[fmt.Sprintf("key-%03d", random.Intn(60))] = true
			}
			var sorted []string
			for key := range keys {
				sorted = append(sorted, key)
			}
			sort.Strings(sorted)
			var entries []skiplist.Entry
			for _, key := range sorted {
				e := skiplist.Entry{Key: []byte(key)}
				if random.Intn(4) == 0 {
					e.Deleted = true
				} else {
					e.Value = []byte(fmt.Sprintf("source-%d-round-%d", index, round))
				}
				entries = append(entries, e)
				if _, taken := model[key]; !taken {
					model[key] = e
				}
			}
			sources = append(sources, newSliceSource(entries))
		}

		for _, drop := range []bool{false, true} {
			var fresh []Source
			for _, source := range sources {
				copied := *(source.(*sliceSource))
				copied.position = 0
				fresh = append(fresh, &copied)
			}
			var want []skiplist.Entry
			var keys []string
			for key := range model {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				if drop && model[key].Deleted {
					continue
				}
				want = append(want, model[key])
			}
			got := collect(New(fresh, drop))
			if !sameEntries(got, want) {
				t.Fatalf("round %d drop=%v: got %d entries want %d", round, drop, len(got), len(want))
			}
		}
	}
}

func TestOutputKeysAreStrictlyIncreasing(t *testing.T) {
	random := rand.New(rand.NewSource(8))
	var sources []Source
	for index := 0; index < 6; index++ {
		var entries []skiplist.Entry
		for number := 0; number < 500; number++ {
			if random.Intn(3) == 0 {
				entries = append(entries, entry(fmt.Sprintf("key-%05d", number), "v", false))
			}
		}
		sources = append(sources, newSliceSource(entries))
	}
	var previous []byte
	it := New(sources, false)
	for ; it.Valid(); it.Next() {
		key := it.Entry().Key
		if previous != nil && bytes.Compare(previous, key) >= 0 {
			t.Fatalf("keys not strictly increasing: %s then %s", previous, key)
		}
		previous = append(previous[:0], key...)
	}
}

func BenchmarkMergeEightSources(b *testing.B) {
	var sources []*sliceSource
	for index := 0; index < 8; index++ {
		var entries []skiplist.Entry
		for number := 0; number < 20000; number++ {
			entries = append(entries, skiplist.Entry{
				Key:   []byte(fmt.Sprintf("key-%08d", number*8+index)),
				Value: make([]byte, 100),
			})
		}
		sources = append(sources, newSliceSource(entries))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var fresh []Source
		for _, source := range sources {
			copied := *source
			copied.position = 0
			fresh = append(fresh, &copied)
		}
		count := 0
		for it := New(fresh, false); it.Valid(); it.Next() {
			count++
		}
		if count != 160000 {
			b.Fatalf("merged %d entries", count)
		}
	}
}
