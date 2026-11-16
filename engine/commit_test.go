package engine

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/TKManish/lsm-raft-kv/wal"
)

func durableOptions(memtableSize int64) Options {
	options := smallOptions(memtableSize)
	options.Sync = true
	return options
}

func TestConcurrentDurableWritesAreGroupedAndNeverLost(t *testing.T) {
	dir := t.TempDir()
	options := durableOptions(8 << 10)
	db := openWith(t, dir, options)
	db.groupStep = func() { time.Sleep(time.Millisecond) }

	const writers = 16
	const rounds = 60
	var group sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		group.Add(1)
		go func(writer int) {
			defer group.Done()
			for round := 0; round < rounds; round++ {
				key := []byte(fmt.Sprintf("writer-%02d-key-%02d", writer, round%10))
				if round%7 == 6 {
					if err := db.Delete(key); err != nil {
						t.Errorf("delete: %v", err)
						return
					}
					continue
				}
				value := []byte(fmt.Sprintf("round-%d", round))
				if err := db.Put(key, value); err != nil {
					t.Errorf("put: %v", err)
					return
				}
				got, found, err := db.Get(key)
				if err != nil || !found || string(got) != string(value) {
					t.Errorf("acknowledged write not visible: %q found=%v err=%v want %q", got, found, err, value)
					return
				}
			}
		}(writer)
	}
	group.Wait()

	stats := db.Stats()
	if stats.GroupedWrites != writers*rounds {
		t.Fatalf("%d writes went through group commit, want %d", stats.GroupedWrites, writers*rounds)
	}
	if stats.Groups >= stats.GroupedWrites {
		t.Fatalf("%d groups for %d writes, writes were never combined", stats.Groups, stats.GroupedWrites)
	}
	t.Logf("%d writes in %d groups, %.1f writes per fsync", stats.GroupedWrites, stats.Groups, float64(stats.GroupedWrites)/float64(stats.Groups))

	expected := map[string]string{}
	for writer := 0; writer < writers; writer++ {
		for round := 0; round < rounds; round++ {
			key := fmt.Sprintf("writer-%02d-key-%02d", writer, round%10)
			if round%7 == 6 {
				delete(expected, key)
			} else {
				expected[key] = fmt.Sprintf("round-%d", round)
			}
		}
	}
	check := func(db *DB, label string) {
		for writer := 0; writer < writers; writer++ {
			for slot := 0; slot < 10; slot++ {
				key := fmt.Sprintf("writer-%02d-key-%02d", writer, slot)
				value, found := mustGet(t, db, []byte(key))
				want, exists := expected[key]
				if found != exists || (found && string(value) != want) {
					t.Fatalf("%s: key %s got %q found=%v want %q exists=%v", label, key, value, found, want, exists)
				}
			}
		}
	}
	check(db, "before close")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	again := openWith(t, dir, options)
	defer again.Close()
	check(again, "after reopen")
}

func TestDurableWriteAfterCloseFails(t *testing.T) {
	db := openWith(t, t.TempDir(), durableOptions(1<<20))
	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("b"), []byte("2")); !errors.Is(err, ErrClosed) {
		t.Fatalf("put after close returned %v, want ErrClosed", err)
	}
}

func TestOneTooLargeWriteDoesNotFailItsGroup(t *testing.T) {
	db := openWith(t, t.TempDir(), durableOptions(1<<20))
	defer db.Close()
	db.groupStep = func() { time.Sleep(time.Millisecond) }

	huge := make([]byte, 65<<20)
	results := make([]error, 8)
	var group sync.WaitGroup
	for index := range results {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			key := []byte(fmt.Sprintf("key-%d", index))
			if index == 3 {
				results[index] = db.Put(key, huge)
				return
			}
			results[index] = db.Put(key, []byte("small"))
		}(index)
	}
	group.Wait()

	for index, err := range results {
		if index == 3 {
			if !errors.Is(err, wal.ErrTooLarge) {
				t.Fatalf("oversized write returned %v, want ErrTooLarge", err)
			}
			if _, found := mustGet(t, db, []byte("key-3")); found {
				t.Fatal("rejected write is visible")
			}
			continue
		}
		if err != nil {
			t.Fatalf("small write %d failed: %v", index, err)
		}
		if _, found := mustGet(t, db, []byte(fmt.Sprintf("key-%d", index))); !found {
			t.Fatalf("small write %d lost", index)
		}
	}
}
