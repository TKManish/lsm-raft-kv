package engine

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestWriteBatchAppliesEveryChangeAndSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db := openSmall(t, dir, 1<<20)
	db.Put([]byte("old"), []byte("1"))
	db.Put([]byte("doomed"), []byte("1"))
	err := db.Write([]Mutation{
		{Key: []byte("old"), Value: []byte("2")},
		{Key: []byte("doomed"), Delete: true},
		{Key: []byte("fresh"), Value: []byte("3")},
	})
	if err != nil {
		t.Fatal(err)
	}
	check := func(db *DB) {
		t.Helper()
		if value, _ := mustGet(t, db, []byte("old")); string(value) != "2" {
			t.Fatalf("old holds %q", value)
		}
		if _, found := mustGet(t, db, []byte("doomed")); found {
			t.Fatal("doomed survived the batch")
		}
		if value, _ := mustGet(t, db, []byte("fresh")); string(value) != "3" {
			t.Fatalf("fresh holds %q", value)
		}
	}
	check(db)
	db.Close()
	again := openSmall(t, dir, 1<<20)
	defer again.Close()
	check(again)
}

func TestWriteBatchLaterInTheBatchWins(t *testing.T) {
	db := openSmall(t, t.TempDir(), 1<<20)
	defer db.Close()
	db.Write([]Mutation{
		{Key: []byte("k"), Value: []byte("first")},
		{Key: []byte("k"), Value: []byte("second")},
		{Key: []byte("gone"), Value: []byte("x")},
		{Key: []byte("gone"), Delete: true},
	})
	if value, _ := mustGet(t, db, []byte("k")); string(value) != "second" {
		t.Fatalf("k holds %q", value)
	}
	if _, found := mustGet(t, db, []byte("gone")); found {
		t.Fatal("deleted key found")
	}
}

func TestMixedBatchesAndSinglesMatchModelAcrossFlushesAndReopens(t *testing.T) {
	dir := t.TempDir()
	options := compactingOptions(8 << 10)
	db := openWith(t, dir, options)
	model := map[string]string{}
	random := rand.New(rand.NewSource(12))

	for step := 0; step < 8000; step++ {
		var batch []Mutation
		for i := 0; i < 1+random.Intn(4); i++ {
			key := fmt.Sprintf("key-%03d", random.Intn(400))
			if random.Intn(4) == 0 {
				batch = append(batch, Mutation{Key: []byte(key), Delete: true})
				delete(model, key)
			} else {
				value := fmt.Sprintf("v-%d-%d", step, i)
				batch = append(batch, Mutation{Key: []byte(key), Value: []byte(value)})
				model[key] = value
			}
		}
		if err := db.Write(batch); err != nil {
			t.Fatal(err)
		}
		if step%2000 == 1999 {
			db.Close()
			db = openWith(t, dir, options)
		}
	}
	for number := 0; number < 400; number++ {
		key := fmt.Sprintf("key-%03d", number)
		value, found := mustGet(t, db, []byte(key))
		want, exists := model[key]
		if found != exists || (found && string(value) != want) {
			t.Fatalf("key %s got %q found=%v want %q exists=%v", key, value, found, want, exists)
		}
	}
	db.Close()
}

func TestUnsyncedWritesSurviveRotationsAndReopen(t *testing.T) {
	dir := t.TempDir()
	options := smallOptions(2 << 10)
	options.Sync = true
	db := openWith(t, dir, options)
	model := map[string]string{}
	for round := 0; round < 400; round++ {
		var batch []Mutation
		for item := 0; item < 5; item++ {
			key := fmt.Sprintf("key-%03d", (round*5+item)%250)
			value := fmt.Sprintf("round-%d-item-%d", round, item)
			batch = append(batch, Mutation{Key: []byte(key), Value: []byte(value)})
			model[key] = value
		}
		if err := db.WriteUnsynced(batch); err != nil {
			t.Fatal(err)
		}
		if round%7 == 6 {
			if err := db.SyncLog(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := db.SyncLog(); err != nil {
		t.Fatal(err)
	}
	if db.Stats().Flushes < 3 {
		t.Fatalf("only %d flushes, the test needs several log rotations", db.Stats().Flushes)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	again := openWith(t, dir, options)
	defer again.Close()
	for key, want := range model {
		value, found := mustGet(t, again, []byte(key))
		if !found || string(value) != want {
			t.Fatalf("key %s got %q found=%v want %q", key, value, found, want)
		}
	}
}
