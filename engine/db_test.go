package engine

import (
	"bytes"
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func openTest(t *testing.T, dir string, sync bool) *DB {
	t.Helper()
	db, err := Open(dir, Options{Sync: sync})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func mustGet(t *testing.T, db *DB, key []byte) ([]byte, bool) {
	t.Helper()
	value, found, err := db.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	return value, found
}

func TestPutGetDelete(t *testing.T) {
	db := openTest(t, t.TempDir(), false)
	defer db.Close()

	if err := db.Put([]byte("name"), []byte("manish")); err != nil {
		t.Fatal(err)
	}
	value, found := mustGet(t, db, []byte("name"))
	if !found || string(value) != "manish" {
		t.Fatalf("got %q found=%v", value, found)
	}

	if err := db.Put([]byte("name"), []byte("kumar")); err != nil {
		t.Fatal(err)
	}
	value, _ = mustGet(t, db, []byte("name"))
	if string(value) != "kumar" {
		t.Fatalf("overwrite got %q", value)
	}

	if err := db.Delete([]byte("name")); err != nil {
		t.Fatal(err)
	}
	if _, found := mustGet(t, db, []byte("name")); found {
		t.Fatal("deleted key still found")
	}
	if _, found := mustGet(t, db, []byte("never")); found {
		t.Fatal("unknown key found")
	}
}

func TestDataSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, true)
	db.Put([]byte("kept"), []byte("yes"))
	db.Put([]byte("removed"), []byte("soon"))
	db.Delete([]byte("removed"))
	db.Put([]byte("changed"), []byte("old"))
	db.Put([]byte("changed"), []byte("new"))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	again := openTest(t, dir, true)
	defer again.Close()
	if value, found := mustGet(t, again, []byte("kept")); !found || string(value) != "yes" {
		t.Fatalf("kept: %q found=%v", value, found)
	}
	if _, found := mustGet(t, again, []byte("removed")); found {
		t.Fatal("delete was lost on reopen")
	}
	if value, _ := mustGet(t, again, []byte("changed")); string(value) != "new" {
		t.Fatalf("changed: %q", value)
	}
}

func TestUseAfterCloseFails(t *testing.T) {
	db := openTest(t, t.TempDir(), false)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k"), []byte("v")); err != ErrClosed {
		t.Fatalf("put after close got %v want ErrClosed", err)
	}
	if err := db.Close(); err != ErrClosed {
		t.Fatalf("second close got %v want ErrClosed", err)
	}
}

func TestModelWithReopens(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir, false)
	model := map[string]string{}
	random := rand.New(rand.NewSource(5))

	for step := 0; step < 20000; step++ {
		key := fmt.Sprintf("key-%03d", random.Intn(500))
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
		if step%1500 == 1499 {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = openTest(t, dir, false)
			for key, want := range model {
				value, found := mustGet(t, db, []byte(key))
				if !found || string(value) != want {
					t.Fatalf("after reopen at step %d key %s got %q found=%v want %q", step, key, value, found, want)
				}
			}
		}
	}
	db.Close()
}

func TestConcurrentWritersAndReaders(t *testing.T) {
	const writers = 4
	const perWriter = 500
	dir := t.TempDir()
	db := openTest(t, dir, false)

	var group sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		group.Add(1)
		go func(writer int) {
			defer group.Done()
			for number := 0; number < perWriter; number++ {
				key := []byte(fmt.Sprintf("w%d-%04d", writer, number))
				if err := db.Put(key, key); err != nil {
					t.Error(err)
					return
				}
				value, found, err := db.Get(key)
				if err != nil || !found || !bytes.Equal(value, key) {
					t.Errorf("own write not visible: %s", key)
					return
				}
			}
		}(writer)
	}
	group.Wait()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	again := openTest(t, dir, false)
	defer again.Close()
	for writer := 0; writer < writers; writer++ {
		for number := 0; number < perWriter; number++ {
			key := []byte(fmt.Sprintf("w%d-%04d", writer, number))
			if value, found := mustGet(t, again, key); !found || !bytes.Equal(value, key) {
				t.Fatalf("missing after reopen: %s", key)
			}
		}
	}
}
