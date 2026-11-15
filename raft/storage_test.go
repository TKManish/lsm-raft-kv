package raft

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func sameLog(a, b []Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for index := range a {
		if a[index].Term != b[index].Term || a[index].Noop != b[index].Noop || !bytes.Equal(a[index].Command, b[index].Command) {
			return false
		}
	}
	return true
}

func openStorage(t *testing.T, path string) (*Storage, PersistentState) {
	t.Helper()
	storage, state, err := OpenStorage(path, false)
	if err != nil {
		t.Fatal(err)
	}
	return storage, state
}

func TestStorageStartsEmpty(t *testing.T) {
	storage, state := openStorage(t, filepath.Join(t.TempDir(), "raft.wal"))
	defer storage.Close()
	if state.Term != 0 || state.VotedFor != -1 || len(state.Log) != 1 {
		t.Fatalf("unexpected initial state %+v", state)
	}
}

func TestStorageRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	storage, _ := openStorage(t, path)
	if err := storage.SaveState(7, 2); err != nil {
		t.Fatal(err)
	}
	entries := []Entry{
		{Term: 1, Command: []byte("a")},
		{Term: 2, Noop: true},
		{Term: 2, Command: []byte("c")},
	}
	if err := storage.AppendEntries(1, entries); err != nil {
		t.Fatal(err)
	}
	if err := storage.Truncate(3); err != nil {
		t.Fatal(err)
	}
	if err := storage.AppendEntries(3, []Entry{{Term: 3, Command: []byte("d")}}); err != nil {
		t.Fatal(err)
	}
	storage.Close()

	again, state := openStorage(t, path)
	defer again.Close()
	want := []Entry{{}, {Term: 1, Command: []byte("a")}, {Term: 2, Noop: true}, {Term: 3, Command: []byte("d")}}
	if state.Term != 7 || state.VotedFor != 2 || !sameLog(state.Log, want) {
		t.Fatalf("got %+v want term 7 vote 2 log %+v", state, want)
	}
}

func TestStorageRemembersNoVote(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	storage, _ := openStorage(t, path)
	storage.SaveState(3, 1)
	storage.SaveState(4, -1)
	storage.Close()
	again, state := openStorage(t, path)
	defer again.Close()
	if state.Term != 4 || state.VotedFor != -1 {
		t.Fatalf("got term %d vote %d", state.Term, state.VotedFor)
	}
}

func TestStorageMatchesModelAfterRandomOperations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	storage, _ := openStorage(t, path)
	random := rand.New(rand.NewSource(4))
	model := []Entry{{}}
	term, vote := uint64(0), -1

	for step := 0; step < 3000; step++ {
		switch random.Intn(4) {
		case 0:
			term += uint64(random.Intn(3))
			vote = random.Intn(4) - 1
			storage.SaveState(term, vote)
		case 1:
			if len(model) > 1 {
				from := uint64(1 + random.Intn(len(model)-1))
				storage.Truncate(from)
				model = model[:from]
			}
		default:
			count := 1 + random.Intn(3)
			var batch []Entry
			for i := 0; i < count; i++ {
				batch = append(batch, Entry{Term: term, Command: []byte(fmt.Sprintf("cmd-%d-%d", step, i)), Noop: random.Intn(8) == 0})
			}
			storage.AppendEntries(uint64(len(model)), batch)
			model = append(model, batch...)
		}
		if step%500 == 499 {
			storage.Close()
			var state PersistentState
			storage, state = openStorage(t, path)
			if state.Term != term || state.VotedFor != vote || !sameLog(state.Log, model) {
				t.Fatalf("step %d: reopened state differs from the model", step)
			}
		}
	}
	storage.Close()
}

func TestStorageSurvivesCutAtEveryByte(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raft.wal")
	storage, _ := openStorage(t, path)
	var states []PersistentState
	log := []Entry{{}}
	snapshot := func(term uint64, vote int) {
		states = append(states, PersistentState{Term: term, VotedFor: vote, Log: append([]Entry(nil), log...)})
	}
	snapshot(0, -1)
	for round := 0; round < 12; round++ {
		term := uint64(round + 1)
		storage.SaveState(term, round%3)
		snapshot(term, round%3)
		entry := Entry{Term: term, Command: []byte(fmt.Sprintf("value-%d", round))}
		storage.AppendEntries(uint64(len(log)), []Entry{entry})
		log = append(log, entry)
		snapshot(term, round%3)
		if round%4 == 3 {
			storage.Truncate(uint64(len(log) - 1))
			log = log[:len(log)-1]
			snapshot(term, round%3)
		}
	}
	storage.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut <= len(data); cut++ {
		copyPath := filepath.Join(dir, "cut.wal")
		if err := os.WriteFile(copyPath, data[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		reopened, state, err := OpenStorage(copyPath, false)
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		reopened.Close()
		matched := false
		for _, candidate := range states {
			if candidate.Term == state.Term && candidate.VotedFor == state.VotedFor && sameLog(candidate.Log, state.Log) {
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("cut at %d produced a state that never existed: term %d vote %d log length %d", cut, state.Term, state.VotedFor, len(state.Log))
		}
	}
}
