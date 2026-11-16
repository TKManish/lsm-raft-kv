package raft

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testSync() bool {
	return os.Getenv("RAFT_TEST_SYNC") == "1"
}

func waitUntil(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for " + what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestLeaderCommitsOnlyAfterItsOwnLogIsDurable(t *testing.T) {
	storage, state, err := OpenStorage(filepath.Join(t.TempDir(), "raft.wal"), true)
	if err != nil {
		t.Fatal(err)
	}
	var blocking atomic.Bool
	gate := make(chan struct{})
	var released sync.Once
	release := func() { released.Do(func() { close(gate) }) }
	storage.beforeSync = func() {
		if blocking.Load() {
			<-gate
		}
	}
	node := NewNode(0, 1, storage, state, nil, DefaultConfig(), make(chan ApplyMessage, 64))
	node.Start()
	defer node.Stop()
	defer release()

	waitUntil(t, "the single node to commit its first entry", func() bool {
		status := node.Status()
		return status.Role == Leader && status.CommitIndex >= 1
	})

	blocking.Store(true)
	index, _, ok := node.Propose([]byte("x"))
	if !ok {
		t.Fatal("leader refused the proposal")
	}
	time.Sleep(300 * time.Millisecond)
	if status := node.Status(); status.CommitIndex >= index {
		t.Fatalf("entry %d committed while the leader's own fsync was still blocked, commit index %d", index, status.CommitIndex)
	}

	release()
	waitUntil(t, "the entry to commit after the fsync finished", func() bool {
		return node.Status().CommitIndex >= index
	})
}

func TestFollowerSyncsEntriesItAlreadyHasBeforeAcknowledging(t *testing.T) {
	storage, state, err := OpenStorage(filepath.Join(t.TempDir(), "raft.wal"), true)
	if err != nil {
		t.Fatal(err)
	}
	var syncs atomic.Int64
	storage.beforeSync = func() { syncs.Add(1) }
	node := NewNode(1, 3, storage, state, nil, DefaultConfig(), make(chan ApplyMessage, 64))
	defer node.Stop()

	args := AppendArgs{
		Term:     1,
		LeaderID: 0,
		Entries:  []Entry{{Term: 1, Command: []byte("a")}, {Term: 1, Command: []byte("b")}},
	}
	reply, err := node.HandleAppend(args)
	if err != nil || !reply.Success {
		t.Fatalf("first append failed: %+v %v", reply, err)
	}

	node.mu.Lock()
	node.syncedIndex = 0
	node.mu.Unlock()
	before := syncs.Load()

	reply, err = node.HandleAppend(args)
	if err != nil || !reply.Success {
		t.Fatalf("repeated append failed: %+v %v", reply, err)
	}
	if syncs.Load() == before {
		t.Fatal("follower acknowledged entries that were not yet fsynced without syncing")
	}
	node.mu.Lock()
	synced := node.syncedIndex
	node.mu.Unlock()
	if synced != 2 {
		t.Fatalf("synced index %d want 2", synced)
	}
}
