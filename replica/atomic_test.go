package replica

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/TKManish/lsm-raft-kv/engine"
	"github.com/TKManish/lsm-raft-kv/raft"
)

func TestEngineStateIsConsistentAfterACrashAtAnyByte(t *testing.T) {
	dir := t.TempDir()
	network := raft.NewNetwork(1)
	options := Options{Engine: engine.Options{MemtableSize: 8 << 20, CompactionTrigger: -1}, ProposalTimeout: 2 * time.Second}
	replica, err := Open(0, 1, dir, network.Transport(0), testConfig(), options)
	if err != nil {
		t.Fatal(err)
	}
	network.Attach(0, replica.Node())
	replica.Start()
	clerk := NewClerk([]Server{replica}, 1, 20*time.Second)
	for i := 0; i < 25; i++ {
		if err := clerk.Append([]byte("log"), []byte(fmt.Sprintf("t%d;", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}

	logs, err := filepath.Glob(filepath.Join(dir, "data", "*.wal"))
	if err != nil || len(logs) != 1 {
		t.Fatalf("expected one engine log, found %v err=%v", logs, err)
	}
	original, err := os.ReadFile(logs[0])
	if err != nil {
		t.Fatal(err)
	}

	for cut := 0; cut <= len(original); cut++ {
		copyDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(copyDir, filepath.Base(logs[0])), original[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		db, err := engine.Open(copyDir, options.Engine)
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		value, _, _ := db.Get([]byte("log"))
		record, hasRecord, _ := db.Get(clientKey(1))
		applied, hasApplied, _ := db.Get(appliedKey)
		db.Close()

		count := len(tokens(string(value)))
		var sequence uint64
		if hasRecord {
			sequence = binary.BigEndian.Uint64(record[0:8])
		}
		var appliedIndex uint64
		if hasApplied {
			appliedIndex = binary.BigEndian.Uint64(applied)
		}
		if uint64(count) != sequence {
			t.Fatalf("cut %d: the log holds %d tokens but the client record says sequence %d", cut, count, sequence)
		}
		if count > 0 && appliedIndex != uint64(count)+1 {
			t.Fatalf("cut %d: %d tokens but applied index is %d", cut, count, appliedIndex)
		}
	}
}
