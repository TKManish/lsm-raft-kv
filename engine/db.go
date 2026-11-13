package engine

import (
	"os"
	"path/filepath"
	"sync"

	"github.com/TKManish/lsm-raft-kv/skiplist"
	"github.com/TKManish/lsm-raft-kv/wal"
)

type Options struct {
	Sync bool
}

func DefaultOptions() Options {
	return Options{Sync: true}
}

type DB struct {
	mu       sync.Mutex
	log      *wal.Log
	memtable *skiplist.List
}

func Open(dir string, options Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	memtable := skiplist.New()
	log, err := wal.Open(filepath.Join(dir, "wal.log"), options.Sync, func(record wal.Record) {
		switch record.Op {
		case wal.OpPut:
			memtable.Put(record.Key, record.Value)
		case wal.OpDelete:
			memtable.Delete(record.Key)
		}
	})
	if err != nil {
		return nil, err
	}
	return &DB{log: log, memtable: memtable}, nil
}

func (db *DB) Put(key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.log.Append(wal.Record{Op: wal.OpPut, Key: key, Value: value}); err != nil {
		return err
	}
	db.memtable.Put(key, value)
	return nil
}

func (db *DB) Delete(key []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.log.Append(wal.Record{Op: wal.OpDelete, Key: key}); err != nil {
		return err
	}
	db.memtable.Delete(key)
	return nil
}

func (db *DB) Get(key []byte) ([]byte, bool) {
	entry, found := db.memtable.Get(key)
	if !found || entry.Deleted {
		return nil, false
	}
	return entry.Value, true
}

func (db *DB) DroppedOnOpen() int64 {
	return db.log.Dropped()
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.log.Close()
}
