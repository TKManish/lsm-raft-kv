package main

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/TKManish/lsm-raft-kv/engine"
	"github.com/dgraph-io/badger/v4"
	bolt "go.etcd.io/bbolt"
)

type store interface {
	Put(key, value []byte) error
	Get(key []byte) (bool, error)
	Load(count int, value []byte) error
	Close() error
}

func openStore(name, dir string, sync bool) (store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	switch name {
	case "ours":
		return openOurs(dir, sync)
	case "bbolt":
		return openBolt(dir, sync, false)
	case "bbolt-batch":
		return openBolt(dir, sync, true)
	case "badger":
		return openBadger(dir, sync)
	}
	return nil, fmt.Errorf("unknown store %q", name)
}

func keyFor(number int) []byte {
	return fmt.Appendf(nil, "key-%08d", number)
}

type ours struct {
	db *engine.DB
}

func openOurs(dir string, sync bool) (store, error) {
	db, err := engine.Open(dir, engine.Options{Sync: sync})
	if err != nil {
		return nil, err
	}
	return &ours{db: db}, nil
}

func (s *ours) Put(key, value []byte) error {
	return s.db.Put(key, value)
}

func (s *ours) Get(key []byte) (bool, error) {
	_, found, err := s.db.Get(key)
	return found, err
}

func (s *ours) Load(count int, value []byte) error {
	for number := 0; number < count; number++ {
		if err := s.db.Put(keyFor(number), value); err != nil {
			return err
		}
	}
	if err := s.db.Flush(); err != nil {
		return err
	}
	return s.db.Compact()
}

func (s *ours) Close() error {
	return s.db.Close()
}

var boltBucket = []byte("data")

type boltStore struct {
	db    *bolt.DB
	batch bool
}

func openBolt(dir string, sync, batch bool) (store, error) {
	db, err := bolt.Open(filepath.Join(dir, "bolt.db"), 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	db.NoSync = !sync
	if batch {
		db.MaxBatchDelay = time.Millisecond
	}
	err = db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(boltBucket)
		return err
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &boltStore{db: db, batch: batch}, nil
}

func (s *boltStore) Put(key, value []byte) error {
	write := func(tx *bolt.Tx) error {
		return tx.Bucket(boltBucket).Put(key, value)
	}
	if s.batch {
		return s.db.Batch(write)
	}
	return s.db.Update(write)
}

func (s *boltStore) Get(key []byte) (bool, error) {
	found := false
	err := s.db.View(func(tx *bolt.Tx) error {
		found = tx.Bucket(boltBucket).Get(key) != nil
		return nil
	})
	return found, err
}

func (s *boltStore) Load(count int, value []byte) error {
	const perTransaction = 1000
	for start := 0; start < count; start += perTransaction {
		end := start + perTransaction
		if end > count {
			end = count
		}
		err := s.db.Update(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(boltBucket)
			for number := start; number < end; number++ {
				if err := bucket.Put(keyFor(number), value); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *boltStore) Close() error {
	return s.db.Close()
}

type badgerStore struct {
	db *badger.DB
}

func openBadger(dir string, sync bool) (store, error) {
	options := badger.DefaultOptions(dir).
		WithSyncWrites(sync).
		WithLogger(nil).
		WithMemTableSize(16 << 20).
		WithValueLogFileSize(64 << 20).
		WithBlockCacheSize(64 << 20)
	db, err := badger.Open(options)
	if err != nil {
		return nil, err
	}
	return &badgerStore{db: db}, nil
}

func (s *badgerStore) Put(key, value []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, value)
	})
}

func (s *badgerStore) Get(key []byte) (bool, error) {
	found := false
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err == badger.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := item.ValueCopy(nil); err != nil {
			return err
		}
		found = true
		return nil
	})
	return found, err
}

func (s *badgerStore) Load(count int, value []byte) error {
	batch := s.db.NewWriteBatch()
	defer batch.Cancel()
	for number := 0; number < count; number++ {
		if err := batch.Set(keyFor(number), value); err != nil {
			return err
		}
	}
	return batch.Flush()
}

func (s *badgerStore) Close() error {
	return s.db.Close()
}
