package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/TKManish/lsm-raft-kv/skiplist"
	"github.com/TKManish/lsm-raft-kv/sstable"
	"github.com/TKManish/lsm-raft-kv/wal"
)

const defaultMemtableSize = 4 << 20

var ErrClosed = errors.New("engine: database is closed")

type Options struct {
	Sync         bool
	MemtableSize int64
	Table        sstable.Options
}

func DefaultOptions() Options {
	return Options{Sync: true, MemtableSize: defaultMemtableSize, Table: sstable.DefaultOptions()}
}

type Stats struct {
	Flushes int
	Stalls  int
	Tables  int
}

type view struct {
	active    *skiplist.List
	immutable *skiplist.List
	tables    []*sstable.Reader
}

type DB struct {
	dir     string
	options Options
	dropped int64

	mu           sync.Mutex
	changed      *sync.Cond
	activeLog    *wal.Log
	activeNumber uint64
	frozenLog    *wal.Log
	frozenNumber uint64
	nextNumber   uint64
	closed       bool
	background   error
	flushes      int
	stalls       int

	current     atomic.Pointer[view]
	flusherDone chan struct{}
}

func Open(dir string, options Options) (*DB, error) {
	if options.MemtableSize <= 0 {
		options.MemtableSize = defaultMemtableSize
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	tableNumbers, logNumbers, err := scanDirectory(dir)
	if err != nil {
		return nil, err
	}

	var highest uint64
	if len(tableNumbers) > 0 {
		highest = tableNumbers[len(tableNumbers)-1]
	}
	newestTable := highest
	var liveLogs []uint64
	for _, number := range logNumbers {
		if number > highest {
			highest = number
		}
		if number <= newestTable {
			if err := os.Remove(logPath(dir, number)); err != nil {
				return nil, err
			}
			continue
		}
		liveLogs = append(liveLogs, number)
	}

	recovered := skiplist.New()
	var dropped int64
	for _, number := range liveLogs {
		log, err := wal.Open(logPath(dir, number), false, func(record wal.Record) {
			applyRecord(recovered, record)
		})
		if err != nil {
			return nil, err
		}
		dropped += log.Dropped()
		if err := log.Close(); err != nil {
			return nil, err
		}
	}
	if len(liveLogs) > 0 {
		last := liveLogs[len(liveLogs)-1]
		if recovered.Count() > 0 {
			if err := writeTable(tablePath(dir, last), recovered, options.Table); err != nil {
				return nil, err
			}
			tableNumbers = append(tableNumbers, last)
		}
		for _, number := range liveLogs {
			if err := os.Remove(logPath(dir, number)); err != nil {
				return nil, err
			}
		}
	}

	var readers []*sstable.Reader
	for index := len(tableNumbers) - 1; index >= 0; index-- {
		reader, err := sstable.Open(tablePath(dir, tableNumbers[index]))
		if err != nil {
			closeTables(readers)
			return nil, err
		}
		readers = append(readers, reader)
	}

	activeNumber := highest + 1
	activeLog, err := wal.Open(logPath(dir, activeNumber), options.Sync, func(wal.Record) {})
	if err != nil {
		closeTables(readers)
		return nil, err
	}

	db := &DB{
		dir:          dir,
		options:      options,
		dropped:      dropped,
		activeLog:    activeLog,
		activeNumber: activeNumber,
		nextNumber:   activeNumber + 1,
		flusherDone:  make(chan struct{}),
	}
	db.changed = sync.NewCond(&db.mu)
	db.current.Store(&view{active: skiplist.New(), tables: readers})
	go db.flushLoop()
	return db, nil
}

func (db *DB) Put(key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.makeRoom(); err != nil {
		return err
	}
	if err := db.activeLog.Append(wal.Record{Op: wal.OpPut, Key: key, Value: value}); err != nil {
		return err
	}
	db.current.Load().active.Put(key, value)
	return nil
}

func (db *DB) Delete(key []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.makeRoom(); err != nil {
		return err
	}
	if err := db.activeLog.Append(wal.Record{Op: wal.OpDelete, Key: key}); err != nil {
		return err
	}
	db.current.Load().active.Delete(key)
	return nil
}

func (db *DB) Get(key []byte) ([]byte, bool, error) {
	snapshot := db.current.Load()
	if entry, found := snapshot.active.Get(key); found {
		return resolve(entry)
	}
	if snapshot.immutable != nil {
		if entry, found := snapshot.immutable.Get(key); found {
			return resolve(entry)
		}
	}
	for _, table := range snapshot.tables {
		entry, found, err := table.Get(key)
		if err != nil {
			return nil, false, err
		}
		if found {
			return resolve(entry)
		}
	}
	return nil, false, nil
}

func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for {
		if db.closed {
			return ErrClosed
		}
		if db.background != nil {
			return db.background
		}
		snapshot := db.current.Load()
		if snapshot.immutable != nil {
			db.changed.Wait()
			continue
		}
		if snapshot.active.Count() == 0 {
			return nil
		}
		if err := db.rotate(snapshot); err != nil {
			return err
		}
		for db.current.Load().immutable != nil && db.background == nil {
			db.changed.Wait()
		}
		return db.background
	}
}

func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	return Stats{Flushes: db.flushes, Stalls: db.stalls, Tables: len(db.current.Load().tables)}
}

func (db *DB) DroppedOnOpen() int64 {
	return db.dropped
}

func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	for db.current.Load().immutable != nil && db.background == nil {
		db.changed.Wait()
	}
	db.closed = true
	db.changed.Broadcast()
	db.mu.Unlock()
	<-db.flusherDone

	db.mu.Lock()
	defer db.mu.Unlock()
	firstErr := db.background
	if err := db.activeLog.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if db.frozenLog != nil {
		db.frozenLog.Close()
	}
	closeTables(db.current.Load().tables)
	return firstErr
}

func (db *DB) makeRoom() error {
	stalled := false
	for {
		if db.closed {
			return ErrClosed
		}
		if db.background != nil {
			return db.background
		}
		snapshot := db.current.Load()
		if snapshot.active.Size() < db.options.MemtableSize {
			return nil
		}
		if snapshot.immutable != nil {
			if !stalled {
				db.stalls++
				stalled = true
			}
			db.changed.Wait()
			continue
		}
		return db.rotate(snapshot)
	}
}

func (db *DB) rotate(snapshot *view) error {
	number := db.nextNumber
	log, err := wal.Open(logPath(db.dir, number), db.options.Sync, func(wal.Record) {})
	if err != nil {
		return err
	}
	db.nextNumber++
	db.frozenLog = db.activeLog
	db.frozenNumber = db.activeNumber
	db.activeLog = log
	db.activeNumber = number
	db.current.Store(&view{
		active:    skiplist.New(),
		immutable: snapshot.active,
		tables:    snapshot.tables,
	})
	db.changed.Broadcast()
	return nil
}

func (db *DB) flushLoop() {
	defer close(db.flusherDone)
	for {
		db.mu.Lock()
		for db.current.Load().immutable == nil && !db.closed {
			db.changed.Wait()
		}
		frozen := db.current.Load().immutable
		if frozen == nil {
			db.mu.Unlock()
			return
		}
		number := db.frozenNumber
		db.mu.Unlock()

		reader, err := db.buildTable(number, frozen)

		db.mu.Lock()
		if err != nil {
			db.background = err
			db.changed.Broadcast()
			db.mu.Unlock()
			return
		}
		snapshot := db.current.Load()
		tables := append([]*sstable.Reader{reader}, snapshot.tables...)
		db.current.Store(&view{active: snapshot.active, tables: tables})
		frozenLog := db.frozenLog
		db.frozenLog = nil
		db.flushes++
		db.changed.Broadcast()
		db.mu.Unlock()

		frozenLog.Close()
		os.Remove(logPath(db.dir, number))
	}
}

func (db *DB) buildTable(number uint64, list *skiplist.List) (*sstable.Reader, error) {
	path := tablePath(db.dir, number)
	if err := writeTable(path, list, db.options.Table); err != nil {
		return nil, err
	}
	return sstable.Open(path)
}

func writeTable(path string, list *skiplist.List, options sstable.Options) error {
	writer, err := sstable.NewWriter(path, int(list.Count()), options)
	if err != nil {
		return err
	}
	iterator := list.NewIterator()
	for iterator.First(); iterator.Valid(); iterator.Next() {
		if err := writer.Add(iterator.Entry()); err != nil {
			writer.Abort()
			return err
		}
	}
	return writer.Finish()
}

func applyRecord(list *skiplist.List, record wal.Record) {
	switch record.Op {
	case wal.OpPut:
		list.Put(record.Key, record.Value)
	case wal.OpDelete:
		list.Delete(record.Key)
	}
}

func resolve(entry skiplist.Entry) ([]byte, bool, error) {
	if entry.Deleted {
		return nil, false, nil
	}
	return entry.Value, true, nil
}

func closeTables(tables []*sstable.Reader) {
	for _, table := range tables {
		table.Close()
	}
}

func tablePath(dir string, number uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", number))
}

func logPath(dir string, number uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.wal", number))
}

func scanDirectory(dir string) ([]uint64, []uint64, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	var tables, logs []uint64
	for _, file := range files {
		name := file.Name()
		switch {
		case strings.HasSuffix(name, ".tmp"):
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return nil, nil, err
			}
		case strings.HasSuffix(name, ".sst"):
			if number, err := strconv.ParseUint(strings.TrimSuffix(name, ".sst"), 10, 64); err == nil {
				tables = append(tables, number)
			}
		case strings.HasSuffix(name, ".wal"):
			if number, err := strconv.ParseUint(strings.TrimSuffix(name, ".wal"), 10, 64); err == nil {
				logs = append(logs, number)
			}
		}
	}
	sort.Slice(tables, func(i, j int) bool { return tables[i] < tables[j] })
	sort.Slice(logs, func(i, j int) bool { return logs[i] < logs[j] })
	return tables, logs, nil
}
