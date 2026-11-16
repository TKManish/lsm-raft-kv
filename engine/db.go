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

	"github.com/TKManish/lsm-raft-kv/merge"
	"github.com/TKManish/lsm-raft-kv/skiplist"
	"github.com/TKManish/lsm-raft-kv/sstable"
	"github.com/TKManish/lsm-raft-kv/wal"
)

const (
	defaultMemtableSize      = 4 << 20
	defaultCompactionTrigger = 4
	similarSizeFactor        = 2
)

var ErrClosed = errors.New("engine: database is closed")

type Options struct {
	Sync              bool
	MemtableSize      int64
	CompactionTrigger int
	Table             sstable.Options
}

func DefaultOptions() Options {
	return Options{
		Sync:              true,
		MemtableSize:      defaultMemtableSize,
		CompactionTrigger: defaultCompactionTrigger,
		Table:             sstable.DefaultOptions(),
	}
}

type Stats struct {
	Flushes         int
	Stalls          int
	Tables          int
	Compactions     int
	FlushBytes      int64
	CompactionBytes int64
	Groups          int
	GroupedWrites   int
}

type table struct {
	number uint64
	size   int64
	reader *sstable.Reader
}

type view struct {
	active    *skiplist.List
	immutable *skiplist.List
	tables    []*table
}

type DB struct {
	dir     string
	options Options
	dropped int64

	mu              sync.Mutex
	changed         *sync.Cond
	activeLog       *wal.Log
	activeNumber    uint64
	frozenLog       *wal.Log
	frozenNumber    uint64
	nextNumber      uint64
	closed          bool
	background      error
	compactWanted   bool
	flushes         int
	stalls          int
	compactions     int
	flushBytes      int64
	compactionBytes int64

	compactMu      sync.Mutex
	compactionStep func()

	queueMu       sync.Mutex
	queueWake     *sync.Cond
	queue         []*pendingWrite
	groups        int
	groupedWrites int
	groupStep     func()

	current       atomic.Pointer[view]
	flusherDone   chan struct{}
	compactorDone chan struct{}
}

func Open(dir string, options Options) (*DB, error) {
	if options.MemtableSize <= 0 {
		options.MemtableSize = defaultMemtableSize
	}
	if options.CompactionTrigger == 0 {
		options.CompactionTrigger = defaultCompactionTrigger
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

	var tables []*table
	for index := len(tableNumbers) - 1; index >= 0; index-- {
		reader, err := sstable.Open(tablePath(dir, tableNumbers[index]))
		if err != nil {
			closeTables(tables)
			return nil, err
		}
		tables = append(tables, &table{number: tableNumbers[index], size: reader.Size(), reader: reader})
	}

	activeNumber := highest + 1
	activeLog, err := wal.Open(logPath(dir, activeNumber), options.Sync, func(wal.Record) {})
	if err != nil {
		closeTables(tables)
		return nil, err
	}

	db := &DB{
		dir:           dir,
		options:       options,
		dropped:       dropped,
		activeLog:     activeLog,
		activeNumber:  activeNumber,
		nextNumber:    activeNumber + 1,
		compactWanted: options.CompactionTrigger > 0,
		flusherDone:   make(chan struct{}),
		compactorDone: make(chan struct{}),
	}
	db.changed = sync.NewCond(&db.mu)
	db.queueWake = sync.NewCond(&db.queueMu)
	db.current.Store(&view{active: skiplist.New(), tables: tables})
	go db.flushLoop()
	go db.compactLoop()
	return db, nil
}

func (db *DB) Put(key, value []byte) error {
	if db.options.Sync {
		return db.commit([]Mutation{{Key: key, Value: value}})
	}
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
	if db.options.Sync {
		return db.commit([]Mutation{{Key: key, Delete: true}})
	}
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

type Mutation struct {
	Key    []byte
	Value  []byte
	Delete bool
}

func (db *DB) Write(mutations []Mutation) error {
	if db.options.Sync && len(mutations) > 0 {
		return db.commit(mutations)
	}
	return db.write(mutations, false)
}

func (db *DB) WriteUnsynced(mutations []Mutation) error {
	return db.write(mutations, true)
}

func (db *DB) SyncLog() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if !db.options.Sync {
		return nil
	}
	return db.activeLog.Sync()
}

func (db *DB) write(mutations []Mutation, deferSync bool) error {
	if len(mutations) == 0 {
		return nil
	}
	records := make([]wal.Record, len(mutations))
	for index, mutation := range mutations {
		if mutation.Delete {
			records[index] = wal.Record{Op: wal.OpDelete, Key: mutation.Key}
		} else {
			records[index] = wal.Record{Op: wal.OpPut, Key: mutation.Key, Value: mutation.Value}
		}
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.makeRoom(); err != nil {
		return err
	}
	if deferSync {
		err := db.activeLog.AppendBatchUnsynced(records)
		if err != nil {
			return err
		}
	} else if err := db.activeLog.AppendBatch(records); err != nil {
		return err
	}
	active := db.current.Load().active
	for _, mutation := range mutations {
		if mutation.Delete {
			active.Delete(mutation.Key)
		} else {
			active.Put(mutation.Key, mutation.Value)
		}
	}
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
		entry, found, err := table.reader.Get(key)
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

func (db *DB) Compact() error {
	for {
		compacted, err := db.compactOnce()
		if err != nil {
			return err
		}
		if !compacted {
			return nil
		}
	}
}

func (db *DB) Stats() Stats {
	db.queueMu.Lock()
	groups, groupedWrites := db.groups, db.groupedWrites
	db.queueMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	return Stats{
		Flushes:         db.flushes,
		Stalls:          db.stalls,
		Tables:          len(db.current.Load().tables),
		Compactions:     db.compactions,
		FlushBytes:      db.flushBytes,
		CompactionBytes: db.compactionBytes,
		Groups:          groups,
		GroupedWrites:   groupedWrites,
	}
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
	<-db.compactorDone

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
	if db.options.Sync {
		if err := db.activeLog.Sync(); err != nil {
			log.Close()
			return err
		}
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

		flushed, err := db.buildTable(number, frozen)

		db.mu.Lock()
		if err != nil {
			db.background = err
			db.changed.Broadcast()
			db.mu.Unlock()
			return
		}
		snapshot := db.current.Load()
		tables := append([]*table{flushed}, snapshot.tables...)
		db.current.Store(&view{active: snapshot.active, tables: tables})
		frozenLog := db.frozenLog
		db.frozenLog = nil
		db.flushes++
		db.flushBytes += flushed.size
		if db.options.CompactionTrigger > 0 {
			db.compactWanted = true
		}
		db.changed.Broadcast()
		db.mu.Unlock()

		frozenLog.Close()
		os.Remove(logPath(db.dir, number))
	}
}

func (db *DB) compactLoop() {
	defer close(db.compactorDone)
	for {
		db.mu.Lock()
		for !db.compactWanted && !db.closed {
			db.changed.Wait()
		}
		if db.closed {
			db.mu.Unlock()
			return
		}
		db.compactWanted = false
		db.mu.Unlock()

		for {
			compacted, err := db.compactOnce()
			if err != nil {
				db.mu.Lock()
				db.background = err
				db.changed.Broadcast()
				db.mu.Unlock()
				return
			}
			if !compacted || db.isClosed() {
				break
			}
		}
	}
}

func (db *DB) isClosed() bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.closed
}

func (db *DB) compactOnce() (bool, error) {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	trigger := db.options.CompactionTrigger
	if trigger <= 0 {
		trigger = defaultCompactionTrigger
	}

	db.mu.Lock()
	snapshot := db.current.Load()
	start, end, found := pickRun(snapshot.tables, trigger)
	if !found {
		db.mu.Unlock()
		return false, nil
	}
	inputs := append([]*table(nil), snapshot.tables[start:end]...)
	dropTombstones := end == len(snapshot.tables)
	db.mu.Unlock()

	merged, err := db.mergeTables(inputs, dropTombstones)
	if err != nil {
		return false, err
	}

	db.mu.Lock()
	snapshot = db.current.Load()
	position := -1
	for index, candidate := range snapshot.tables {
		if candidate == inputs[0] {
			position = index
			break
		}
	}
	if position < 0 {
		db.mu.Unlock()
		return false, errors.New("engine: compaction inputs vanished from the table list")
	}
	tables := make([]*table, 0, len(snapshot.tables)-len(inputs)+1)
	tables = append(tables, snapshot.tables[:position]...)
	tables = append(tables, merged)
	tables = append(tables, snapshot.tables[position+len(inputs):]...)
	db.current.Store(&view{active: snapshot.active, immutable: snapshot.immutable, tables: tables})
	db.compactions++
	db.compactionBytes += merged.size
	db.changed.Broadcast()
	db.mu.Unlock()

	for index := len(inputs) - 2; index >= 0; index-- {
		if err := os.Remove(tablePath(db.dir, inputs[index].number)); err != nil {
			return false, err
		}
		db.step()
	}
	return true, nil
}

func (db *DB) mergeTables(inputs []*table, dropTombstones bool) (*table, error) {
	oldest := inputs[len(inputs)-1]
	path := tablePath(db.dir, oldest.number)

	expected := 0
	sources := make([]merge.Source, len(inputs))
	for index, input := range inputs {
		expected += int(input.reader.Count())
		iterator := input.reader.NewIterator()
		iterator.First()
		sources[index] = iterator
	}
	merged := merge.New(sources, dropTombstones)

	writer, err := sstable.NewWriter(path, expected, db.options.Table)
	if err != nil {
		return nil, err
	}
	for ; merged.Valid(); merged.Next() {
		if err := writer.Add(merged.Entry()); err != nil {
			writer.Abort()
			return nil, err
		}
	}
	if err := merged.Err(); err != nil {
		writer.Abort()
		return nil, err
	}
	if err := writer.Finish(); err != nil {
		return nil, err
	}
	reader, err := sstable.Open(path)
	if err != nil {
		return nil, err
	}
	db.step()
	return &table{number: oldest.number, size: reader.Size(), reader: reader}, nil
}

func (db *DB) step() {
	if db.compactionStep != nil {
		db.compactionStep()
	}
}

func pickRun(tables []*table, trigger int) (int, int, bool) {
	if trigger < 2 {
		return 0, 0, false
	}
	for start := 0; start+trigger <= len(tables); start++ {
		smallest := tables[start].size
		largest := tables[start].size
		for _, candidate := range tables[start : start+trigger] {
			if candidate.size < smallest {
				smallest = candidate.size
			}
			if candidate.size > largest {
				largest = candidate.size
			}
		}
		if largest <= similarSizeFactor*smallest {
			return start, start + trigger, true
		}
	}
	return 0, 0, false
}

func (db *DB) buildTable(number uint64, list *skiplist.List) (*table, error) {
	path := tablePath(db.dir, number)
	if err := writeTable(path, list, db.options.Table); err != nil {
		return nil, err
	}
	reader, err := sstable.Open(path)
	if err != nil {
		return nil, err
	}
	return &table{number: number, size: reader.Size(), reader: reader}, nil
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

func closeTables(tables []*table) {
	for _, candidate := range tables {
		candidate.reader.Close()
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
