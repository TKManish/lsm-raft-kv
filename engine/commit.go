package engine

import "github.com/TKManish/lsm-raft-kv/wal"

const maxGroupSize = 256

type pendingWrite struct {
	mutations []Mutation
	err       error
	done      bool
}

func (db *DB) commit(mutations []Mutation) error {
	mine := &pendingWrite{mutations: mutations}

	db.queueMu.Lock()
	db.queue = append(db.queue, mine)
	for !mine.done && db.queue[0] != mine {
		db.queueWake.Wait()
	}
	if mine.done {
		db.queueMu.Unlock()
		return mine.err
	}
	size := len(db.queue)
	if size > maxGroupSize {
		size = maxGroupSize
	}
	group := append([]*pendingWrite(nil), db.queue[:size]...)
	db.queueMu.Unlock()

	db.writeGroup(group)

	db.queueMu.Lock()
	db.queue = db.queue[size:]
	db.groups++
	db.groupedWrites += size
	for _, member := range group {
		member.done = true
	}
	db.queueWake.Broadcast()
	db.queueMu.Unlock()
	return mine.err
}

func (db *DB) writeGroup(group []*pendingWrite) {
	db.mu.Lock()
	defer db.mu.Unlock()

	if err := db.makeRoom(); err != nil {
		for _, member := range group {
			member.err = err
		}
		return
	}

	var written []*pendingWrite
	for _, member := range group {
		records := make([]wal.Record, len(member.mutations))
		for index, mutation := range member.mutations {
			if mutation.Delete {
				records[index] = wal.Record{Op: wal.OpDelete, Key: mutation.Key}
			} else {
				records[index] = wal.Record{Op: wal.OpPut, Key: mutation.Key, Value: mutation.Value}
			}
		}
		if err := db.activeLog.AppendBatchUnsynced(records); err != nil {
			member.err = err
			continue
		}
		written = append(written, member)
	}
	if len(written) == 0 {
		return
	}

	if db.groupStep != nil {
		db.groupStep()
	}
	if err := db.activeLog.Sync(); err != nil {
		for _, member := range written {
			member.err = err
		}
		return
	}

	active := db.current.Load().active
	for _, member := range written {
		for _, mutation := range member.mutations {
			if mutation.Delete {
				active.Delete(mutation.Key)
			} else {
				active.Put(mutation.Key, mutation.Value)
			}
		}
	}
}
