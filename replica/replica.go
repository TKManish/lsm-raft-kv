package replica

import (
	"encoding/binary"
	"errors"
	"path/filepath"
	"sync"
	"time"

	"github.com/TKManish/lsm-raft-kv/engine"
	"github.com/TKManish/lsm-raft-kv/raft"
)

var (
	appliedKey   = []byte("\x00applied")
	clientPrefix = []byte("\x00c")
)

type Options struct {
	Engine          engine.Options
	SyncRaft        bool
	ProposalTimeout time.Duration
}

type outcome struct {
	result Result
	err    error
}

type waiter struct {
	term uint64
	done chan outcome
}

type readWaiter struct {
	index uint64
	done  chan struct{}
}

type Replica struct {
	id      int
	node    *raft.Node
	db      *engine.DB
	applyIn chan raft.ApplyMessage
	timeout time.Duration

	applied uint64

	mu      sync.Mutex
	waiters map[uint64]*waiter
	readers []readWaiter
	closed  bool
	failure error

	quit     chan struct{}
	quitOnce sync.Once
	finished sync.WaitGroup
}

func Open(id, size int, dir string, transport raft.Transport, config raft.Config, options Options) (*Replica, error) {
	db, err := engine.Open(filepath.Join(dir, "data"), options.Engine)
	if err != nil {
		return nil, err
	}
	storage, state, err := raft.OpenStorage(filepath.Join(dir, "raft.wal"), options.SyncRaft)
	if err != nil {
		db.Close()
		return nil, err
	}
	if options.ProposalTimeout <= 0 {
		options.ProposalTimeout = 2 * time.Second
	}
	applyIn := make(chan raft.ApplyMessage, 256)
	r := &Replica{
		id:      id,
		node:    raft.NewNode(id, size, storage, state, transport, config, applyIn),
		db:      db,
		applyIn: applyIn,
		timeout: options.ProposalTimeout,
		waiters: map[uint64]*waiter{},
		quit:    make(chan struct{}),
	}
	value, found, err := db.Get(appliedKey)
	if err != nil {
		r.node.Stop()
		db.Close()
		return nil, err
	}
	if found {
		r.applied = binary.BigEndian.Uint64(value)
	}
	return r, nil
}

func (r *Replica) Node() *raft.Node {
	return r.node
}

func (r *Replica) Applied() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied
}

func (r *Replica) Failure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failure
}

func (r *Replica) Start() {
	r.node.Start()
	r.finished.Add(1)
	go r.applyLoop()
}

func (r *Replica) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()
	r.quitOnce.Do(func() { close(r.quit) })
	r.finished.Wait()
	r.node.Stop()
	return r.db.Close()
}

func (r *Replica) fail(err error) {
	r.mu.Lock()
	if r.failure == nil {
		r.failure = err
	}
	r.mu.Unlock()
	r.quitOnce.Do(func() { close(r.quit) })
}

func (r *Replica) Execute(command Command) (Result, error) {
	if !validKey(command.Key) {
		return Result{}, ErrBadKey
	}
	if command.Kind == KindGet {
		return r.read(command.Key)
	}
	encoded := command.encode()
	pending := &waiter{done: make(chan outcome, 1)}

	r.mu.Lock()
	if r.closed || r.failure != nil {
		r.mu.Unlock()
		return Result{}, ErrClosed
	}
	index, term, accepted := r.node.Propose(encoded)
	if !accepted {
		r.mu.Unlock()
		return Result{}, ErrNotLeader
	}
	pending.term = term
	if replaced, exists := r.waiters[index]; exists {
		replaced.done <- outcome{err: ErrNotLeader}
	}
	r.waiters[index] = pending
	r.mu.Unlock()

	timer := time.NewTimer(r.timeout)
	defer timer.Stop()
	select {
	case answer := <-pending.done:
		return answer.result, answer.err
	case <-timer.C:
		r.mu.Lock()
		if r.waiters[index] == pending {
			delete(r.waiters, index)
		}
		r.mu.Unlock()
		return Result{}, ErrTimeout
	case <-r.quit:
		return Result{}, ErrClosed
	}
}

func (r *Replica) read(key []byte) (Result, error) {
	r.mu.Lock()
	if r.closed || r.failure != nil {
		r.mu.Unlock()
		return Result{}, ErrClosed
	}
	r.mu.Unlock()

	index, err := r.node.ReadIndex(r.timeout)
	switch {
	case err == nil:
	case errors.Is(err, raft.ErrNotLeader):
		return Result{}, ErrNotLeader
	case errors.Is(err, raft.ErrReadTimeout):
		return Result{}, ErrTimeout
	default:
		return Result{}, ErrClosed
	}
	if err := r.waitApplied(index); err != nil {
		return Result{}, err
	}
	value, found, err := r.db.Get(key)
	if err != nil {
		return Result{}, err
	}
	return Result{Value: append([]byte(nil), value...), Found: found}, nil
}

func (r *Replica) waitApplied(index uint64) error {
	r.mu.Lock()
	if r.applied >= index {
		r.mu.Unlock()
		return nil
	}
	waiting := readWaiter{index: index, done: make(chan struct{})}
	r.readers = append(r.readers, waiting)
	r.mu.Unlock()

	timer := time.NewTimer(r.timeout)
	defer timer.Stop()
	select {
	case <-waiting.done:
		return nil
	case <-timer.C:
	case <-r.quit:
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for position, other := range r.readers {
		if other.done == waiting.done {
			r.readers = append(r.readers[:position], r.readers[position+1:]...)
			break
		}
	}
	select {
	case <-waiting.done:
		return nil
	default:
	}
	select {
	case <-r.quit:
		return ErrClosed
	default:
		return ErrTimeout
	}
}

const maxApplyBatch = 128

type appliedItem struct {
	index  uint64
	term   uint64
	result Result
}

func (r *Replica) applyLoop() {
	defer r.finished.Done()
	for {
		select {
		case <-r.quit:
			return
		case message := <-r.applyIn:
			batch := []raft.ApplyMessage{message}
		gather:
			for len(batch) < maxApplyBatch {
				select {
				case next := <-r.applyIn:
					batch = append(batch, next)
				default:
					break gather
				}
			}
			if !r.applyBatch(batch) {
				return
			}
		}
	}
}

func (r *Replica) applyBatch(batch []raft.ApplyMessage) bool {
	r.mu.Lock()
	applied := r.applied
	r.mu.Unlock()

	var done []appliedItem
	for _, message := range batch {
		if message.Index <= applied {
			continue
		}
		var result Result
		var changes []engine.Mutation
		if !message.Noop {
			command, err := decodeCommand(message.Command)
			if err != nil {
				r.fail(err)
				return false
			}
			result, changes, err = r.plan(command)
			if err != nil {
				r.fail(err)
				return false
			}
		}
		index := make([]byte, 8)
		binary.BigEndian.PutUint64(index, message.Index)
		changes = append(changes, engine.Mutation{Key: appliedKey, Value: index})
		if err := r.db.WriteUnsynced(changes); err != nil {
			r.fail(err)
			return false
		}
		applied = message.Index
		done = append(done, appliedItem{index: message.Index, term: message.Term, result: result})
	}
	if len(done) == 0 {
		return true
	}
	if err := r.db.SyncLog(); err != nil {
		r.fail(err)
		return false
	}

	r.mu.Lock()
	r.applied = applied
	remaining := r.readers[:0]
	for _, waiting := range r.readers {
		if waiting.index <= applied {
			close(waiting.done)
		} else {
			remaining = append(remaining, waiting)
		}
	}
	r.readers = remaining
	var replies []func()
	for _, item := range done {
		pending := r.waiters[item.index]
		delete(r.waiters, item.index)
		if pending == nil {
			continue
		}
		item := item
		if pending.term == item.term {
			replies = append(replies, func() { pending.done <- outcome{result: item.result} })
		} else {
			replies = append(replies, func() { pending.done <- outcome{err: ErrNotLeader} })
		}
	}
	r.mu.Unlock()
	for _, reply := range replies {
		reply()
	}
	return true
}

func clientKey(client uint64) []byte {
	key := make([]byte, len(clientPrefix)+8)
	copy(key, clientPrefix)
	binary.BigEndian.PutUint64(key[len(clientPrefix):], client)
	return key
}

func encodeRecord(sequence uint64, result Result) []byte {
	out := make([]byte, 9, 9+len(result.Value))
	binary.BigEndian.PutUint64(out[0:8], sequence)
	if result.Found {
		out[8] = 1
	}
	return append(out, result.Value...)
}

func (r *Replica) loadRecord(client uint64) (uint64, Result, bool, error) {
	data, found, err := r.db.Get(clientKey(client))
	if err != nil || !found {
		return 0, Result{}, false, err
	}
	if len(data) < 9 {
		return 0, Result{}, false, ErrCorrupt
	}
	result := Result{Found: data[8] == 1, Value: append([]byte(nil), data[9:]...)}
	return binary.BigEndian.Uint64(data[0:8]), result, true, nil
}

func (r *Replica) plan(command Command) (Result, []engine.Mutation, error) {
	lastSequence, lastResult, seen, err := r.loadRecord(command.Client)
	if err != nil {
		return Result{}, nil, err
	}
	if seen && command.Sequence <= lastSequence {
		if command.Sequence == lastSequence {
			return lastResult, nil, nil
		}
		return Result{}, nil, nil
	}

	var result Result
	var changes []engine.Mutation
	switch command.Kind {
	case KindGet:
		value, found, err := r.db.Get(command.Key)
		if err != nil {
			return Result{}, nil, err
		}
		result = Result{Value: append([]byte(nil), value...), Found: found}
	case KindPut:
		changes = append(changes, engine.Mutation{Key: command.Key, Value: command.Value})
	case KindDelete:
		changes = append(changes, engine.Mutation{Key: command.Key, Delete: true})
	case KindAppend:
		existing, _, err := r.db.Get(command.Key)
		if err != nil {
			return Result{}, nil, err
		}
		joined := make([]byte, 0, len(existing)+len(command.Value))
		joined = append(joined, existing...)
		joined = append(joined, command.Value...)
		changes = append(changes, engine.Mutation{Key: command.Key, Value: joined})
	}
	changes = append(changes, engine.Mutation{Key: clientKey(command.Client), Value: encodeRecord(command.Sequence, result)})
	return result, changes, nil
}
