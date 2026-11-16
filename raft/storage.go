package raft

import (
	"encoding/binary"
	"errors"

	"github.com/TKManish/lsm-raft-kv/wal"
)

var ErrBadStorage = errors.New("raft: storage is inconsistent")

const (
	stateKey    byte = 's'
	entryKey    byte = 'e'
	noopFlag    byte = 1
	stateLength      = 16
)

type PersistentState struct {
	Term     uint64
	VotedFor int
	Log      []Entry
}

type Storage struct {
	log        *wal.Log
	durable    bool
	beforeSync func()
}

func OpenStorage(path string, syncEveryWrite bool) (*Storage, PersistentState, error) {
	state := PersistentState{VotedFor: -1, Log: []Entry{{}}}
	var replayErr error
	log, err := wal.Open(path, false, func(record wal.Record) {
		if replayErr == nil {
			replayErr = applyRecord(&state, record)
		}
	})
	if err != nil {
		return nil, PersistentState{}, err
	}
	if replayErr != nil {
		log.Close()
		return nil, PersistentState{}, replayErr
	}
	return &Storage{log: log, durable: syncEveryWrite}, state, nil
}

func applyRecord(state *PersistentState, record wal.Record) error {
	switch {
	case record.Op == wal.OpPut && len(record.Key) == 1 && record.Key[0] == stateKey:
		if len(record.Value) != stateLength {
			return ErrBadStorage
		}
		state.Term = binary.BigEndian.Uint64(record.Value[0:8])
		state.VotedFor = int(int64(binary.BigEndian.Uint64(record.Value[8:16])))
	case record.Op == wal.OpPut && len(record.Key) == 9 && record.Key[0] == entryKey:
		index := binary.BigEndian.Uint64(record.Key[1:9])
		if index == 0 || index > uint64(len(state.Log)) {
			return ErrBadStorage
		}
		if len(record.Value) < 9 {
			return ErrBadStorage
		}
		entry := Entry{
			Term:    binary.BigEndian.Uint64(record.Value[0:8]),
			Noop:    record.Value[8] == noopFlag,
			Command: append([]byte(nil), record.Value[9:]...),
		}
		state.Log = append(state.Log[:index], entry)
	case record.Op == wal.OpDelete && len(record.Key) == 8:
		index := binary.BigEndian.Uint64(record.Key)
		if index == 0 || index > uint64(len(state.Log)) {
			return ErrBadStorage
		}
		state.Log = state.Log[:index]
	default:
		return ErrBadStorage
	}
	return nil
}

func (s *Storage) SaveState(term uint64, votedFor int) error {
	value := make([]byte, stateLength)
	binary.BigEndian.PutUint64(value[0:8], term)
	binary.BigEndian.PutUint64(value[8:16], uint64(int64(votedFor)))
	if err := s.log.Append(wal.Record{Op: wal.OpPut, Key: []byte{stateKey}, Value: value}); err != nil {
		return err
	}
	return s.Sync()
}

func (s *Storage) Truncate(from uint64) error {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, from)
	return s.log.Append(wal.Record{Op: wal.OpDelete, Key: key})
}

func (s *Storage) AppendEntries(first uint64, entries []Entry) error {
	for offset, entry := range entries {
		key := make([]byte, 9)
		key[0] = entryKey
		binary.BigEndian.PutUint64(key[1:9], first+uint64(offset))
		value := make([]byte, 9+len(entry.Command))
		binary.BigEndian.PutUint64(value[0:8], entry.Term)
		if entry.Noop {
			value[8] = noopFlag
		}
		copy(value[9:], entry.Command)
		if err := s.log.Append(wal.Record{Op: wal.OpPut, Key: key, Value: value}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Storage) Durable() bool {
	return s.durable
}

func (s *Storage) Sync() error {
	if !s.durable {
		return nil
	}
	if s.beforeSync != nil {
		s.beforeSync()
	}
	return s.log.Sync()
}

func (s *Storage) Close() error {
	return s.log.Close()
}
