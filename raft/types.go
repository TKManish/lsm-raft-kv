package raft

import (
	"errors"
	"time"
)

var ErrStopped = errors.New("raft: node stopped")

type Entry struct {
	Term    uint64
	Command []byte
	Noop    bool
}

type ApplyMessage struct {
	Index   uint64
	Term    uint64
	Command []byte
	Noop    bool
}

type VoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type VoteReply struct {
	Term    uint64
	Granted bool
}

type AppendArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

type AppendReply struct {
	Term          uint64
	Success       bool
	ConflictIndex uint64
	ConflictTerm  uint64
}

type Transport interface {
	RequestVote(to int, args VoteArgs) (VoteReply, error)
	AppendEntries(to int, args AppendArgs) (AppendReply, error)
}

type Config struct {
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	MaxBatch           int
	Seed               int64
}

func DefaultConfig() Config {
	return Config{
		HeartbeatInterval:  50 * time.Millisecond,
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 600 * time.Millisecond,
		MaxBatch:           256,
		Seed:               1,
	}
}

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	}
	return "leader"
}

type Status struct {
	ID          int
	Term        uint64
	Role        Role
	Leader      int
	LastIndex   uint64
	CommitIndex uint64
	Applied     uint64
}
