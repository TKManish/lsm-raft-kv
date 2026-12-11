package raft

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

var (
	ErrNotLeader   = errors.New("raft: not the leader")
	ErrReadTimeout = errors.New("raft: leadership could not be confirmed in time")
)

type readRequest struct {
	seq  uint64
	term uint64
	done chan readResult
}

type readResult struct {
	index uint64
	err   error
}

type Node struct {
	id        int
	size      int
	config    Config
	transport Transport
	storage   *Storage
	applyOut  chan<- ApplyMessage

	mu          sync.Mutex
	applyReady  *sync.Cond
	role        Role
	leader      int
	term        uint64
	votedFor    int
	log         []Entry
	commitIndex uint64
	lastApplied uint64
	nextIndex   []uint64
	matchIndex  []uint64
	inflight    []bool
	syncedIndex uint64
	termStart   uint64
	readSeq     uint64
	ackSeq      []uint64
	reads       []*readRequest
	syncKick    chan struct{}
	votes       int
	deadline    time.Time
	random      *rand.Rand
	dead        bool
	closed      bool
	failure     error
	stopped     chan struct{}
	background  sync.WaitGroup
}

func NewNode(id, size int, storage *Storage, state PersistentState, transport Transport, config Config, applyOut chan<- ApplyMessage) *Node {
	node := &Node{
		id:         id,
		size:       size,
		config:     config,
		transport:  transport,
		storage:    storage,
		applyOut:   applyOut,
		role:       Follower,
		leader:     -1,
		term:       state.Term,
		votedFor:   state.VotedFor,
		log:        state.Log,
		nextIndex:  make([]uint64, size),
		matchIndex: make([]uint64, size),
		inflight:   make([]bool, size),
		ackSeq:     make([]uint64, size),
		random:     rand.New(rand.NewSource(config.Seed + int64(id)*7919)),
		stopped:    make(chan struct{}),
		syncKick:   make(chan struct{}, 1),
	}
	node.syncedIndex = uint64(len(state.Log) - 1)
	node.applyReady = sync.NewCond(&node.mu)
	node.resetDeadline()
	return node
}

func (n *Node) Start() {
	n.background.Add(3)
	go n.tickLoop()
	go n.applyLoop()
	go n.syncLoop()
}

func (n *Node) Stop() {
	n.mu.Lock()
	if !n.dead {
		n.dead = true
		close(n.stopped)
		n.applyReady.Broadcast()
	}
	n.mu.Unlock()
	n.background.Wait()
	n.mu.Lock()
	if !n.closed {
		n.closed = true
		n.storage.Close()
	}
	n.mu.Unlock()
}

func (n *Node) Failure() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.failure
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:          n.id,
		Term:        n.term,
		Role:        n.role,
		Leader:      n.leader,
		LastIndex:   n.lastIndex(),
		CommitIndex: n.commitIndex,
		Applied:     n.lastApplied,
	}
}

func (n *Node) Propose(command []byte) (uint64, uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.dead || n.role != Leader {
		return 0, 0, false
	}
	index := n.appendLocal(Entry{Term: n.term, Command: append([]byte(nil), command...)})
	if n.dead {
		return 0, 0, false
	}
	n.broadcast()
	return index, n.term, true
}

func (n *Node) ReadIndex(timeout time.Duration) (uint64, error) {
	n.mu.Lock()
	if n.dead {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	n.readSeq++
	request := &readRequest{seq: n.readSeq, term: n.term, done: make(chan readResult, 1)}
	n.reads = append(n.reads, request)
	n.resolveReads()
	n.broadcast()
	n.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-request.done:
		return result.index, result.err
	case <-n.stopped:
		return 0, ErrStopped
	case <-timer.C:
		n.mu.Lock()
		for position, pending := range n.reads {
			if pending == request {
				n.reads = append(n.reads[:position], n.reads[position+1:]...)
				break
			}
		}
		n.mu.Unlock()
		select {
		case result := <-request.done:
			return result.index, result.err
		default:
			return 0, ErrReadTimeout
		}
	}
}

func (n *Node) resolveReads() {
	if len(n.reads) == 0 {
		return
	}
	if n.role != Leader {
		n.failReads(ErrNotLeader)
		return
	}
	if n.commitIndex < n.termStart {
		return
	}
	kept := n.reads[:0]
	for _, request := range n.reads {
		if request.term != n.term {
			request.done <- readResult{err: ErrNotLeader}
			continue
		}
		acks := 1
		for peer := 0; peer < n.size; peer++ {
			if peer != n.id && n.ackSeq[peer] >= request.seq {
				acks++
			}
		}
		if acks > n.size/2 {
			request.done <- readResult{index: n.commitIndex}
			continue
		}
		kept = append(kept, request)
	}
	n.reads = kept
}

func (n *Node) failReads(err error) {
	for _, request := range n.reads {
		request.done <- readResult{err: err}
	}
	n.reads = nil
}

func (n *Node) lastIndex() uint64 {
	return uint64(len(n.log) - 1)
}

func (n *Node) lastTerm() uint64 {
	return n.log[len(n.log)-1].Term
}

func (n *Node) resetDeadline() {
	span := n.config.ElectionTimeoutMax - n.config.ElectionTimeoutMin
	wait := n.config.ElectionTimeoutMin
	if span > 0 {
		wait += time.Duration(n.random.Int63n(int64(span)))
	}
	n.deadline = time.Now().Add(wait)
}

func (n *Node) fail(err error) {
	if n.dead {
		return
	}
	n.failure = err
	n.dead = true
	close(n.stopped)
	n.applyReady.Broadcast()
}

func (n *Node) saveState() bool {
	if err := n.storage.SaveState(n.term, n.votedFor); err != nil {
		n.fail(err)
		return false
	}
	return true
}

func (n *Node) appendLocal(entry Entry) uint64 {
	index := n.lastIndex() + 1
	if err := n.storage.AppendEntries(index, []Entry{entry}); err != nil {
		n.fail(err)
		return 0
	}
	n.log = append(n.log, entry)
	if !n.storage.Durable() {
		n.syncedIndex = index
		n.matchIndex[n.id] = index
		n.advanceCommit()
		return index
	}
	select {
	case n.syncKick <- struct{}{}:
	default:
	}
	return index
}

func (n *Node) syncLoop() {
	defer n.background.Done()
	for {
		select {
		case <-n.stopped:
			return
		case <-n.syncKick:
		}
		n.mu.Lock()
		if n.dead {
			n.mu.Unlock()
			return
		}
		term := n.term
		target := n.lastIndex()
		leading := n.role == Leader
		n.mu.Unlock()
		if !leading {
			continue
		}

		err := n.storage.Sync()

		n.mu.Lock()
		if err != nil {
			n.fail(err)
			n.mu.Unlock()
			return
		}
		if !n.dead && n.role == Leader && n.term == term {
			if target > n.syncedIndex {
				n.syncedIndex = target
			}
			if target > n.matchIndex[n.id] {
				n.matchIndex[n.id] = target
			}
			n.advanceCommit()
		}
		n.mu.Unlock()
	}
}

func (n *Node) adoptTerm(term uint64) {
	n.term = term
	n.votedFor = -1
	n.role = Follower
	n.leader = -1
	n.failReads(ErrNotLeader)
	n.saveState()
}

func (n *Node) tickLoop() {
	defer n.background.Done()
	ticker := time.NewTicker(n.config.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopped:
			return
		case <-ticker.C:
		}
		n.mu.Lock()
		if n.dead {
			n.mu.Unlock()
			return
		}
		if n.role == Leader {
			n.broadcast()
		} else if time.Now().After(n.deadline) {
			n.startElection()
		}
		n.mu.Unlock()
	}
}

func (n *Node) startElection() {
	n.role = Candidate
	n.leader = -1
	n.term++
	n.votedFor = n.id
	if !n.saveState() {
		return
	}
	n.votes = 1
	n.resetDeadline()
	if n.votes > n.size/2 {
		n.becomeLeader()
		return
	}
	args := VoteArgs{
		Term:         n.term,
		CandidateID:  n.id,
		LastLogIndex: n.lastIndex(),
		LastLogTerm:  n.lastTerm(),
	}
	for peer := 0; peer < n.size; peer++ {
		if peer != n.id {
			go n.askForVote(peer, args)
		}
	}
}

func (n *Node) askForVote(peer int, args VoteArgs) {
	reply, err := n.transport.RequestVote(peer, args)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.dead {
		return
	}
	if reply.Term > n.term {
		n.adoptTerm(reply.Term)
		return
	}
	if n.role != Candidate || n.term != args.Term || !reply.Granted {
		return
	}
	n.votes++
	if n.votes > n.size/2 {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.id
	for peer := 0; peer < n.size; peer++ {
		n.nextIndex[peer] = n.lastIndex() + 1
		n.matchIndex[peer] = 0
		n.ackSeq[peer] = 0
	}
	n.matchIndex[n.id] = n.syncedIndex
	n.termStart = n.appendLocal(Entry{Term: n.term, Noop: true})
	if n.dead {
		return
	}
	n.broadcast()
}

func (n *Node) broadcast() {
	for peer := 0; peer < n.size; peer++ {
		if peer != n.id && !n.inflight[peer] {
			n.inflight[peer] = true
			go n.replicate(peer)
		}
	}
}

func (n *Node) buildAppend(peer int) AppendArgs {
	next := n.nextIndex[peer]
	if next < 1 {
		next = 1
	}
	if next > n.lastIndex()+1 {
		next = n.lastIndex() + 1
	}
	previous := next - 1
	last := n.lastIndex()
	if limit := next + uint64(n.config.MaxBatch) - 1; n.config.MaxBatch > 0 && last > limit {
		last = limit
	}
	entries := make([]Entry, 0, last-previous)
	entries = append(entries, n.log[next:last+1]...)
	return AppendArgs{
		Term:         n.term,
		LeaderID:     n.id,
		PrevLogIndex: previous,
		PrevLogTerm:  n.log[previous].Term,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
}

func (n *Node) replicate(peer int) {
	for {
		n.mu.Lock()
		if n.dead || n.role != Leader {
			n.inflight[peer] = false
			n.mu.Unlock()
			return
		}
		args := n.buildAppend(peer)
		sentSeq := n.readSeq
		n.mu.Unlock()

		reply, err := n.transport.AppendEntries(peer, args)

		n.mu.Lock()
		if n.dead || n.role != Leader || n.term != args.Term || err != nil {
			n.inflight[peer] = false
			n.mu.Unlock()
			return
		}
		if reply.Term > n.term {
			n.adoptTerm(reply.Term)
			n.inflight[peer] = false
			n.mu.Unlock()
			return
		}
		if sentSeq > n.ackSeq[peer] {
			n.ackSeq[peer] = sentSeq
			n.resolveReads()
		}
		if reply.Success {
			matched := args.PrevLogIndex + uint64(len(args.Entries))
			if matched > n.matchIndex[peer] {
				n.matchIndex[peer] = matched
			}
			n.nextIndex[peer] = n.matchIndex[peer] + 1
			n.advanceCommit()
			if n.nextIndex[peer] > n.lastIndex() && !n.readWaitingOn(peer) {
				n.inflight[peer] = false
				n.mu.Unlock()
				return
			}
		} else {
			n.nextIndex[peer] = n.backOff(args, reply)
		}
		n.mu.Unlock()
	}
}

func (n *Node) readWaitingOn(peer int) bool {
	return len(n.reads) > 0 && n.reads[len(n.reads)-1].seq > n.ackSeq[peer]
}

func (n *Node) backOff(args AppendArgs, reply AppendReply) uint64 {
	next := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		for index := n.lastIndex(); index >= 1; index-- {
			if n.log[index].Term == reply.ConflictTerm {
				next = index + 1
				break
			}
			if n.log[index].Term < reply.ConflictTerm {
				break
			}
		}
	}
	if next > args.PrevLogIndex {
		next = args.PrevLogIndex
	}
	if next < 1 {
		next = 1
	}
	return next
}

func (n *Node) advanceCommit() {
	for index := n.lastIndex(); index > n.commitIndex; index-- {
		if n.log[index].Term != n.term {
			break
		}
		copies := 0
		for peer := 0; peer < n.size; peer++ {
			if n.matchIndex[peer] >= index {
				copies++
			}
		}
		if copies > n.size/2 {
			n.commitIndex = index
			n.applyReady.Broadcast()
			n.resolveReads()
			return
		}
	}
}

func (n *Node) applyLoop() {
	defer n.background.Done()
	n.mu.Lock()
	for {
		for !n.dead && n.lastApplied >= n.commitIndex {
			n.applyReady.Wait()
		}
		if n.dead {
			n.mu.Unlock()
			return
		}
		n.lastApplied++
		index := n.lastApplied
		entry := n.log[index]
		n.mu.Unlock()
		message := ApplyMessage{Index: index, Term: entry.Term, Command: entry.Command, Noop: entry.Noop}
		select {
		case n.applyOut <- message:
		case <-n.stopped:
			return
		}
		n.mu.Lock()
	}
}

func (n *Node) HandleVote(args VoteArgs) (VoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.dead {
		return VoteReply{}, ErrStopped
	}
	if args.Term < n.term {
		return VoteReply{Term: n.term}, nil
	}
	if args.Term > n.term {
		n.adoptTerm(args.Term)
		if n.dead {
			return VoteReply{}, ErrStopped
		}
	}
	upToDate := args.LastLogTerm > n.lastTerm() ||
		(args.LastLogTerm == n.lastTerm() && args.LastLogIndex >= n.lastIndex())
	if (n.votedFor == -1 || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		if !n.saveState() {
			return VoteReply{}, ErrStopped
		}
		n.resetDeadline()
		return VoteReply{Term: n.term, Granted: true}, nil
	}
	return VoteReply{Term: n.term}, nil
}

func (n *Node) HandleAppend(args AppendArgs) (AppendReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.dead {
		return AppendReply{}, ErrStopped
	}
	if args.Term < n.term {
		return AppendReply{Term: n.term}, nil
	}
	if args.Term > n.term {
		n.adoptTerm(args.Term)
		if n.dead {
			return AppendReply{}, ErrStopped
		}
	}
	n.role = Follower
	n.leader = args.LeaderID
	n.resetDeadline()

	if args.PrevLogIndex > n.lastIndex() {
		return AppendReply{Term: n.term, ConflictIndex: n.lastIndex() + 1}, nil
	}
	if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := n.log[args.PrevLogIndex].Term
		first := args.PrevLogIndex
		for first > 1 && n.log[first-1].Term == conflictTerm {
			first--
		}
		return AppendReply{Term: n.term, ConflictIndex: first, ConflictTerm: conflictTerm}, nil
	}

	for offset, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + uint64(offset)
		if index <= n.lastIndex() && n.log[index].Term == entry.Term {
			continue
		}
		if !n.replaceFrom(index, args.Entries[offset:]) {
			return AppendReply{}, ErrStopped
		}
		break
	}

	if matched := args.PrevLogIndex + uint64(len(args.Entries)); matched > n.syncedIndex {
		if err := n.storage.Sync(); err != nil {
			n.fail(err)
			return AppendReply{}, ErrStopped
		}
		n.syncedIndex = n.lastIndex()
	}

	if args.LeaderCommit > n.commitIndex {
		limit := args.PrevLogIndex + uint64(len(args.Entries))
		if args.LeaderCommit < limit {
			limit = args.LeaderCommit
		}
		if limit > n.commitIndex {
			n.commitIndex = limit
			n.applyReady.Broadcast()
		}
	}
	return AppendReply{Term: n.term, Success: true}, nil
}

func (n *Node) replaceFrom(index uint64, entries []Entry) bool {
	if index <= n.lastIndex() {
		if err := n.storage.Truncate(index); err != nil {
			n.fail(err)
			return false
		}
	}
	if err := n.storage.AppendEntries(index, entries); err != nil {
		n.fail(err)
		return false
	}
	if err := n.storage.Sync(); err != nil {
		n.fail(err)
		return false
	}
	n.log = append(n.log[:index], entries...)
	n.syncedIndex = n.lastIndex()
	return true
}
