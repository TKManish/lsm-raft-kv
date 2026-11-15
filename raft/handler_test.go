package raft

import (
	"path/filepath"
	"testing"
)

type bareNode struct {
	node *Node
	path string
	t    *testing.T
}

func newBare(t *testing.T) *bareNode {
	t.Helper()
	bare := &bareNode{path: filepath.Join(t.TempDir(), "raft.wal"), t: t}
	bare.open()
	return bare
}

func (b *bareNode) open() {
	b.t.Helper()
	storage, state, err := OpenStorage(b.path, false)
	if err != nil {
		b.t.Fatal(err)
	}
	b.node = NewNode(1, 3, storage, state, nil, DefaultConfig(), make(chan ApplyMessage, 1000))
}

func (b *bareNode) restart() {
	b.t.Helper()
	b.node.storage.Close()
	b.open()
}

func (b *bareNode) vote(term uint64, candidate int, lastIndex, lastTerm uint64) VoteReply {
	b.t.Helper()
	reply, err := b.node.HandleVote(VoteArgs{Term: term, CandidateID: candidate, LastLogIndex: lastIndex, LastLogTerm: lastTerm})
	if err != nil {
		b.t.Fatal(err)
	}
	return reply
}

func (b *bareNode) append(term uint64, previousIndex, previousTerm uint64, commit uint64, entries ...Entry) AppendReply {
	b.t.Helper()
	reply, err := b.node.HandleAppend(AppendArgs{Term: term, LeaderID: 0, PrevLogIndex: previousIndex, PrevLogTerm: previousTerm, Entries: entries, LeaderCommit: commit})
	if err != nil {
		b.t.Fatal(err)
	}
	return reply
}

func entry(term uint64, command string) Entry {
	return Entry{Term: term, Command: []byte(command)}
}

func termsOf(log []Entry) []uint64 {
	terms := make([]uint64, 0, len(log))
	for _, e := range log[1:] {
		terms = append(terms, e.Term)
	}
	return terms
}

func sameTerms(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for index := range a {
		if a[index] != b[index] {
			return false
		}
	}
	return true
}

func TestVoteOncePerTerm(t *testing.T) {
	b := newBare(t)
	if !b.vote(1, 0, 0, 0).Granted {
		t.Fatal("first candidate should get the vote")
	}
	if b.vote(1, 2, 0, 0).Granted {
		t.Fatal("a second candidate in the same term must be refused")
	}
	if !b.vote(1, 0, 0, 0).Granted {
		t.Fatal("the same candidate asking again should still be granted")
	}
	if !b.vote(2, 2, 0, 0).Granted {
		t.Fatal("a higher term clears the old vote")
	}
}

func TestVoteRefusesStaleTerm(t *testing.T) {
	b := newBare(t)
	b.vote(5, 0, 0, 0)
	reply := b.vote(4, 2, 0, 0)
	if reply.Granted || reply.Term != 5 {
		t.Fatalf("got %+v", reply)
	}
}

func TestVoteRefusesCandidateWithOlderLog(t *testing.T) {
	b := newBare(t)
	b.append(2, 0, 0, 0, entry(1, "a"), entry(2, "b"))

	if b.vote(3, 0, 5, 1).Granted {
		t.Fatal("longer log but older last term must be refused")
	}
	if b.vote(4, 0, 1, 2).Granted {
		t.Fatal("same last term but shorter log must be refused")
	}
	if !b.vote(5, 0, 2, 2).Granted {
		t.Fatal("equal log must be granted")
	}
	if !b.vote(6, 2, 1, 3).Granted {
		t.Fatal("newer last term wins even with a shorter log")
	}
}

func TestVoteIsRememberedAcrossRestart(t *testing.T) {
	b := newBare(t)
	if !b.vote(3, 0, 0, 0).Granted {
		t.Fatal("vote not granted")
	}
	b.restart()
	if b.vote(3, 2, 0, 0).Granted {
		t.Fatal("a restarted node voted twice in the same term")
	}
	if !b.vote(3, 0, 0, 0).Granted {
		t.Fatal("restarted node should still remember who it voted for")
	}
}

func TestAppendRefusesStaleTerm(t *testing.T) {
	b := newBare(t)
	b.vote(5, 0, 0, 0)
	reply := b.append(4, 0, 0, 0, entry(4, "x"))
	if reply.Success || reply.Term != 5 {
		t.Fatalf("got %+v", reply)
	}
	if len(b.node.log) != 1 {
		t.Fatal("stale leader changed the log")
	}
}

func TestAppendReportsMissingEntries(t *testing.T) {
	b := newBare(t)
	b.append(1, 0, 0, 0, entry(1, "a"), entry(1, "b"))
	reply := b.append(1, 5, 1, 0, entry(1, "z"))
	if reply.Success || reply.ConflictIndex != 3 || reply.ConflictTerm != 0 {
		t.Fatalf("got %+v", reply)
	}
}

func TestAppendReportsConflictingTerm(t *testing.T) {
	b := newBare(t)
	b.append(1, 0, 0, 0, entry(1, "a"), entry(2, "b"), entry(2, "c"), entry(2, "d"))
	reply := b.append(3, 4, 3, 0, entry(3, "z"))
	if reply.Success || reply.ConflictTerm != 2 || reply.ConflictIndex != 2 {
		t.Fatalf("got %+v", reply)
	}
}

func TestAppendKeepsEntriesWhenRequestIsOldAndShort(t *testing.T) {
	b := newBare(t)
	b.append(1, 0, 0, 0, entry(1, "a"), entry(1, "b"), entry(1, "c"), entry(1, "d"))
	reply := b.append(1, 0, 0, 0, entry(1, "a"), entry(1, "b"))
	if !reply.Success {
		t.Fatalf("got %+v", reply)
	}
	if !sameTerms(termsOf(b.node.log), []uint64{1, 1, 1, 1}) {
		t.Fatalf("an old duplicate request cut the log: %v", termsOf(b.node.log))
	}
}

func TestAppendReplacesOnlyTheConflictingSuffix(t *testing.T) {
	b := newBare(t)
	b.append(1, 0, 0, 0, entry(1, "a"), entry(1, "b"), entry(1, "c"), entry(1, "d"))
	reply := b.append(2, 2, 1, 0, entry(2, "x"), entry(2, "y"))
	if !reply.Success {
		t.Fatalf("got %+v", reply)
	}
	if !sameTerms(termsOf(b.node.log), []uint64{1, 1, 2, 2}) {
		t.Fatalf("got terms %v", termsOf(b.node.log))
	}
	if string(b.node.log[3].Command) != "x" || string(b.node.log[4].Command) != "y" {
		t.Fatal("new entries are not in place")
	}
	b.restart()
	if !sameTerms(termsOf(b.node.log), []uint64{1, 1, 2, 2}) || string(b.node.log[4].Command) != "y" {
		t.Fatal("the replaced log did not survive a restart")
	}
}

func TestAppendHeartbeatDoesNotTouchLog(t *testing.T) {
	b := newBare(t)
	b.append(1, 0, 0, 0, entry(1, "a"), entry(1, "b"))
	reply := b.append(1, 2, 1, 0)
	if !reply.Success || len(b.node.log) != 3 {
		t.Fatalf("got %+v log length %d", reply, len(b.node.log))
	}
}

func TestCommitFollowsLeaderButNeverPastVerifiedEntries(t *testing.T) {
	b := newBare(t)
	b.append(1, 0, 0, 10, entry(1, "a"), entry(1, "b"))
	if b.node.commitIndex != 2 {
		t.Fatalf("commit %d want 2, the last entry in this request", b.node.commitIndex)
	}
	b.append(1, 2, 1, 1, entry(1, "c"), entry(1, "d"))
	if b.node.commitIndex != 2 {
		t.Fatalf("commit moved backwards or ahead: %d", b.node.commitIndex)
	}
	b.append(1, 4, 1, 3)
	if b.node.commitIndex != 3 {
		t.Fatalf("commit %d want 3", b.node.commitIndex)
	}
}

func TestHigherTermFromLeaderIsPersisted(t *testing.T) {
	b := newBare(t)
	b.append(9, 0, 0, 0, entry(9, "a"))
	b.restart()
	if b.node.term != 9 {
		t.Fatalf("term after restart %d want 9", b.node.term)
	}
	if reply := b.append(8, 1, 9, 0); reply.Success {
		t.Fatal("accepted a leader from an older term after restart")
	}
}

func newLeaderForCommitTests(t *testing.T) *Node {
	t.Helper()
	b := newBare(t)
	node := b.node
	node.role = Leader
	node.term = 4
	node.log = []Entry{{}, {Term: 2}, {Term: 2}}
	node.matchIndex = []uint64{0, 2, 2}
	node.matchIndex[node.id] = 2
	return node
}

func TestLeaderDoesNotCommitEarlierTermEntriesByCounting(t *testing.T) {
	node := newLeaderForCommitTests(t)
	node.advanceCommit()
	if node.commitIndex != 0 {
		t.Fatalf("committed index %d from an earlier term by counting copies", node.commitIndex)
	}
}

func TestCurrentTermEntryOnMajorityCommitsEverythingBeforeIt(t *testing.T) {
	node := newLeaderForCommitTests(t)
	node.log = append(node.log, Entry{Term: 4})
	node.matchIndex = []uint64{0, 3, 3}
	node.matchIndex[node.id] = 3
	node.advanceCommit()
	if node.commitIndex != 3 {
		t.Fatalf("commit index %d want 3", node.commitIndex)
	}
}

func TestOneCopyIsNotAMajority(t *testing.T) {
	node := newLeaderForCommitTests(t)
	node.log = append(node.log, Entry{Term: 4})
	node.matchIndex = []uint64{0, 0, 3}
	node.matchIndex[node.id] = 3
	node.size = 5
	node.matchIndex = append(node.matchIndex, 0, 0)
	node.advanceCommit()
	if node.commitIndex != 0 {
		t.Fatalf("2 of 5 copies committed index %d", node.commitIndex)
	}
}
