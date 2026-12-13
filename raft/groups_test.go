package raft

import (
	"net"
	"path/filepath"
	"testing"
	"time"
)

func standaloneNode(t *testing.T, name string, term uint64) *Node {
	t.Helper()
	storage, state, err := OpenStorage(filepath.Join(t.TempDir(), name+".wal"), false)
	if err != nil {
		t.Fatal(err)
	}
	state.Term = term
	node := NewNode(0, 2, storage, state, nil, fastConfig(), make(chan ApplyMessage, 1))
	t.Cleanup(node.Stop)
	return node
}

func TestOneListenerKeepsGroupsApart(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go ServeGroups(listener, map[string]*Node{
		"left":  standaloneNode(t, "left", 5),
		"right": standaloneNode(t, "right", 9),
	})
	addresses := []string{"127.0.0.1:1", listener.Addr().String()}

	left := NewGroupTransport("left", 0, addresses, time.Second)
	right := NewGroupTransport("right", 0, addresses, time.Second)
	missing := NewGroupTransport("nobody", 0, addresses, time.Second)
	defer left.Close()
	defer right.Close()
	defer missing.Close()

	reply, err := left.RequestVote(1, VoteArgs{Term: 1})
	if err != nil || reply.Term != 5 {
		t.Fatalf("left group answered term %d, error %v, want 5", reply.Term, err)
	}
	reply, err = right.RequestVote(1, VoteArgs{Term: 1})
	if err != nil || reply.Term != 9 {
		t.Fatalf("right group answered term %d, error %v, want 9", reply.Term, err)
	}
	if _, err := missing.RequestVote(1, VoteArgs{Term: 1}); err == nil {
		t.Fatal("a group nobody serves answered")
	}
}
