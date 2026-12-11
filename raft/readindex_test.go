package raft

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestReadIndexIsNeverBehindAWriteThatAlreadyCommitted(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	ids := c.everyone()
	for round := 0; round < 40; round++ {
		written := c.commit(fmt.Sprintf("write-%d", round), ids)
		leader := c.waitLeader(ids)
		index, err := c.node(leader).ReadIndex(2 * time.Second)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if index < written {
			t.Fatalf("round %d: read index %d is behind committed write at %d", round, index, written)
		}
	}
}

func TestReadIndexWorksOnASingleNode(t *testing.T) {
	c := newCluster(t, 1, fastConfig())
	written := c.commit("only", c.everyone())
	index, err := c.node(0).ReadIndex(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if index < written {
		t.Fatalf("read index %d is behind committed write at %d", index, written)
	}
}

func TestReadIndexIsRefusedByFollowers(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	ids := c.everyone()
	c.commit("first", ids)
	leader := c.waitLeader(ids)
	for _, id := range without(ids, leader) {
		if _, err := c.node(id).ReadIndex(time.Second); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("follower %d answered %v, want ErrNotLeader", id, err)
		}
	}
}

func TestLeaderCutOffFromTheMajorityCannotConfirmARead(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	ids := c.everyone()
	c.commit("first", ids)
	leader := c.waitLeader(ids)
	c.network.Isolate(leader, c.size)

	started := time.Now()
	index, err := c.node(leader).ReadIndex(400 * time.Millisecond)
	if !errors.Is(err, ErrReadTimeout) {
		t.Fatalf("isolated leader answered index %d, error %v; it must not confirm a read", index, err)
	}
	if time.Since(started) < 300*time.Millisecond {
		t.Fatalf("gave up after %v, before the timeout", time.Since(started))
	}
}

func TestReadPendingOnADeposedLeaderFailsInsteadOfAnswering(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	ids := c.everyone()
	c.commit("first", ids)
	old := c.waitLeader(ids)
	c.network.Isolate(old, c.size)

	result := make(chan error, 1)
	go func() {
		_, err := c.node(old).ReadIndex(20 * time.Second)
		result <- err
	}()

	rest := without(ids, old)
	newLeader := c.waitLeader(rest)
	if newLeader == old {
		t.Fatal("the isolated node should not lead the other two")
	}
	c.commit("while-old-leader-was-cut-off", rest)

	select {
	case err := <-result:
		t.Fatalf("read returned %v before the old leader heard about the new term", err)
	case <-time.After(100 * time.Millisecond):
	}

	c.network.Heal()
	select {
	case err := <-result:
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("deposed leader answered %v, want ErrNotLeader", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the pending read was never released after the old leader stepped down")
	}
}

func TestManyReadsAtOnceAreAllConfirmed(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	ids := c.everyone()
	written := c.commit("first", ids)
	leader := c.node(c.waitLeader(ids))

	var group sync.WaitGroup
	failures := make(chan string, 200)
	for worker := 0; worker < 200; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			index, err := leader.ReadIndex(5 * time.Second)
			if err != nil {
				failures <- err.Error()
				return
			}
			if index < written {
				failures <- fmt.Sprintf("index %d behind %d", index, written)
			}
		}()
	}
	group.Wait()
	close(failures)
	for failure := range failures {
		t.Fatal(failure)
	}
}
