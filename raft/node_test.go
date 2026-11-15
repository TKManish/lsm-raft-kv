package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

func TestElectsOneStableLeader(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	leader := c.waitLeader(c.everyone())
	term := c.node(leader).Status().Term
	time.Sleep(600 * time.Millisecond)
	again, ok := c.leaderAmong(c.everyone())
	if !ok || again != leader || c.node(leader).Status().Term != term {
		t.Fatalf("leadership moved without a failure: leader %d term %d, now leader %d term %d", leader, term, again, c.node(leader).Status().Term)
	}
}

func TestSingleNodeClusterCommits(t *testing.T) {
	c := newCluster(t, 1, fastConfig())
	c.waitLeader(c.everyone())
	for i := 0; i < 5; i++ {
		c.commit(fmt.Sprintf("solo-%d", i), c.everyone())
	}
}

func TestCommandsReachEveryNodeInOrder(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	c.waitLeader(c.everyone())
	var last uint64
	for i := 0; i < 60; i++ {
		last = c.commit(fmt.Sprintf("cmd-%d", i), c.everyone())
	}
	c.waitApplied(c.everyone(), last)
	c.requireSame(c.everyone())
	commands := c.commands(0)
	if len(commands) != 60 {
		t.Fatalf("applied %d commands want 60", len(commands))
	}
	for i, command := range commands {
		if command != fmt.Sprintf("cmd-%d", i) {
			t.Fatalf("position %d holds %q", i, command)
		}
	}
}

func TestFollowerCannotProposeButLeaderCan(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	leader := c.waitLeader(c.everyone())
	follower := (leader + 1) % 3
	if _, _, ok := c.node(follower).Propose([]byte("x")); ok {
		t.Fatal("a follower accepted a proposal")
	}
	if _, _, ok := c.node(leader).Propose([]byte("y")); !ok {
		t.Fatal("the leader refused a proposal")
	}
}

func TestLeaderCrashElectsNewLeaderAndOldOneCatchesUp(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	leader := c.waitLeader(c.everyone())
	for i := 0; i < 10; i++ {
		c.commit(fmt.Sprintf("before-%d", i), c.everyone())
	}
	oldTerm := c.node(leader).Status().Term
	c.crash(leader)
	rest := without(c.everyone(), leader)
	next := c.waitLeader(rest)
	if c.node(next).Status().Term <= oldTerm {
		t.Fatalf("new leader term %d is not above old term %d", c.node(next).Status().Term, oldTerm)
	}
	var last uint64
	for i := 0; i < 10; i++ {
		last = c.commit(fmt.Sprintf("after-%d", i), rest)
	}
	c.start(leader)
	c.waitApplied(c.everyone(), last)
	c.requireSame(c.everyone())
	if len(c.commands(leader)) != 20 {
		t.Fatalf("restarted node applied %d commands want 20", len(c.commands(leader)))
	}
}

func TestLeaderCutOffFromMajorityCannotCommit(t *testing.T) {
	c := newCluster(t, 5, fastConfig())
	old := c.waitLeader(c.everyone())
	c.commit("shared-0", c.everyone())
	c.network.Isolate(old, 5)

	for i := 0; i < 5; i++ {
		if _, _, ok := c.node(old).Propose([]byte(fmt.Sprintf("lost-%d", i))); !ok {
			t.Fatal("isolated leader should still believe it is leader for a while")
		}
	}
	time.Sleep(400 * time.Millisecond)
	for _, command := range c.commands(old) {
		if len(command) >= 4 && command[:4] == "lost" {
			t.Fatalf("the isolated leader committed %q without a majority", command)
		}
	}

	rest := without(c.everyone(), old)
	next := c.waitLeader(rest)
	if next == old {
		t.Fatal("isolated node is still the only leader")
	}
	var last uint64
	for i := 0; i < 5; i++ {
		last = c.commit(fmt.Sprintf("majority-%d", i), rest)
	}

	c.network.Heal()
	c.waitApplied(c.everyone(), last)
	c.requireSame(c.everyone())
	for _, command := range c.commands(0) {
		if len(command) >= 4 && command[:4] == "lost" {
			t.Fatalf("uncommitted entry %q survived the old leader's return", command)
		}
	}
	if c.node(old).Status().Role == Leader {
		t.Fatal("old leader did not step down after healing")
	}
}

func TestFollowerCatchesUpAfterLongDowntime(t *testing.T) {
	config := fastConfig()
	config.MaxBatch = 16
	c := newCluster(t, 3, config)
	leader := c.waitLeader(c.everyone())
	c.commit("start", c.everyone())
	follower := (leader + 1) % 3
	c.crash(follower)
	rest := without(c.everyone(), follower)
	var last uint64
	for i := 0; i < 200; i++ {
		last = c.commit(fmt.Sprintf("while-down-%d", i), rest)
	}
	c.start(follower)
	c.waitApplied(c.everyone(), last)
	c.requireSame(c.everyone())
}

func TestWholeClusterRestartKeepsCommittedEntries(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	c.waitLeader(c.everyone())
	var last uint64
	for i := 0; i < 30; i++ {
		last = c.commit(fmt.Sprintf("durable-%d", i), c.everyone())
	}
	c.waitApplied(c.everyone(), last)
	for id := 0; id < 3; id++ {
		c.crash(id)
	}
	for id := 0; id < 3; id++ {
		c.start(id)
	}
	c.waitLeader(c.everyone())
	last = c.commit("after-restart", c.everyone())
	c.waitApplied(c.everyone(), last)
	c.requireSame(c.everyone())
	commands := c.commands(0)
	if len(commands) != 31 {
		t.Fatalf("applied %d commands want 31", len(commands))
	}
	for i := 0; i < 30; i++ {
		if commands[i] != fmt.Sprintf("durable-%d", i) {
			t.Fatalf("position %d holds %q after restart", i, commands[i])
		}
	}
}

func TestNoProgressWithoutMajorityThenRecovers(t *testing.T) {
	c := newCluster(t, 5, fastConfig())
	c.waitLeader(c.everyone())
	c.commit("one", c.everyone())
	c.crash(0)
	c.crash(1)
	c.crash(2)
	alive := []int{3, 4}
	time.Sleep(300 * time.Millisecond)
	if leader, ok := c.leaderAmong(alive); ok {
		if _, _, accepted := c.node(leader).Propose([]byte("stuck")); accepted {
			time.Sleep(400 * time.Millisecond)
			for _, command := range c.commands(leader) {
				if command == "stuck" {
					t.Fatal("committed with only 2 of 5 nodes")
				}
			}
		}
	}
	c.start(0)
	c.start(1)
	c.waitLeader(c.everyone())
	last := c.commit("two", c.everyone())
	c.waitApplied([]int{0, 1, 3, 4}, last)
}

func TestUnreliableNetworkStillAgrees(t *testing.T) {
	c := newCluster(t, 5, fastConfig())
	c.network.SetUnreliable(0.15, 0, 6*time.Millisecond)
	c.waitLeader(c.everyone())

	var proposers sync.WaitGroup
	var mu sync.Mutex
	acknowledged := map[string]bool{}
	for worker := 0; worker < 4; worker++ {
		proposers.Add(1)
		go func(worker int) {
			defer proposers.Done()
			for i := 0; i < 25; i++ {
				command := fmt.Sprintf("w%d-%d", worker, i)
				c.commit(command, c.everyone())
				mu.Lock()
				acknowledged[command] = true
				mu.Unlock()
			}
		}(worker)
	}
	proposers.Wait()

	c.network.SetUnreliable(0, 0, 0)
	leader := c.waitLeader(c.everyone())
	last := c.commit("final", c.everyone())
	c.waitApplied(c.everyone(), last)
	c.requireSame(c.everyone())

	seen := map[string]bool{}
	for _, command := range c.commands(leader) {
		seen[command] = true
	}
	for command := range acknowledged {
		if !seen[command] {
			t.Fatalf("acknowledged command %q is missing from the log", command)
		}
	}
}

func TestRandomFailuresNeverBreakAgreement(t *testing.T) {
	c := newCluster(t, 5, fastConfig())
	c.waitLeader(c.everyone())
	random := rand.New(rand.NewSource(77))

	stop := make(chan struct{})
	var proposer sync.WaitGroup
	var mu sync.Mutex
	acknowledged := []string{}
	proposer.Add(1)
	go func() {
		defer proposer.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			command := fmt.Sprintf("chaos-%d", i)
			leader, ok := c.leaderAmong(c.everyone())
			if !ok {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			node := c.node(leader)
			if node == nil {
				continue
			}
			index, term, accepted := node.Propose([]byte(command))
			if !accepted {
				continue
			}
			if waitFor(300*time.Millisecond, func() bool { return c.committed(index, term, command) }) {
				mu.Lock()
				acknowledged = append(acknowledged, command)
				mu.Unlock()
			}
		}
	}()

	down := map[int]bool{}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		switch random.Intn(5) {
		case 0:
			c.network.Heal()
			c.network.Isolate(random.Intn(5), 5)
		case 1:
			c.network.Heal()
			group := random.Perm(5)
			c.network.Partition(group[:2], group[2:])
		case 2:
			c.network.Heal()
		case 3:
			id := random.Intn(5)
			if !down[id] {
				c.crash(id)
				down[id] = true
			}
		case 4:
			for id := range down {
				c.start(id)
				delete(down, id)
				break
			}
		}
		time.Sleep(time.Duration(40+random.Intn(120)) * time.Millisecond)
	}
	close(stop)
	proposer.Wait()

	c.network.Heal()
	for id := range down {
		c.start(id)
	}
	c.waitLeader(c.everyone())
	last := c.commit("settled", c.everyone())
	c.waitApplied(c.everyone(), last)
	c.requireSame(c.everyone())

	seen := map[string]bool{}
	for _, command := range c.commands(0) {
		seen[command] = true
	}
	mu.Lock()
	defer mu.Unlock()
	for _, command := range acknowledged {
		if !seen[command] {
			t.Fatalf("acknowledged command %q was lost", command)
		}
	}
	t.Logf("%d commands acknowledged during the chaos, %d total in the final log", len(acknowledged), len(c.commands(0)))
}

func TestNewLeaderCommitsEarlierEntriesOnItsOwn(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	leader := c.waitLeader(c.everyone())
	c.commit("warmup", c.everyone())
	var last uint64
	for i := 0; i < 20; i++ {
		index, _, ok := c.node(leader).Propose([]byte(fmt.Sprintf("burst-%d", i)))
		if !ok {
			t.Fatal("leader refused a proposal")
		}
		last = index
	}
	rest := without(c.everyone(), leader)
	if !waitFor(5*time.Second, func() bool {
		for _, id := range rest {
			if c.node(id).Status().LastIndex < last {
				return false
			}
		}
		return true
	}) {
		t.Fatal("followers never received the burst")
	}
	c.crash(leader)
	next := c.waitLeader(rest)
	if !waitFor(5*time.Second, func() bool { return c.node(next).Status().CommitIndex >= last }) {
		t.Fatalf("new leader committed only up to %d, entries up to %d were replicated everywhere", c.node(next).Status().CommitIndex, last)
	}
}

func TestEveryNodeLearnsWhoTheLeaderIs(t *testing.T) {
	c := newCluster(t, 3, fastConfig())
	leader := c.waitLeader(c.everyone())
	if !waitFor(5*time.Second, func() bool {
		for id := 0; id < 3; id++ {
			if c.node(id).Status().Leader != leader {
				return false
			}
		}
		return true
	}) {
		for id := 0; id < 3; id++ {
			t.Logf("node %d believes leader is %d", id, c.node(id).Status().Leader)
		}
		t.Fatalf("not every node learned that %d is the leader", leader)
	}
	c.crash(leader)
	rest := without(c.everyone(), leader)
	next := c.waitLeader(rest)
	if !waitFor(5*time.Second, func() bool {
		for _, id := range rest {
			if c.node(id).Status().Leader != next {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the survivors did not learn about the new leader %d", next)
	}
}
