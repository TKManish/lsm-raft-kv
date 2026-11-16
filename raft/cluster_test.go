package raft

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func fastConfig() Config {
	return Config{
		HeartbeatInterval:  15 * time.Millisecond,
		ElectionTimeoutMin: 120 * time.Millisecond,
		ElectionTimeoutMax: 260 * time.Millisecond,
		MaxBatch:           64,
		Seed:               11,
	}
}

type cluster struct {
	t       *testing.T
	size    int
	dir     string
	config  Config
	network *Network

	mu      sync.Mutex
	nodes   []*Node
	applied [][]ApplyMessage
	done    []chan struct{}
	history map[uint64]ApplyMessage
	leaders map[uint64]int

	quit     chan struct{}
	watchers sync.WaitGroup
}

func newCluster(t *testing.T, size int, config Config) *cluster {
	t.Helper()
	c := &cluster{
		t:       t,
		size:    size,
		dir:     t.TempDir(),
		config:  config,
		network: NewNetwork(config.Seed),
		nodes:   make([]*Node, size),
		applied: make([][]ApplyMessage, size),
		done:    make([]chan struct{}, size),
		history: map[uint64]ApplyMessage{},
		leaders: map[uint64]int{},
		quit:    make(chan struct{}),
	}
	for id := 0; id < size; id++ {
		c.start(id)
	}
	c.watchers.Add(1)
	go c.watchLeaders()
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) shutdown() {
	close(c.quit)
	c.watchers.Wait()
	for id := 0; id < c.size; id++ {
		c.crash(id)
	}
}

func (c *cluster) start(id int) {
	c.t.Helper()
	storage, state, err := OpenStorage(filepath.Join(c.dir, fmt.Sprintf("node-%d.wal", id)), testSync())
	if err != nil {
		c.t.Fatal(err)
	}
	applyOut := make(chan ApplyMessage, 256)
	node := NewNode(id, c.size, storage, state, c.network.Transport(id), c.config, applyOut)
	done := make(chan struct{})
	c.mu.Lock()
	c.nodes[id] = node
	c.applied[id] = nil
	c.done[id] = done
	c.mu.Unlock()
	c.network.Attach(id, node)
	node.Start()
	go c.collect(id, node, applyOut, done)
}

func (c *cluster) crash(id int) {
	c.mu.Lock()
	node := c.nodes[id]
	done := c.done[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if node == nil {
		return
	}
	c.network.Detach(id)
	node.Stop()
	<-done
}

func (c *cluster) collect(id int, node *Node, applyOut <-chan ApplyMessage, done chan struct{}) {
	defer close(done)
	for {
		select {
		case <-node.stopped:
			return
		case message := <-applyOut:
			c.mu.Lock()
			if message.Index != uint64(len(c.applied[id]))+1 {
				c.t.Errorf("node %d applied index %d after %d entries", id, message.Index, len(c.applied[id]))
			}
			if earlier, ok := c.history[message.Index]; ok {
				if earlier.Term != message.Term || earlier.Noop != message.Noop || !bytes.Equal(earlier.Command, message.Command) {
					c.t.Errorf("index %d applied as different entries: term %d %q and term %d %q", message.Index, earlier.Term, earlier.Command, message.Term, message.Command)
				}
			} else {
				c.history[message.Index] = message
			}
			c.applied[id] = append(c.applied[id], message)
			c.mu.Unlock()
		}
	}
}

func (c *cluster) watchLeaders() {
	defer c.watchers.Done()
	for {
		select {
		case <-c.quit:
			return
		case <-time.After(2 * time.Millisecond):
		}
		for id := 0; id < c.size; id++ {
			node := c.node(id)
			if node == nil {
				continue
			}
			status := node.Status()
			if status.Role != Leader {
				continue
			}
			c.mu.Lock()
			if other, ok := c.leaders[status.Term]; ok && other != id {
				c.t.Errorf("nodes %d and %d were both leader in term %d", other, id, status.Term)
			}
			c.leaders[status.Term] = id
			c.mu.Unlock()
		}
	}
}

func (c *cluster) node(id int) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *cluster) everyone() []int {
	ids := make([]int, c.size)
	for id := range ids {
		ids[id] = id
	}
	return ids
}

func waitFor(timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return condition()
}

func (c *cluster) leaderAmong(ids []int) (int, bool) {
	best, bestTerm, found := 0, uint64(0), false
	for _, id := range ids {
		node := c.node(id)
		if node == nil {
			continue
		}
		status := node.Status()
		if status.Role == Leader && (!found || status.Term > bestTerm) {
			best, bestTerm, found = id, status.Term, true
		}
	}
	return best, found
}

func (c *cluster) waitLeader(ids []int) int {
	c.t.Helper()
	var leader int
	if !waitFor(10*time.Second, func() bool {
		var ok bool
		leader, ok = c.leaderAmong(ids)
		return ok
	}) {
		c.t.Fatalf("no leader among %v", ids)
	}
	return leader
}

func (c *cluster) committed(index, term uint64, command string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	message, ok := c.history[index]
	return ok && message.Term == term && string(message.Command) == command
}

func (c *cluster) commit(command string, ids []int) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		leader, ok := c.leaderAmong(ids)
		if !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		node := c.node(leader)
		if node == nil {
			continue
		}
		index, term, accepted := node.Propose([]byte(command))
		if !accepted {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if waitFor(2*time.Second, func() bool { return c.committed(index, term, command) }) {
			return index
		}
	}
	c.t.Fatalf("could not commit %q", command)
	return 0
}

func (c *cluster) appliedCount(id int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.applied[id])
}

func (c *cluster) waitApplied(ids []int, index uint64) {
	c.t.Helper()
	if !waitFor(15*time.Second, func() bool {
		for _, id := range ids {
			if uint64(c.appliedCount(id)) < index {
				return false
			}
		}
		return true
	}) {
		for _, id := range ids {
			c.t.Logf("node %d applied %d", id, c.appliedCount(id))
		}
		c.t.Fatalf("nodes %v did not all apply index %d", ids, index)
	}
}

func (c *cluster) commands(id int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var commands []string
	for _, message := range c.applied[id] {
		if !message.Noop {
			commands = append(commands, string(message.Command))
		}
	}
	return commands
}

func (c *cluster) requireSame(ids []int) {
	c.t.Helper()
	first := c.commands(ids[0])
	for _, id := range ids[1:] {
		other := c.commands(id)
		if len(other) != len(first) {
			c.t.Fatalf("node %d applied %d commands, node %d applied %d", ids[0], len(first), id, len(other))
		}
		for position := range first {
			if first[position] != other[position] {
				c.t.Fatalf("nodes %d and %d disagree at command %d: %q vs %q", ids[0], id, position, first[position], other[position])
			}
		}
	}
}

func without(ids []int, skip int) []int {
	var rest []int
	for _, id := range ids {
		if id != skip {
			rest = append(rest, id)
		}
	}
	return rest
}
