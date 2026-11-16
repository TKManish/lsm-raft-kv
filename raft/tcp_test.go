package raft

import (
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type tcpCluster struct {
	t         *testing.T
	dir       string
	addresses []string
	mu        sync.Mutex
	nodes     []*Node
	listeners []net.Listener
	applied   [][]string
	done      []chan struct{}
}

func newTCPCluster(t *testing.T, size int) *tcpCluster {
	t.Helper()
	c := &tcpCluster{
		t:         t,
		dir:       t.TempDir(),
		addresses: make([]string, size),
		nodes:     make([]*Node, size),
		listeners: make([]net.Listener, size),
		applied:   make([][]string, size),
		done:      make([]chan struct{}, size),
	}
	for id := 0; id < size; id++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.addresses[id] = listener.Addr().String()
		c.listeners[id] = listener
	}
	for id := 0; id < size; id++ {
		c.launch(id, c.listeners[id])
	}
	t.Cleanup(func() {
		for id := 0; id < size; id++ {
			c.kill(id)
		}
	})
	return c
}

func (c *tcpCluster) launch(id int, listener net.Listener) {
	c.t.Helper()
	storage, state, err := OpenStorage(filepath.Join(c.dir, fmt.Sprintf("node-%d.wal", id)), testSync())
	if err != nil {
		c.t.Fatal(err)
	}
	applyOut := make(chan ApplyMessage, 256)
	transport := NewTCPTransport(id, c.addresses, 300*time.Millisecond)
	node := NewNode(id, len(c.addresses), storage, state, transport, fastConfig(), applyOut)
	done := make(chan struct{})
	c.mu.Lock()
	c.nodes[id] = node
	c.listeners[id] = listener
	c.applied[id] = nil
	c.done[id] = done
	c.mu.Unlock()
	go Serve(listener, node)
	node.Start()
	go func() {
		defer close(done)
		for {
			select {
			case <-node.stopped:
				transport.Close()
				return
			case message := <-applyOut:
				if message.Noop {
					continue
				}
				c.mu.Lock()
				c.applied[id] = append(c.applied[id], string(message.Command))
				c.mu.Unlock()
			}
		}
	}()
}

func (c *tcpCluster) kill(id int) {
	c.mu.Lock()
	node, listener, done := c.nodes[id], c.listeners[id], c.done[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if node == nil {
		return
	}
	listener.Close()
	node.Stop()
	<-done
}

func (c *tcpCluster) revive(id int) {
	c.t.Helper()
	listener, err := net.Listen("tcp", c.addresses[id])
	if err != nil {
		c.t.Fatal(err)
	}
	c.launch(id, listener)
}

func (c *tcpCluster) node(id int) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *tcpCluster) leader() int {
	c.t.Helper()
	found := -1
	if !waitFor(10*time.Second, func() bool {
		found = -1
		var best uint64
		for id := range c.nodes {
			if node := c.node(id); node != nil {
				if status := node.Status(); status.Role == Leader && (found == -1 || status.Term > best) {
					found, best = id, status.Term
				}
			}
		}
		return found != -1
	}) {
		c.t.Fatal("no leader over TCP")
	}
	return found
}

func (c *tcpCluster) commands(id int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.applied[id]...)
}

func (c *tcpCluster) applyCount(command string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	best := 0
	for _, list := range c.applied {
		for _, applied := range list {
			if applied == command {
				best++
				break
			}
		}
	}
	return best
}

func (c *tcpCluster) commit(count int, prefix string) []string {
	c.t.Helper()
	var commands []string
	for i := 0; i < count; i++ {
		command := fmt.Sprintf("%s-%d", prefix, i)
		commands = append(commands, command)
		deadline := time.Now().Add(20 * time.Second)
		for c.applyCount(command) == 0 {
			if time.Now().After(deadline) {
				c.t.Fatalf("could not commit %s", command)
			}
			node := c.node(c.leader())
			if node == nil {
				continue
			}
			if _, _, ok := node.Propose([]byte(command)); ok {
				waitFor(2*time.Second, func() bool { return c.applyCount(command) > 0 })
			}
		}
	}
	return commands
}

func (c *tcpCluster) waitHas(ids []int, wanted []string) {
	c.t.Helper()
	if !waitFor(20*time.Second, func() bool {
		var length int
		for position, id := range ids {
			list := c.commands(id)
			seen := map[string]bool{}
			for _, command := range list {
				seen[command] = true
			}
			for _, command := range wanted {
				if !seen[command] {
					return false
				}
			}
			if position == 0 {
				length = len(list)
			} else if len(list) != length {
				return false
			}
		}
		return true
	}) {
		for _, id := range ids {
			c.t.Logf("node %d applied %d commands", id, len(c.commands(id)))
		}
		c.t.Fatalf("nodes %v did not all apply the %d expected commands", ids, len(wanted))
	}
	reference := c.commands(ids[0])
	for _, id := range ids[1:] {
		for position, command := range c.commands(id) {
			if command != reference[position] {
				c.t.Fatalf("node %d differs from node %d at %d: %s vs %s", id, ids[0], position, command, reference[position])
			}
		}
	}
}

func TestElectionAndReplicationOverRealSockets(t *testing.T) {
	c := newTCPCluster(t, 3)
	c.leader()
	wanted := c.commit(40, "tcp")
	c.waitHas([]int{0, 1, 2}, wanted)
}

func TestKilledNodeRejoinsOverSocketsAndCatchesUp(t *testing.T) {
	c := newTCPCluster(t, 3)
	leader := c.leader()
	wanted := c.commit(10, "before")
	c.kill(leader)
	c.leader()
	wanted = append(wanted, c.commit(10, "during")...)
	c.revive(leader)
	c.waitHas([]int{0, 1, 2}, wanted)
}

func TestCallToADeadPeerFailsQuickly(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	transport := NewTCPTransport(0, []string{"127.0.0.1:1", address}, 500*time.Millisecond)
	defer transport.Close()
	started := time.Now()
	if _, err := transport.RequestVote(1, VoteArgs{Term: 1}); err == nil {
		t.Fatal("a call to a closed port succeeded")
	}
	if elapsed := time.Since(started); elapsed > 450*time.Millisecond {
		t.Fatalf("the failed call took %v", elapsed)
	}
}

func TestSilentPeerTimesOutAndTheConnectionIsReplaced(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				buffer := make([]byte, 1024)
				for {
					if _, err := connection.Read(buffer); err != nil {
						return
					}
				}
			}()
		}
	}()
	transport := NewTCPTransport(0, []string{"127.0.0.1:1", listener.Addr().String()}, 150*time.Millisecond)
	defer transport.Close()
	for round := 0; round < 3; round++ {
		started := time.Now()
		if _, err := transport.AppendEntries(1, AppendArgs{Term: 1}); err == nil {
			t.Fatal("a silent peer answered")
		}
		if elapsed := time.Since(started); elapsed < 100*time.Millisecond || elapsed > 600*time.Millisecond {
			t.Fatalf("round %d: timeout took %v, expected about 150ms", round, elapsed)
		}
	}
}
