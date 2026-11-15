package raft

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

var ErrUnreachable = errors.New("raft: peer unreachable")

type Network struct {
	mu       sync.Mutex
	nodes    map[int]*Node
	cut      map[[2]int]bool
	dropRate float64
	minDelay time.Duration
	maxDelay time.Duration
	timeout  time.Duration
	random   *rand.Rand
}

func NewNetwork(seed int64) *Network {
	return &Network{
		nodes:   map[int]*Node{},
		cut:     map[[2]int]bool{},
		timeout: 20 * time.Millisecond,
		random:  rand.New(rand.NewSource(seed)),
	}
}

func (nw *Network) Attach(id int, node *Node) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.nodes[id] = node
}

func (nw *Network) Detach(id int) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	delete(nw.nodes, id)
}

func (nw *Network) SetUnreliable(dropRate float64, minDelay, maxDelay time.Duration) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.dropRate = dropRate
	nw.minDelay = minDelay
	nw.maxDelay = maxDelay
}

func (nw *Network) Isolate(id int, size int) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for other := 0; other < size; other++ {
		if other != id {
			nw.cut[[2]int{id, other}] = true
			nw.cut[[2]int{other, id}] = true
		}
	}
}

func (nw *Network) Partition(groups ...[]int) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for first, left := range groups {
		for second, right := range groups {
			if first == second {
				continue
			}
			for _, a := range left {
				for _, b := range right {
					nw.cut[[2]int{a, b}] = true
				}
			}
		}
	}
}

func (nw *Network) Heal() {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.cut = map[[2]int]bool{}
}

func (nw *Network) Transport(from int) Transport {
	return &endpoint{network: nw, from: from}
}

func (nw *Network) route(from, to int) (*Node, time.Duration, bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	node := nw.nodes[to]
	if node == nil || nw.cut[[2]int{from, to}] {
		return nil, 0, false
	}
	if nw.dropRate > 0 && nw.random.Float64() < nw.dropRate {
		return nil, 0, false
	}
	delay := nw.minDelay
	if span := nw.maxDelay - nw.minDelay; span > 0 {
		delay += time.Duration(nw.random.Int63n(int64(span)))
	}
	return node, delay, true
}

func (nw *Network) wait(duration time.Duration) {
	if duration > 0 {
		time.Sleep(duration)
	}
}

func (nw *Network) carry(from, to int) (*Node, error) {
	node, delay, ok := nw.route(from, to)
	if !ok {
		nw.wait(nw.timeout)
		return nil, ErrUnreachable
	}
	nw.wait(delay)
	return node, nil
}

type endpoint struct {
	network *Network
	from    int
}

func (e *endpoint) RequestVote(to int, args VoteArgs) (VoteReply, error) {
	node, err := e.network.carry(e.from, to)
	if err != nil {
		return VoteReply{}, err
	}
	reply, err := node.HandleVote(args)
	if err != nil {
		return VoteReply{}, err
	}
	if _, err := e.network.carry(to, e.from); err != nil {
		return VoteReply{}, err
	}
	return reply, nil
}

func (e *endpoint) AppendEntries(to int, args AppendArgs) (AppendReply, error) {
	node, err := e.network.carry(e.from, to)
	if err != nil {
		return AppendReply{}, err
	}
	reply, err := node.HandleAppend(args)
	if err != nil {
		return AppendReply{}, err
	}
	if _, err := e.network.carry(to, e.from); err != nil {
		return AppendReply{}, err
	}
	return reply, nil
}
