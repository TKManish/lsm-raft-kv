package raft

import (
	"errors"
	"net"
	"net/rpc"
	"sync"
	"time"
)

var ErrRemote = errors.New("raft: remote node refused the call")

type RPCService struct {
	node *Node
}

func (s *RPCService) RequestVote(args VoteArgs, reply *VoteReply) error {
	answer, err := s.node.HandleVote(args)
	if err != nil {
		return err
	}
	*reply = answer
	return nil
}

func (s *RPCService) AppendEntries(args AppendArgs, reply *AppendReply) error {
	answer, err := s.node.HandleAppend(args)
	if err != nil {
		return err
	}
	*reply = answer
	return nil
}

const defaultService = "Raft"

func Serve(listener net.Listener, node *Node) error {
	return ServeGroups(listener, map[string]*Node{defaultService: node})
}

func ServeGroups(listener net.Listener, nodes map[string]*Node) error {
	server := rpc.NewServer()
	for service, node := range nodes {
		if err := server.RegisterName(service, &RPCService{node: node}); err != nil {
			return err
		}
	}
	server.Accept(listener)
	return nil
}

type TCPTransport struct {
	service   string
	addresses []string
	self      int
	timeout   time.Duration

	mu      sync.Mutex
	clients []*rpc.Client
}

func NewTCPTransport(self int, addresses []string, timeout time.Duration) *TCPTransport {
	return NewGroupTransport(defaultService, self, addresses, timeout)
}

func NewGroupTransport(service string, self int, addresses []string, timeout time.Duration) *TCPTransport {
	return &TCPTransport{
		service:   service,
		addresses: addresses,
		self:      self,
		timeout:   timeout,
		clients:   make([]*rpc.Client, len(addresses)),
	}
}

func (t *TCPTransport) RequestVote(to int, args VoteArgs) (VoteReply, error) {
	var reply VoteReply
	if err := t.call(to, t.service+".RequestVote", args, &reply); err != nil {
		return VoteReply{}, err
	}
	return reply, nil
}

func (t *TCPTransport) AppendEntries(to int, args AppendArgs) (AppendReply, error) {
	var reply AppendReply
	if err := t.call(to, t.service+".AppendEntries", args, &reply); err != nil {
		return AppendReply{}, err
	}
	return reply, nil
}

func (t *TCPTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for index, client := range t.clients {
		if client != nil {
			client.Close()
			t.clients[index] = nil
		}
	}
}

func (t *TCPTransport) connection(to int) (*rpc.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients[to] != nil {
		return t.clients[to], nil
	}
	connection, err := net.DialTimeout("tcp", t.addresses[to], t.timeout)
	if err != nil {
		return nil, err
	}
	t.clients[to] = rpc.NewClient(connection)
	return t.clients[to], nil
}

func (t *TCPTransport) forget(to int, client *rpc.Client) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients[to] == client {
		t.clients[to] = nil
	}
	client.Close()
}

func (t *TCPTransport) call(to int, method string, args, reply any) error {
	client, err := t.connection(to)
	if err != nil {
		return err
	}
	pending := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(t.timeout)
	defer timer.Stop()
	select {
	case <-pending.Done:
		if pending.Error != nil {
			t.forget(to, client)
			return pending.Error
		}
		return nil
	case <-timer.C:
		t.forget(to, client)
		return ErrUnreachable
	}
}
