package replica

import (
	"errors"
	"sync"
	"time"
)

var ErrUnavailable = errors.New("replica: no replica answered before the deadline")

type Server interface {
	Execute(Command) (Result, error)
}

type Clerk struct {
	servers  []Server
	client   uint64
	deadline time.Duration

	mu       sync.Mutex
	sequence uint64
	hint     int
}

func NewClerk(servers []Server, client uint64, deadline time.Duration) *Clerk {
	return &Clerk{servers: servers, client: client, deadline: deadline}
}

func (c *Clerk) Put(key, value []byte) error {
	_, err := c.do(KindPut, key, value)
	return err
}

func (c *Clerk) Append(key, value []byte) error {
	_, err := c.do(KindAppend, key, value)
	return err
}

func (c *Clerk) Delete(key []byte) error {
	_, err := c.do(KindDelete, key, nil)
	return err
}

func (c *Clerk) Get(key []byte) ([]byte, bool, error) {
	result, err := c.do(KindGet, key, nil)
	return result.Value, result.Found, err
}

func (c *Clerk) do(kind Kind, key, value []byte) (Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sequence++
	command := Command{Kind: kind, Client: c.client, Sequence: c.sequence, Key: key, Value: value}
	deadline := time.Now().Add(c.deadline)
	for time.Now().Before(deadline) {
		result, err := c.servers[c.hint].Execute(command)
		if err == nil {
			return result, nil
		}
		if errors.Is(err, ErrBadKey) || errors.Is(err, ErrWrongShard) {
			return Result{}, err
		}
		c.hint = (c.hint + 1) % len(c.servers)
		time.Sleep(5 * time.Millisecond)
	}
	return Result{}, ErrUnavailable
}
