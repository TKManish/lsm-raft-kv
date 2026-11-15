package replica

import (
	"fmt"
	"time"

	"github.com/TKManish/lsm-raft-kv/ring"
)

type Router struct {
	ring   *ring.Ring
	clerks map[string]*Clerk
}

func NewRouter(hash *ring.Ring, groups map[string][]Server, client uint64, deadline time.Duration) (*Router, error) {
	router := &Router{ring: hash, clerks: map[string]*Clerk{}}
	for _, name := range hash.Shards() {
		servers, ok := groups[name]
		if !ok || len(servers) == 0 {
			return nil, fmt.Errorf("replica: no servers for shard %q", name)
		}
		router.clerks[name] = NewClerk(servers, client, deadline)
	}
	return router, nil
}

func (r *Router) GroupFor(key []byte) string {
	name, _ := r.ring.Locate(key)
	return name
}

func (r *Router) clerkFor(key []byte) (*Clerk, error) {
	name, ok := r.ring.Locate(key)
	if !ok {
		return nil, ErrBadKey
	}
	return r.clerks[name], nil
}

func (r *Router) Put(key, value []byte) error {
	clerk, err := r.clerkFor(key)
	if err != nil {
		return err
	}
	return clerk.Put(key, value)
}

func (r *Router) Append(key, value []byte) error {
	clerk, err := r.clerkFor(key)
	if err != nil {
		return err
	}
	return clerk.Append(key, value)
}

func (r *Router) Delete(key []byte) error {
	clerk, err := r.clerkFor(key)
	if err != nil {
		return err
	}
	return clerk.Delete(key)
}

func (r *Router) Get(key []byte) ([]byte, bool, error) {
	clerk, err := r.clerkFor(key)
	if err != nil {
		return nil, false, err
	}
	return clerk.Get(key)
}
