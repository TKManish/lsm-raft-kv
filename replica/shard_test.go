package replica

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/TKManish/lsm-raft-kv/linear"
	"github.com/TKManish/lsm-raft-kv/ring"
)

type shardedCluster struct {
	t      *testing.T
	names  []string
	groups map[string]*testCluster
	ring   *ring.Ring
}

func newShardedCluster(t *testing.T, shards, perGroup int) *shardedCluster {
	t.Helper()
	s := &shardedCluster{t: t, groups: map[string]*testCluster{}}
	for index := 0; index < shards; index++ {
		name := fmt.Sprintf("shard-%d", index)
		s.names = append(s.names, name)
		s.groups[name] = newTestCluster(t, perGroup)
	}
	s.ring = ring.New(s.names, 128)
	return s
}

func (s *shardedCluster) router(client uint64, deadline time.Duration) *Router {
	s.t.Helper()
	servers := map[string][]Server{}
	for name, group := range s.groups {
		servers[name] = group.servers()
	}
	router, err := NewRouter(s.ring, servers, client, deadline)
	if err != nil {
		s.t.Fatal(err)
	}
	return router
}

func (s *shardedCluster) keysOwnedBy(name string, keys []string) []string {
	var owned []string
	for _, key := range keys {
		if owner, _ := s.ring.Locate([]byte(key)); owner == name {
			owned = append(owned, key)
		}
	}
	return owned
}

func makeKeys(count int) []string {
	keys := make([]string, count)
	for index := range keys {
		keys[index] = fmt.Sprintf("key-%03d", index)
	}
	return keys
}

func TestRouterNeedsAGroupForEveryShard(t *testing.T) {
	hash := ring.New([]string{"a", "b"}, 8)
	_, err := NewRouter(hash, map[string][]Server{"a": {serverAt{}}}, 1, time.Second)
	if err == nil {
		t.Fatal("a router was built although shard b has no servers")
	}
}

func TestEveryKeyLivesOnlyInTheGroupThatOwnsIt(t *testing.T) {
	s := newShardedCluster(t, 3, 3)
	router := s.router(1, 30*time.Second)
	keys := makeKeys(120)
	for _, key := range keys {
		if err := router.Put([]byte(key), []byte("value-of-"+key)); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range s.names {
		group := s.groups[name]
		group.settle(group.everyone())
	}

	for _, key := range keys {
		value, found, err := router.Get([]byte(key))
		if err != nil || !found || string(value) != "value-of-"+key {
			t.Fatalf("read of %s: %q found=%v err=%v", key, value, found, err)
		}
		owner, _ := s.ring.Locate([]byte(key))
		if router.GroupFor([]byte(key)) != owner {
			t.Fatalf("router and ring disagree about %s", key)
		}
		for _, name := range s.names {
			group := s.groups[name]
			for id := 0; id < group.size; id++ {
				stored := group.localValue(id, key)
				if name == owner && stored != "value-of-"+key {
					t.Fatalf("replica %d of owning group %s lacks %s", id, name, key)
				}
				if name != owner && stored != "" {
					t.Fatalf("replica %d of %s holds %s which belongs to %s", id, name, key, owner)
				}
			}
		}
	}
	for _, name := range s.names {
		t.Logf("%s owns %d of %d keys", name, len(s.keysOwnedBy(name, keys)), len(keys))
		if len(s.keysOwnedBy(name, keys)) == 0 {
			t.Fatalf("%s owns no keys", name)
		}
	}
}

func TestLosingAGroupLeavesTheOtherGroupsWorking(t *testing.T) {
	s := newShardedCluster(t, 3, 3)
	patient := s.router(1, 30*time.Second)
	impatient := s.router(2, 1500*time.Millisecond)
	keys := makeKeys(90)
	for _, key := range keys {
		if err := patient.Put([]byte(key), []byte("before")); err != nil {
			t.Fatal(err)
		}
	}

	broken := s.names[1]
	s.groups[broken].crash(0)
	s.groups[broken].crash(1)

	for _, name := range s.names {
		owned := s.keysOwnedBy(name, keys)
		if name == broken {
			owned = owned[:4]
		}
		for _, key := range owned {
			err := impatient.Put([]byte(key), []byte("during"))
			if name == broken {
				if !errors.Is(err, ErrUnavailable) {
					t.Fatalf("a key of the broken group %s answered with %v", name, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("a key of the healthy group %s failed: %v", name, err)
			}
		}
	}

	s.groups[broken].start(0)
	s.groups[broken].start(1)
	for _, key := range s.keysOwnedBy(broken, keys)[:4] {
		value, found, err := patient.Get([]byte(key))
		if err != nil || !found || (string(value) != "before" && string(value) != "during") {
			t.Fatalf("after recovery %s holds %q found=%v err=%v", key, value, found, err)
		}
	}
	for _, name := range s.names {
		if name == broken {
			continue
		}
		for _, key := range s.keysOwnedBy(name, keys) {
			if value, _, _ := patient.Get([]byte(key)); string(value) != "during" {
				t.Fatalf("healthy group key %s holds %q", key, value)
			}
		}
	}
}

func TestShardedHistoryUnderChaosInEveryGroupIsLinearizable(t *testing.T) {
	s := newShardedCluster(t, 3, 3)
	keys := makeKeys(30)
	for _, name := range s.names {
		if len(s.keysOwnedBy(name, keys)) < 3 {
			t.Fatalf("%s owns too few of the test keys", name)
		}
	}
	recorder := linear.NewRecorder()

	var workers sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			clerk := recordedClerk{id: worker, clerk: s.router(uint64(700+worker), 40*time.Second), recorder: recorder}
			random := rand.New(rand.NewSource(int64(worker + 11)))
			for i := 0; i < 400; i++ {
				time.Sleep(time.Duration(random.Intn(12)) * time.Millisecond)
				key := keys[random.Intn(len(keys))]
				switch random.Intn(10) {
				case 0, 1, 2:
					clerk.put(key, fmt.Sprintf("c%d-%d", worker, i))
				case 3, 4:
					clerk.appendTo(key, fmt.Sprintf("c%d-%d;", worker, i))
				case 5:
					clerk.remove(key)
				default:
					clerk.get(key)
				}
			}
		}(worker)
	}
	finished := make(chan struct{})
	go func() {
		workers.Wait()
		close(finished)
	}()

	down := map[string]map[int]bool{}
	for _, name := range s.names {
		down[name] = map[int]bool{}
	}
	for step := 1; ; step++ {
		select {
		case <-finished:
			for _, name := range s.names {
				s.groups[name].healAndRestart(down[name])
			}
			history := recorder.History()
			t.Logf("%d operations across %d shards, checker steps: %d", len(history), len(s.names), linear.Check(history, 20_000_000).Steps)
			requireLinearizable(t, history)
			return
		default:
		}
		name := s.names[step%len(s.names)]
		s.groups[name].disturb(step, down[name])
		time.Sleep(time.Duration(40+step%5*25) * time.Millisecond)
	}
}
