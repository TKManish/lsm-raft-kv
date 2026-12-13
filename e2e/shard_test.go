package e2e

import (
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/TKManish/lsm-raft-kv/httpapi"
	"github.com/TKManish/lsm-raft-kv/replica"
	"github.com/TKManish/lsm-raft-kv/ring"
)

func (p *processes) leaderOf(shard string) (int, bool) {
	for id, status := range p.statusesOf(shard) {
		if status.Role == "leader" {
			return id, true
		}
	}
	return 0, false
}

func (p *processes) waitEveryLeader() map[string]int {
	p.t.Helper()
	leaders := map[string]int{}
	deadline := time.Now().Add(30 * time.Second)
	for _, name := range ring.ShardNames(p.shards) {
		for {
			if id, ok := p.leaderOf(name); ok {
				leaders[name] = id
				break
			}
			if time.Now().After(deadline) {
				p.t.Fatalf("no leader for %s", name)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return leaders
}

func (p *processes) router(shards int, client uint64) *replica.Router {
	p.t.Helper()
	router, err := httpapi.NewRouter(p.urls(), shards, client, 3*time.Second, 60*time.Second)
	if err != nil {
		p.t.Fatal(err)
	}
	return router
}

func writeKeys(t *testing.T, router *replica.Router, prefix string, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		if err := router.Put([]byte(fmt.Sprintf("%s-%03d", prefix, i)), []byte(fmt.Sprintf("value-%s-%03d", prefix, i))); err != nil {
			t.Fatalf("put %s-%03d: %v", prefix, i, err)
		}
	}
}

func checkKeys(t *testing.T, router *replica.Router, prefix string, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("%s-%03d", prefix, i)
		value, found, err := router.Get([]byte(key))
		if err != nil || !found || string(value) != fmt.Sprintf("value-%s-%03d", prefix, i) {
			t.Fatalf("get %s: value %q found=%v err=%v", key, value, found, err)
		}
	}
}

func TestEveryShardHasItsOwnLeaderAndLogAndKeysGoToTheirOwner(t *testing.T) {
	p := newShardedProcesses(t, 3, 3)
	p.waitEveryLeader()
	router := p.router(3, 7001)

	writeKeys(t, router, "key", 300)
	checkKeys(t, router, "key", 300)

	for _, name := range ring.ShardNames(3) {
		leader, ok := p.leaderOf(name)
		if !ok {
			t.Fatalf("%s lost its leader", name)
		}
		if commit := p.statusesOf(name)[leader].CommitIndex; commit < 30 {
			t.Fatalf("%s committed only %d entries, so keys did not reach it", name, commit)
		}
	}

	hash := ring.Standard(3)
	client := &http.Client{Timeout: 5 * time.Second}
	owner, _ := hash.Locate([]byte("key-000"))
	var other string
	for _, name := range hash.Shards() {
		if name != owner {
			other = name
			break
		}
	}
	leader, _ := p.leaderOf(owner)
	ask := func(shard string) int {
		request, _ := http.NewRequest("GET", "http://"+p.http[leader]+"/kv/key-000", nil)
		request.Header.Set("X-Shard", shard)
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		return response.StatusCode
	}
	if code := ask(owner); code != 200 && code != 503 {
		t.Fatalf("the owning shard answered %d", code)
	}
	if code := ask(other); code != http.StatusMisdirectedRequest {
		t.Fatalf("a request naming shard %s for a key owned by %s got %d, want 421", other, owner, code)
	}
}

func TestShardedClusterKeepsEveryKeyWhenANodeIsKilledAndComesBack(t *testing.T) {
	p := newShardedProcesses(t, 3, 3)
	leaders := p.waitEveryLeader()
	router := p.router(3, 7002)
	writeKeys(t, router, "before", 150)

	victim := leaders["shard-0"]
	p.kill(victim)
	p.waitEveryLeader()
	checkKeys(t, router, "before", 150)
	writeKeys(t, router, "during", 150)
	checkKeys(t, router, "during", 150)

	p.start(victim)
	deadline := time.Now().Add(30 * time.Second)
	for _, name := range ring.ShardNames(3) {
		for {
			statuses := p.statusesOf(name)
			leader, ok := p.leaderOf(name)
			if ok && statuses[victim].Applied > 0 && statuses[victim].Applied >= statuses[leader].CommitIndex {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("restarted node did not catch up on %s: %+v", name, statuses)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	checkKeys(t, router, "before", 150)
	checkKeys(t, router, "during", 150)
}

func TestClientWithADifferentShardCountIsRefusedInsteadOfMisplacingKeys(t *testing.T) {
	p := newShardedProcesses(t, 3, 3)
	p.waitEveryLeader()
	router := p.router(2, 7003)

	started := time.Now()
	refused := 0
	for i := 0; i < 100; i++ {
		err := router.Put([]byte(fmt.Sprintf("odd-%03d", i)), []byte("x"))
		if errors.Is(err, replica.ErrWrongShard) {
			refused++
		} else if err != nil {
			t.Fatalf("put %d failed with %v, want success or a wrong shard error", i, err)
		}
	}
	if refused == 0 {
		t.Fatal("a client that disagrees with the server about the shard count was never refused")
	}
	if time.Since(started) > 30*time.Second {
		t.Fatalf("refusals took %v, they should not be retried", time.Since(started))
	}
}
