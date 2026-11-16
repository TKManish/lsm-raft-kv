package replica

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TKManish/lsm-raft-kv/engine"
	"github.com/TKManish/lsm-raft-kv/raft"
)

func testConfig() raft.Config {
	return raft.Config{
		HeartbeatInterval:  15 * time.Millisecond,
		ElectionTimeoutMin: 120 * time.Millisecond,
		ElectionTimeoutMax: 260 * time.Millisecond,
		MaxBatch:           64,
		Seed:               5,
	}
}

type testCluster struct {
	t        *testing.T
	size     int
	dir      string
	network  *raft.Network
	config   raft.Config
	timeout  time.Duration
	mu       sync.Mutex
	replicas []*Replica
	clients  uint64
}

type serverAt struct {
	cluster *testCluster
	id      int
}

func (s serverAt) Execute(command Command) (Result, error) {
	replica := s.cluster.replica(s.id)
	if replica == nil {
		return Result{}, ErrClosed
	}
	return replica.Execute(command)
}

func newTestCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{
		t:        t,
		size:     size,
		dir:      t.TempDir(),
		network:  raft.NewNetwork(3),
		config:   testConfig(),
		timeout:  1500 * time.Millisecond,
		replicas: make([]*Replica, size),
	}
	for id := 0; id < size; id++ {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := 0; id < size; id++ {
			c.crash(id)
		}
	})
	return c
}

func (c *testCluster) start(id int) {
	c.t.Helper()
	options := Options{
		Engine:          engine.Options{MemtableSize: 32 << 10, CompactionTrigger: 4},
		ProposalTimeout: c.timeout,
		SyncRaft:        os.Getenv("RAFT_TEST_SYNC") == "1",
	}
	replica, err := Open(id, c.size, filepath.Join(c.dir, fmt.Sprintf("replica-%d", id)), c.network.Transport(id), c.config, options)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.replicas[id] = replica
	c.mu.Unlock()
	c.network.Attach(id, replica.Node())
	replica.Start()
}

func (c *testCluster) crash(id int) {
	c.mu.Lock()
	replica := c.replicas[id]
	c.replicas[id] = nil
	c.mu.Unlock()
	if replica == nil {
		return
	}
	c.network.Detach(id)
	replica.Close()
}

func (c *testCluster) replica(id int) *Replica {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replicas[id]
}

func (c *testCluster) servers() []Server {
	servers := make([]Server, c.size)
	for id := range servers {
		servers[id] = serverAt{cluster: c, id: id}
	}
	return servers
}

func (c *testCluster) clerk() *Clerk {
	c.mu.Lock()
	c.clients++
	client := c.clients
	c.mu.Unlock()
	return NewClerk(c.servers(), client, 30*time.Second)
}

func (c *testCluster) leader() int {
	c.t.Helper()
	found := -1
	if !waitUntil(10*time.Second, func() bool {
		var best uint64
		found = -1
		for id := 0; id < c.size; id++ {
			replica := c.replica(id)
			if replica == nil {
				continue
			}
			status := replica.Node().Status()
			if status.Role == raft.Leader && (found == -1 || status.Term > best) {
				found, best = id, status.Term
			}
		}
		return found != -1
	}) {
		c.t.Fatal("no leader")
	}
	return found
}

func (c *testCluster) everyone() []int {
	ids := make([]int, c.size)
	for id := range ids {
		ids[id] = id
	}
	return ids
}

func (c *testCluster) waitAllApplied(ids []int, index uint64) {
	c.t.Helper()
	if !waitUntil(20*time.Second, func() bool {
		for _, id := range ids {
			replica := c.replica(id)
			if replica == nil || replica.Applied() < index {
				return false
			}
		}
		return true
	}) {
		for _, id := range ids {
			if replica := c.replica(id); replica != nil {
				c.t.Logf("replica %d applied %d", id, replica.Applied())
			}
		}
		c.t.Fatalf("replicas %v did not all reach applied index %d", ids, index)
	}
}

func (c *testCluster) settle(ids []int) {
	c.t.Helper()
	if err := c.clerk().Put([]byte("settle"), []byte("x")); err != nil {
		c.t.Fatal(err)
	}
	c.waitAllApplied(ids, c.replica(c.leader()).Node().Status().CommitIndex)
}

func (c *testCluster) localValue(id int, key string) string {
	c.t.Helper()
	replica := c.replica(id)
	value, _, err := replica.db.Get([]byte(key))
	if err != nil {
		c.t.Fatal(err)
	}
	return string(value)
}

func (c *testCluster) disturb(step int, down map[int]bool) {
	n := c.size
	switch step % 6 {
	case 0:
		c.network.Heal()
		c.network.Isolate(step%n, n)
	case 1:
		c.network.Heal()
	case 2:
		id := (step / 2) % n
		if !down[id] && len(down) < (n-1)/2 {
			c.crash(id)
			down[id] = true
		}
	case 3:
		c.network.Heal()
		ids := make([]int, n)
		for index := range ids {
			ids[index] = (step + index) % n
		}
		c.network.Partition(ids[:n/2], ids[n/2:])
	case 4:
		for id := range down {
			c.start(id)
			delete(down, id)
			break
		}
	}
}

func (c *testCluster) healAndRestart(down map[int]bool) {
	c.network.Heal()
	for id := range down {
		c.start(id)
		delete(down, id)
	}
}

func waitUntil(timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return condition()
}

func tokens(value string) []string {
	return strings.FieldsFunc(value, func(r rune) bool { return r == ';' })
}

func requireExactlyOnce(t *testing.T, value string, wanted []string) {
	t.Helper()
	counts := map[string]int{}
	for _, token := range tokens(value) {
		counts[token]++
	}
	for _, token := range wanted {
		if counts[token] != 1 {
			t.Fatalf("token %q appears %d times, want exactly once", token, counts[token])
		}
	}
	for token, count := range counts {
		if count > 1 {
			t.Fatalf("token %q appears %d times", token, count)
		}
	}
}

func TestPutGetDeleteThroughTheLog(t *testing.T) {
	c := newTestCluster(t, 3)
	clerk := c.clerk()
	if _, found, err := clerk.Get([]byte("missing")); err != nil || found {
		t.Fatalf("missing key: found=%v err=%v", found, err)
	}
	if err := clerk.Put([]byte("name"), []byte("manish")); err != nil {
		t.Fatal(err)
	}
	value, found, err := c.clerk().Get([]byte("name"))
	if err != nil || !found || string(value) != "manish" {
		t.Fatalf("got %q found=%v err=%v", value, found, err)
	}
	if err := clerk.Put([]byte("name"), []byte("tiwari")); err != nil {
		t.Fatal(err)
	}
	if value, _, _ := c.clerk().Get([]byte("name")); string(value) != "tiwari" {
		t.Fatalf("overwrite not visible: %q", value)
	}
	if err := clerk.Delete([]byte("name")); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := c.clerk().Get([]byte("name")); found {
		t.Fatal("deleted key still found")
	}
}

func TestBadKeysAreRefused(t *testing.T) {
	c := newTestCluster(t, 3)
	clerk := c.clerk()
	if err := clerk.Put(nil, []byte("v")); err != ErrBadKey {
		t.Fatalf("empty key: %v", err)
	}
	if err := clerk.Put([]byte("\x00applied"), []byte("v")); err != ErrBadKey {
		t.Fatalf("reserved key: %v", err)
	}
}

func TestEveryReplicaEndsWithTheSameData(t *testing.T) {
	c := newTestCluster(t, 3)
	clerk := c.clerk()
	for i := 0; i < 100; i++ {
		if err := clerk.Put([]byte(fmt.Sprintf("key-%03d", i)), []byte(fmt.Sprintf("value-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	c.settle(c.everyone())
	for id := 0; id < 3; id++ {
		for i := 0; i < 100; i++ {
			if got := c.localValue(id, fmt.Sprintf("key-%03d", i)); got != fmt.Sprintf("value-%d", i) {
				t.Fatalf("replica %d key %d holds %q", id, i, got)
			}
		}
	}
}

type replyBudget struct {
	mu   sync.Mutex
	left int
}

func (b *replyBudget) set(count int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.left = count
}

func (b *replyBudget) take() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.left > 0 {
		b.left--
		return true
	}
	return false
}

type loseReplies struct {
	inner  Server
	budget *replyBudget
}

func (l loseReplies) Execute(command Command) (Result, error) {
	result, err := l.inner.Execute(command)
	if err == nil && l.budget.take() {
		return Result{}, ErrTimeout
	}
	return result, err
}

func TestAppendRunsOnceWhenTheReplyIsLost(t *testing.T) {
	c := newTestCluster(t, 3)
	budget := &replyBudget{}
	var servers []Server
	for _, server := range c.servers() {
		servers = append(servers, loseReplies{inner: server, budget: budget})
	}
	clerk := NewClerk(servers, 7, 30*time.Second)

	var wanted []string
	for i := 0; i < 40; i++ {
		token := fmt.Sprintf("t%d", i)
		wanted = append(wanted, token)
		budget.set(1)
		if err := clerk.Append([]byte("log"), []byte(token+";")); err != nil {
			t.Fatal(err)
		}
	}
	value, found, err := c.clerk().Get([]byte("log"))
	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	requireExactlyOnce(t, string(value), wanted)
	if got := strings.Join(tokens(string(value)), ","); got != strings.Join(wanted, ",") {
		t.Fatalf("order differs: %s", got)
	}
}

func TestConcurrentClerksEachAppendOnceInOrder(t *testing.T) {
	c := newTestCluster(t, 3)
	var group sync.WaitGroup
	var wanted []string
	var mu sync.Mutex
	for worker := 0; worker < 4; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			clerk := c.clerk()
			for i := 0; i < 30; i++ {
				token := fmt.Sprintf("w%d-%d", worker, i)
				if err := clerk.Append([]byte("shared"), []byte(token+";")); err != nil {
					t.Errorf("append failed: %v", err)
					return
				}
				mu.Lock()
				wanted = append(wanted, token)
				mu.Unlock()
			}
		}(worker)
	}
	group.Wait()
	value, _, _ := c.clerk().Get([]byte("shared"))
	requireExactlyOnce(t, string(value), wanted)
	next := map[int]int{}
	for _, token := range tokens(string(value)) {
		var worker, number int
		fmt.Sscanf(token, "w%d-%d", &worker, &number)
		if number != next[worker] {
			t.Fatalf("worker %d token %d arrived out of order, expected %d", worker, number, next[worker])
		}
		next[worker]++
	}
}

func TestLeaderCrashDuringAppendsLosesNothingAndDuplicatesNothing(t *testing.T) {
	c := newTestCluster(t, 3)
	clerk := c.clerk()
	var wanted []string
	crashed := -1
	for i := 0; i < 60; i++ {
		switch i {
		case 20, 40:
			crashed = c.leader()
			c.crash(crashed)
		case 30, 50:
			c.start(crashed)
		}
		token := fmt.Sprintf("t%d", i)
		wanted = append(wanted, token)
		if err := clerk.Append([]byte("log"), []byte(token+";")); err != nil {
			t.Fatal(err)
		}
	}
	value, _, err := c.clerk().Get([]byte("log"))
	if err != nil {
		t.Fatal(err)
	}
	requireExactlyOnce(t, string(value), wanted)
	if got := strings.Join(tokens(string(value)), ","); got != strings.Join(wanted, ",") {
		t.Fatalf("order differs:\n%s", got)
	}
}

func TestRestartedClusterDoesNotApplyOldEntriesAgain(t *testing.T) {
	c := newTestCluster(t, 3)
	clerk := c.clerk()
	var wanted []string
	for i := 0; i < 30; i++ {
		token := fmt.Sprintf("a%d", i)
		wanted = append(wanted, token)
		if err := clerk.Append([]byte("log"), []byte(token+";")); err != nil {
			t.Fatal(err)
		}
	}
	c.settle(c.everyone())
	for id := 0; id < 3; id++ {
		c.crash(id)
	}
	for id := 0; id < 3; id++ {
		c.start(id)
	}
	c.leader()
	for i := 0; i < 10; i++ {
		token := fmt.Sprintf("b%d", i)
		wanted = append(wanted, token)
		if err := clerk.Append([]byte("log"), []byte(token+";")); err != nil {
			t.Fatal(err)
		}
	}
	c.settle(c.everyone())
	for id := 0; id < 3; id++ {
		requireExactlyOnce(t, c.localValue(id, "log"), wanted)
	}
}

func TestIsolatedLeaderNeverReportsSuccessForAnOverwrittenCommand(t *testing.T) {
	c := newTestCluster(t, 5)
	c.timeout = 6 * time.Second
	for id := 0; id < 5; id++ {
		c.crash(id)
	}
	for id := 0; id < 5; id++ {
		c.start(id)
	}
	old := c.leader()
	if err := c.clerk().Put([]byte("base"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	c.network.Isolate(old, 5)

	answer := make(chan error, 1)
	go func() {
		_, err := c.replica(old).Execute(Command{Kind: KindPut, Client: 50, Sequence: 1, Key: []byte("ghost"), Value: []byte("boo")})
		answer <- err
	}()
	time.Sleep(200 * time.Millisecond)

	majority := []Server{}
	for id := 0; id < 5; id++ {
		if id != old {
			majority = append(majority, serverAt{cluster: c, id: id})
		}
	}
	other := NewClerk(majority, 2, 30*time.Second)
	for i := 0; i < 5; i++ {
		if err := other.Put([]byte(fmt.Sprintf("real-%d", i)), []byte("y")); err != nil {
			t.Fatal(err)
		}
	}
	c.network.Heal()

	select {
	case err := <-answer:
		if err == nil {
			t.Fatal("the old leader acknowledged a command that the cluster overwrote")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the old leader never answered")
	}
	c.settle(c.everyone())
	for id := 0; id < 5; id++ {
		if c.localValue(id, "ghost") != "" {
			t.Fatalf("replica %d holds the overwritten command", id)
		}
	}
}

func TestChaosKeepsEveryAcknowledgedAppendExactlyOnce(t *testing.T) {
	c := newTestCluster(t, 5)
	c.leader()
	stop := make(chan struct{})
	var group sync.WaitGroup
	var mu sync.Mutex
	acknowledged := map[int][]string{}
	for worker := 0; worker < 3; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			clerk := NewClerk(c.servers(), uint64(200+worker), 40*time.Second)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				token := fmt.Sprintf("w%d-%d", worker, i)
				if err := clerk.Append([]byte(fmt.Sprintf("key-%d", worker%2)), []byte(token+";")); err != nil {
					t.Errorf("append %s failed: %v", token, err)
					return
				}
				mu.Lock()
				acknowledged[worker] = append(acknowledged[worker], token)
				mu.Unlock()
			}
		}(worker)
	}

	down := map[int]bool{}
	deadline := time.Now().Add(8 * time.Second)
	step := 0
	for time.Now().Before(deadline) {
		step++
		c.disturb(step, down)
		time.Sleep(time.Duration(80+step%5*30) * time.Millisecond)
	}
	c.healAndRestart(down)
	close(stop)
	group.Wait()
	c.leader()
	c.settle(c.everyone())

	for key := 0; key < 2; key++ {
		var wanted []string
		for worker := 0; worker < 3; worker++ {
			if worker%2 == key {
				wanted = append(wanted, acknowledged[worker]...)
			}
		}
		reference := c.localValue(0, fmt.Sprintf("key-%d", key))
		requireExactlyOnce(t, reference, wanted)
		for id := 1; id < 5; id++ {
			if !bytes.Equal([]byte(c.localValue(id, fmt.Sprintf("key-%d", key))), []byte(reference)) {
				t.Fatalf("replica %d differs from replica 0 on key-%d", id, key)
			}
		}
	}
	total := 0
	for _, list := range acknowledged {
		total += len(list)
	}
	t.Logf("%d appends acknowledged through partitions and crashes", total)
}
