package replica

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TKManish/lsm-raft-kv/linear"
)

type recordedClerk struct {
	id       int
	clerk    *Clerk
	recorder *linear.Recorder
}

func (r recordedClerk) put(key, value string) {
	op := r.recorder.Begin(r.id, linear.Put, key, value)
	if err := r.clerk.Put([]byte(key), []byte(value)); err == nil {
		r.recorder.Finish(op, "", false)
	}
}

func (r recordedClerk) appendTo(key, value string) {
	op := r.recorder.Begin(r.id, linear.Append, key, value)
	if err := r.clerk.Append([]byte(key), []byte(value)); err == nil {
		r.recorder.Finish(op, "", false)
	}
}

func (r recordedClerk) remove(key string) {
	op := r.recorder.Begin(r.id, linear.Delete, key, "")
	if err := r.clerk.Delete([]byte(key)); err == nil {
		r.recorder.Finish(op, "", false)
	}
}

func (r recordedClerk) get(key string) {
	op := r.recorder.Begin(r.id, linear.Get, key, "")
	if value, found, err := r.clerk.Get([]byte(key)); err == nil {
		r.recorder.Finish(op, string(value), found)
	}
}

func requireLinearizable(t *testing.T, history []linear.Operation) {
	t.Helper()
	result := linear.Check(history, 20_000_000)
	if result.Unknown {
		t.Fatalf("the checker gave up on key %q after %d steps", result.Key, result.Steps)
	}
	if !result.OK {
		for _, op := range result.Operations {
			t.Logf("client %d %s %q input %q -> %q found=%v call=%d return=%d pending=%v", op.Client, op.Kind, op.Key, op.Input, op.Output, op.Found, op.Call, op.Return, op.Pending)
		}
		t.Fatalf("history is not linearizable, failing key %q", result.Key)
	}
}

func TestHistoryUnderPartitionsAndCrashesIsLinearizable(t *testing.T) {
	c := newTestCluster(t, 5)
	c.leader()
	recorder := linear.NewRecorder()

	var workers sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			clerk := recordedClerk{id: worker, clerk: NewClerk(c.servers(), uint64(500+worker), 40*time.Second), recorder: recorder}
			random := rand.New(rand.NewSource(int64(worker + 1)))
			for i := 0; i < 500; i++ {
				time.Sleep(time.Duration(random.Intn(12)) * time.Millisecond)
				key := fmt.Sprintf("k%d", random.Intn(4))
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

	down := map[int]bool{}
	step := 0
	for running := true; running; {
		select {
		case <-finished:
			running = false
			continue
		default:
		}
		step++
		switch step % 6 {
		case 0:
			c.network.Heal()
			c.network.Isolate(step%5, 5)
		case 1:
			c.network.Heal()
		case 2:
			id := (step / 2) % 5
			if !down[id] && len(down) < 2 {
				c.crash(id)
				down[id] = true
			}
		case 3:
			c.network.Heal()
			c.network.Partition([]int{step % 5, (step + 1) % 5}, []int{(step + 2) % 5, (step + 3) % 5, (step + 4) % 5})
		case 4:
			for id := range down {
				c.start(id)
				delete(down, id)
				break
			}
		}
		time.Sleep(time.Duration(60+step%5*30) * time.Millisecond)
	}
	c.network.Heal()

	history := recorder.History()
	pending, gets := 0, 0
	for _, op := range history {
		if op.Pending {
			pending++
		}
		if op.Kind == linear.Get {
			gets++
		}
	}
	var highestTerm uint64
	for id := 0; id < 5; id++ {
		if replica := c.replica(id); replica != nil {
			if term := replica.Node().Status().Term; term > highestTerm {
				highestTerm = term
			}
		}
	}
	t.Logf("%d operations (%d reads), %d never returned, raft reached term %d, checker steps: %d", len(history), gets, pending, highestTerm, linear.Check(history, 20_000_000).Steps)
	requireLinearizable(t, history)
}

func TestCheckerFlagsStaleReadsFromALaggingReplica(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.leader()
	lagging := (leader + 1) % 3
	c.network.Isolate(lagging, 3)

	recorder := linear.NewRecorder()
	writer := recordedClerk{id: 1, clerk: c.clerk(), recorder: recorder}
	writer.put("balance", "100")

	op := recorder.Begin(2, linear.Get, "balance", "")
	value, found, err := c.replica(lagging).db.Get([]byte("balance"))
	if err != nil {
		t.Fatal(err)
	}
	recorder.Finish(op, string(value), found)

	result := linear.Check(recorder.History(), 1_000_000)
	if result.OK {
		t.Fatal("reading local data from a replica that missed the write was accepted")
	}
	if result.Key != "balance" {
		t.Fatalf("wrong key flagged: %q", result.Key)
	}
}

func TestReadsThroughTheLogFromTheSameSituationAreAccepted(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.leader()
	lagging := (leader + 1) % 3
	c.network.Isolate(lagging, 3)

	recorder := linear.NewRecorder()
	writer := recordedClerk{id: 1, clerk: c.clerk(), recorder: recorder}
	writer.put("balance", "100")
	reader := recordedClerk{id: 2, clerk: NewClerk([]Server{serverAt{cluster: c, id: lagging}, serverAt{cluster: c, id: leader}}, 77, 20*time.Second), recorder: recorder}
	reader.get("balance")

	history := recorder.History()
	if history[1].Output != "100" || !history[1].Found {
		t.Fatalf("the read returned %q found=%v", history[1].Output, history[1].Found)
	}
	requireLinearizable(t, history)
}

type forgetfulServer struct {
	inner   Server
	counter *atomic.Uint64
}

func (f forgetfulServer) Execute(command Command) (Result, error) {
	command.Sequence = f.counter.Add(1)
	return f.inner.Execute(command)
}

func runAppendsWithLostReplies(t *testing.T, forgetful bool) []linear.Operation {
	c := newTestCluster(t, 3)
	budget := &replyBudget{}
	counter := &atomic.Uint64{}
	var servers []Server
	for _, server := range c.servers() {
		if forgetful {
			server = forgetfulServer{inner: server, counter: counter}
		}
		servers = append(servers, loseReplies{inner: server, budget: budget})
	}
	recorder := linear.NewRecorder()
	clerk := recordedClerk{id: 1, clerk: NewClerk(servers, 9, 30*time.Second), recorder: recorder}
	for i := 0; i < 6; i++ {
		budget.set(1)
		clerk.appendTo("log", fmt.Sprintf("t%d;", i))
	}
	reader := recordedClerk{id: 2, clerk: c.clerk(), recorder: recorder}
	reader.get("log")
	return recorder.History()
}

func TestCheckerFlagsDuplicateExecutionWhenRetriesAreNotRecognised(t *testing.T) {
	result := linear.Check(runAppendsWithLostReplies(t, true), 1_000_000)
	if result.OK {
		t.Fatal("appends executed twice and the checker accepted the history")
	}
}

func TestRetriesWithTheSameSequenceAreAccepted(t *testing.T) {
	requireLinearizable(t, runAppendsWithLostReplies(t, false))
}
