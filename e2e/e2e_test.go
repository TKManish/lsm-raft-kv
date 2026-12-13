package e2e

import (
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TKManish/lsm-raft-kv/httpapi"
	"github.com/TKManish/lsm-raft-kv/linear"
	"github.com/TKManish/lsm-raft-kv/replica"
)

type processes struct {
	t        *testing.T
	binary   string
	dir      string
	raft     []string
	http     []string
	shards   int
	mu       sync.Mutex
	commands []*exec.Cmd
	exited   []chan struct{}
}

func freeAddresses(t *testing.T, count int) []string {
	t.Helper()
	var listeners []net.Listener
	var addresses []string
	for i := 0; i < count; i++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, listener)
		addresses = append(addresses, listener.Addr().String())
	}
	for _, listener := range listeners {
		listener.Close()
	}
	return addresses
}

func newProcesses(t *testing.T, size int) *processes {
	t.Helper()
	return newShardedProcesses(t, size, 1)
}

func newShardedProcesses(t *testing.T, size, shards int) *processes {
	t.Helper()
	if testing.Short() {
		t.Skip("starts real processes")
	}
	directory := t.TempDir()
	binary := filepath.Join(directory, "lsmkv")
	build := exec.Command("go", "build", "-o", binary, "./cmd/lsmkv")
	build.Dir = ".."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build failed: %v\n%s", err, output)
	}
	p := &processes{
		t:        t,
		binary:   binary,
		dir:      directory,
		raft:     freeAddresses(t, size),
		http:     freeAddresses(t, size),
		shards:   shards,
		commands: make([]*exec.Cmd, size),
		exited:   make([]chan struct{}, size),
	}
	for id := 0; id < size; id++ {
		p.start(id)
	}
	t.Cleanup(func() {
		for id := range p.commands {
			p.kill(id)
		}
	})
	return p
}

func (p *processes) start(id int) {
	p.t.Helper()
	command := exec.Command(p.binary,
		"-id", fmt.Sprint(id),
		"-raft", strings.Join(p.raft, ","),
		"-http", strings.Join(p.http, ","),
		"-dir", filepath.Join(p.dir, fmt.Sprintf("node-%d", id)),
		"-shards", fmt.Sprint(p.shards),
		"-sync=false")
	logFile, err := os.OpenFile(filepath.Join(p.dir, fmt.Sprintf("node-%d.log", id)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		p.t.Fatal(err)
	}
	command.Stdout = logFile
	command.Stderr = logFile
	if err := command.Start(); err != nil {
		p.t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		command.Wait()
		logFile.Close()
		close(exited)
	}()
	p.mu.Lock()
	p.commands[id] = command
	p.exited[id] = exited
	p.mu.Unlock()
}

func (p *processes) kill(id int) {
	p.mu.Lock()
	command, exited := p.commands[id], p.exited[id]
	p.commands[id] = nil
	p.mu.Unlock()
	if command == nil {
		return
	}
	command.Process.Kill()
	<-exited
}

func (p *processes) running(id int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.commands[id] != nil
}

func (p *processes) urls() []string {
	urls := make([]string, len(p.http))
	for index, address := range p.http {
		urls[index] = "http://" + address
	}
	return urls
}

func (p *processes) servers() []replica.Server {
	var servers []replica.Server
	for _, url := range p.urls() {
		servers = append(servers, httpapi.NewClient(url, 3*time.Second))
	}
	return servers
}

func (p *processes) statuses() map[int]httpapi.Status {
	return p.statusesOf("")
}

func (p *processes) statusesOf(shard string) map[int]httpapi.Status {
	found := map[int]httpapi.Status{}
	for index, url := range p.urls() {
		if !p.running(index) {
			continue
		}
		if status, err := httpapi.NewClient(url, time.Second).StatusOf(shard); err == nil {
			found[index] = status
		}
	}
	return found
}

func (p *processes) leader() (int, bool) {
	for id, status := range p.statuses() {
		if status.Role == "leader" {
			return id, true
		}
	}
	return 0, false
}

func (p *processes) waitLeader() int {
	p.t.Helper()
	var leader int
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var ok bool
		if leader, ok = p.leader(); ok {
			return leader
		}
		time.Sleep(50 * time.Millisecond)
	}
	p.t.Fatal("no leader among the running processes")
	return 0
}

func TestRawHTTPRequestsAndLeaderHint(t *testing.T) {
	p := newProcesses(t, 3)
	leader := p.waitLeader()
	follower := (leader + 1) % 3
	client := &http.Client{Timeout: 5 * time.Second}

	request := func(method, address, path, body string) (*http.Response, string) {
		req, _ := http.NewRequest(method, "http://"+address+path, strings.NewReader(body))
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		data, _ := io.ReadAll(response.Body)
		return response, string(data)
	}

	if response, _ := request("PUT", p.http[leader], "/kv/language", "go"); response.StatusCode != 204 {
		t.Fatalf("put on the leader returned %d", response.StatusCode)
	}
	if response, body := request("GET", p.http[leader], "/kv/language", ""); response.StatusCode != 200 || body != "go" {
		t.Fatalf("get returned %d %q", response.StatusCode, body)
	}
	response, _ := request("GET", p.http[follower], "/kv/language", "")
	if response.StatusCode != 503 || response.Header.Get("X-Leader") != p.http[leader] {
		t.Fatalf("a follower answered %d with leader hint %q, want 503 pointing at %s", response.StatusCode, response.Header.Get("X-Leader"), p.http[leader])
	}
	if response, _ := request("GET", p.http[leader], "/kv/absent", ""); response.StatusCode != 404 {
		t.Fatalf("missing key returned %d", response.StatusCode)
	}
	if response, _ := request("DELETE", p.http[leader], "/kv/language", ""); response.StatusCode != 204 {
		t.Fatalf("delete returned %d", response.StatusCode)
	}
	if response, _ := request("GET", p.http[leader], "/kv/language", ""); response.StatusCode != 404 {
		t.Fatalf("deleted key returned %d", response.StatusCode)
	}
	if response, _ := request("GET", p.http[leader], "/kv/%00secret", ""); response.StatusCode != 400 {
		t.Fatalf("reserved key returned %d", response.StatusCode)
	}
	big := strings.Repeat("x", 2<<20)
	if response, _ := request("PUT", p.http[leader], "/kv/big", big); response.StatusCode != 413 {
		t.Fatalf("a 2 MiB value returned %d", response.StatusCode)
	}
}

func TestSameRequestIdentityIsExecutedOnce(t *testing.T) {
	p := newProcesses(t, 3)
	leader := p.waitLeader()
	client := &http.Client{Timeout: 5 * time.Second}
	send := func(sequence string) {
		req, _ := http.NewRequest("POST", "http://"+p.http[leader]+"/append/counter", strings.NewReader("x"))
		req.Header.Set("X-Client-Id", "424242")
		req.Header.Set("X-Sequence", sequence)
		response, err := client.Do(req)
		if err != nil || response.StatusCode != 204 {
			t.Fatalf("append failed: %v %v", err, response)
		}
		response.Body.Close()
	}
	send("1")
	send("1")
	send("1")
	send("2")
	response, err := client.Get("http://" + p.http[leader] + "/kv/counter")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if string(body) != "xx" {
		t.Fatalf("counter holds %q, a repeated (client, sequence) pair must run once", body)
	}
}

type recordedClerk struct {
	id       int
	clerk    *replica.Clerk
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

func TestKillingProcessesWithSigkillNeverBreaksLinearizability(t *testing.T) {
	p := newProcesses(t, 3)
	p.waitLeader()
	recorder := linear.NewRecorder()

	var workers sync.WaitGroup
	stopAt := time.Now().Add(8 * time.Second)
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			clerk := recordedClerk{id: worker, clerk: replica.NewClerk(p.servers(), uint64(900+worker), 60*time.Second), recorder: recorder}
			random := rand.New(rand.NewSource(int64(worker + 21)))
			for i := 0; time.Now().Before(stopAt); i++ {
				time.Sleep(time.Duration(random.Intn(10)) * time.Millisecond)
				key := fmt.Sprintf("k%d", random.Intn(5))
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

	random := rand.New(rand.NewSource(5))
	kills := 0
	down := -1
	for running := true; running; {
		select {
		case <-finished:
			running = false
			continue
		case <-time.After(time.Duration(300+random.Intn(400)) * time.Millisecond):
		}
		if down >= 0 {
			p.start(down)
			down = -1
			continue
		}
		victim := random.Intn(3)
		if leader, ok := p.leader(); ok && random.Intn(2) == 0 {
			victim = leader
		}
		p.kill(victim)
		down = victim
		kills++
	}
	if down >= 0 {
		p.start(down)
	}

	history := recorder.History()
	pending := 0
	for _, op := range history {
		if op.Pending {
			pending++
		}
	}
	result := linear.Check(history, 20_000_000)
	t.Logf("%d operations, %d processes killed with SIGKILL, %d operations never returned, checker steps %d", len(history), kills, pending, result.Steps)
	if kills < 6 {
		t.Fatalf("only %d kills happened, the test did not stress anything", kills)
	}
	if result.Unknown {
		t.Fatalf("the checker gave up on key %q", result.Key)
	}
	if !result.OK {
		for _, op := range result.Operations {
			t.Logf("client %d %s %q input %q -> %q found=%v call=%d return=%d pending=%v", op.Client, op.Kind, op.Key, op.Input, op.Output, op.Found, op.Call, op.Return, op.Pending)
		}
		t.Fatalf("history is not linearizable, failing key %q", result.Key)
	}

	p.waitLeader()
	if !waitUntil(30*time.Second, func() bool {
		statuses := p.statuses()
		if len(statuses) != 3 {
			return false
		}
		var applied uint64
		for _, status := range statuses {
			if applied == 0 {
				applied = status.Applied
			}
			if status.Applied != applied || status.CommitIndex != applied {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the nodes did not converge: %+v", p.statuses())
	}
}

func waitUntil(timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return condition()
}
