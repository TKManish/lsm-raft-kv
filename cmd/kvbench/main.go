package main

import (
	"crypto/rand"
	"encoding/binary"
	"flag"
	"fmt"
	mathrand "math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/TKManish/lsm-raft-kv/httpapi"
	"github.com/TKManish/lsm-raft-kv/ring"
)

type sample struct {
	write   bool
	latency time.Duration
	failed  bool
}

type setup struct {
	addresses  []string
	shards     int
	clients    int
	keys       int
	value      []byte
	writeRatio float64
}

type outcome struct {
	opsPerSecond float64
	failures     int
	writes       []time.Duration
	reads        []time.Duration
}

func main() {
	nodes := flag.String("nodes", "http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002", "comma separated http addresses")
	clients := flag.Int("clients", 16, "parallel clients")
	duration := flag.Duration("duration", 10*time.Second, "measured time per run")
	warmup := flag.Duration("warmup", 2*time.Second, "time before the first run is measured")
	repeat := flag.Int("repeat", 1, "how many times to run the measurement")
	keys := flag.Int("keys", 10000, "size of the key space")
	valueSize := flag.Int("value-size", 100, "bytes per value")
	writeRatio := flag.Float64("writes", 1.0, "fraction of operations that are writes")
	shards := flag.Int("shards", 1, "number of shards the cluster was started with")
	flag.Parse()

	config := setup{
		addresses:  strings.Split(*nodes, ","),
		shards:     *shards,
		clients:    *clients,
		keys:       *keys,
		value:      make([]byte, *valueSize),
		writeRatio: *writeRatio,
	}
	for index := range config.value {
		config.value[index] = byte('a' + index%26)
	}
	if !waitForLeader(config.addresses, config.shards) {
		fmt.Fprintln(os.Stderr, "no leader found")
		os.Exit(1)
	}
	termBefore := totalTerm(config.addresses, config.shards)

	var outcomes []outcome
	for run := 0; run < *repeat; run++ {
		wait := time.Duration(0)
		if run == 0 {
			wait = *warmup
		}
		outcomes = append(outcomes, runOnce(config, wait, *duration))
	}
	termAfter := totalTerm(config.addresses, config.shards)

	sorted := append([]outcome(nil), outcomes...)
	sort.Slice(sorted, func(a, b int) bool { return sorted[a].opsPerSecond < sorted[b].opsPerSecond })
	middle := sorted[len(sorted)/2]
	failures := 0
	var all []string
	for _, o := range outcomes {
		failures += o.failures
		all = append(all, fmt.Sprintf("%.0f", o.opsPerSecond))
	}
	fmt.Printf("clients=%d writes=%.0f%% value=%dB runs=%d x %s : median %.0f ops/s (min %.0f, max %.0f), %d failed, leader term %d -> %d\n",
		config.clients, config.writeRatio*100, len(config.value), *repeat, *duration,
		middle.opsPerSecond, sorted[0].opsPerSecond, sorted[len(sorted)-1].opsPerSecond, failures, termBefore, termAfter)
	fmt.Printf("  every run: %s\n", strings.Join(all, " "))
	report("  write (median run)", middle.writes)
	report("  read  (median run)", middle.reads)
}

func runOnce(config setup, warmup, duration time.Duration) outcome {
	start := time.Now()
	measureFrom := start.Add(warmup)
	stopAt := measureFrom.Add(duration)

	results := make([][]sample, config.clients)
	var group sync.WaitGroup
	for worker := 0; worker < config.clients; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			var identity [8]byte
			rand.Read(identity[:])
			clerk, err := httpapi.NewRouter(config.addresses, config.shards, binary.BigEndian.Uint64(identity[:]), 5*time.Second, 30*time.Second)
			if err != nil {
				fmt.Fprintln(os.Stderr, "router:", err)
				os.Exit(1)
			}
			random := mathrand.New(mathrand.NewSource(int64(worker) + time.Now().UnixNano()))
			for time.Now().Before(stopAt) {
				key := []byte(fmt.Sprintf("key-%06d", random.Intn(config.keys)))
				isWrite := random.Float64() < config.writeRatio
				began := time.Now()
				var err error
				if isWrite {
					err = clerk.Put(key, config.value)
				} else {
					_, _, err = clerk.Get(key)
				}
				finished := time.Now()
				if began.Before(measureFrom) {
					continue
				}
				results[worker] = append(results[worker], sample{write: isWrite, latency: finished.Sub(began), failed: err != nil})
			}
		}(worker)
	}
	group.Wait()

	var done outcome
	for _, list := range results {
		for _, s := range list {
			if s.failed {
				done.failures++
				continue
			}
			if s.write {
				done.writes = append(done.writes, s.latency)
			} else {
				done.reads = append(done.reads, s.latency)
			}
		}
	}
	done.opsPerSecond = float64(len(done.writes)+len(done.reads)) / duration.Seconds()
	return done
}

func report(label string, latencies []time.Duration) {
	if len(latencies) == 0 {
		return
	}
	sort.Slice(latencies, func(a, b int) bool { return latencies[a] < latencies[b] })
	pick := func(fraction float64) time.Duration {
		return latencies[int(float64(len(latencies)-1)*fraction)]
	}
	fmt.Printf("%s: n=%d p50=%s p90=%s p99=%s max=%s\n", label, len(latencies),
		pick(0.50).Round(10*time.Microsecond), pick(0.90).Round(10*time.Microsecond),
		pick(0.99).Round(10*time.Microsecond), latencies[len(latencies)-1].Round(10*time.Microsecond))
}

func waitForLeader(addresses []string, shards int) bool {
	deadline := time.Now().Add(20 * time.Second)
	for _, name := range ring.ShardNames(shards) {
		found := false
		for !found && time.Now().Before(deadline) {
			for _, address := range addresses {
				status, err := httpapi.NewClient(address, time.Second).StatusOf(name)
				if err == nil && status.Role == "leader" {
					found = true
					break
				}
			}
			if !found {
				time.Sleep(100 * time.Millisecond)
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func totalTerm(addresses []string, shards int) uint64 {
	var total uint64
	for _, name := range ring.ShardNames(shards) {
		var highest uint64
		for _, address := range addresses {
			status, err := httpapi.NewClient(address, time.Second).StatusOf(name)
			if err == nil && status.Term > highest {
				highest = status.Term
			}
		}
		total += highest
	}
	return total
}
