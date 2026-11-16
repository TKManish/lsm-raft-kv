package main

import (
	"flag"
	"fmt"
	mathrand "math/rand"
	"os"
	"sort"
	"sync"
	"time"
)

type sample struct {
	latency time.Duration
	failed  bool
}

type outcome struct {
	opsPerSecond float64
	failures     int
	latencies    []time.Duration
}

func main() {
	name := flag.String("store", "ours", "ours, bbolt, bbolt-batch or badger")
	dir := flag.String("dir", "", "empty directory for the store")
	workload := flag.String("workload", "write", "write or read")
	syncWrites := flag.Bool("sync", true, "fsync on every commit (ignored for the read workload)")
	workers := flag.Int("workers", 32, "parallel workers")
	duration := flag.Duration("duration", 5*time.Second, "measured time per run")
	warmup := flag.Duration("warmup", 2*time.Second, "time before the first run is measured")
	repeat := flag.Int("repeat", 3, "how many times to run the measurement")
	keys := flag.Int("keys", 100000, "size of the key space")
	valueSize := flag.Int("value-size", 100, "bytes per value")
	flag.Parse()

	if *dir == "" || (*workload != "write" && *workload != "read") {
		fmt.Fprintln(os.Stderr, "usage: bench -store NAME -dir EMPTY_DIR [-workload write|read] [-sync=false]")
		os.Exit(2)
	}
	durable := *syncWrites
	if *workload == "read" {
		durable = false
	}
	value := make([]byte, *valueSize)
	for index := range value {
		value[index] = byte('a' + index%26)
	}

	db, err := openStore(*name, *dir, durable)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer db.Close()

	if *workload == "read" {
		if err := db.Load(*keys, value); err != nil {
			fmt.Fprintln(os.Stderr, "load:", err)
			os.Exit(1)
		}
	}

	var outcomes []outcome
	for run := 0; run < *repeat; run++ {
		wait := time.Duration(0)
		if run == 0 {
			wait = *warmup
		}
		outcomes = append(outcomes, runOnce(db, *workload, *workers, *keys, value, wait, *duration))
	}

	sorted := append([]outcome(nil), outcomes...)
	sort.Slice(sorted, func(a, b int) bool { return sorted[a].opsPerSecond < sorted[b].opsPerSecond })
	middle := sorted[len(sorted)/2]
	failures := 0
	var every string
	for _, o := range outcomes {
		failures += o.failures
		every += fmt.Sprintf(" %.0f", o.opsPerSecond)
	}
	fmt.Printf("store=%s workload=%s sync=%v workers=%d value=%dB runs=%d x %s : median %.0f ops/s (min %.0f, max %.0f), %d failed\n",
		*name, *workload, durable, *workers, *valueSize, *repeat, *duration,
		middle.opsPerSecond, sorted[0].opsPerSecond, sorted[len(sorted)-1].opsPerSecond, failures)
	fmt.Printf("  every run:%s\n", every)
	report("  latency (median run)", middle.latencies)
}

func runOnce(db store, workload string, workers, keys int, value []byte, warmup, duration time.Duration) outcome {
	start := time.Now()
	measureFrom := start.Add(warmup)
	stopAt := measureFrom.Add(duration)

	results := make([][]sample, workers)
	var group sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			random := mathrand.New(mathrand.NewSource(int64(worker) + time.Now().UnixNano()))
			for time.Now().Before(stopAt) {
				key := keyFor(random.Intn(keys))
				began := time.Now()
				var err error
				if workload == "write" {
					err = db.Put(key, value)
				} else {
					var found bool
					found, err = db.Get(key)
					if err == nil && !found {
						err = fmt.Errorf("key %s missing", key)
					}
				}
				finished := time.Now()
				if began.Before(measureFrom) {
					continue
				}
				results[worker] = append(results[worker], sample{latency: finished.Sub(began), failed: err != nil})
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
			done.latencies = append(done.latencies, s.latency)
		}
	}
	done.opsPerSecond = float64(len(done.latencies)) / duration.Seconds()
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
