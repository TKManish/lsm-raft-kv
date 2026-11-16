package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

func main() {
	dir := flag.String("dir", ".", "directory to write the test file in")
	seconds := flag.Int("seconds", 30, "how long to run")
	size := flag.Int("size", 128, "bytes written before every fsync")
	flag.Parse()

	path := filepath.Join(*dir, "fsyncprobe.tmp")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer os.Remove(path)
	defer file.Close()

	data := make([]byte, *size)
	fmt.Printf("write %d bytes then fsync, in a loop, file in %s\n", *size, *dir)
	fmt.Println("second   fsyncs/s      p50      p99      max")

	start := time.Now()
	for second := 1; second <= *seconds; second++ {
		var latencies []time.Duration
		limit := start.Add(time.Duration(second) * time.Second)
		for time.Now().Before(limit) {
			began := time.Now()
			if _, err := file.Write(data); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			if err := file.Sync(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			latencies = append(latencies, time.Since(began))
		}
		sort.Slice(latencies, func(a, b int) bool { return latencies[a] < latencies[b] })
		pick := func(fraction float64) time.Duration {
			return latencies[int(float64(len(latencies)-1)*fraction)]
		}
		fmt.Printf("%6d %10d %8s %8s %8s\n", second, len(latencies),
			pick(0.50).Round(10*time.Microsecond), pick(0.99).Round(10*time.Microsecond),
			latencies[len(latencies)-1].Round(10*time.Microsecond))
	}
}
