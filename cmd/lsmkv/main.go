package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/TKManish/lsm-raft-kv/engine"
	"github.com/TKManish/lsm-raft-kv/httpapi"
	"github.com/TKManish/lsm-raft-kv/raft"
	"github.com/TKManish/lsm-raft-kv/replica"
	"github.com/TKManish/lsm-raft-kv/ring"
)

func main() {
	id := flag.Int("id", 0, "index of this node in the -raft list")
	raftList := flag.String("raft", "", "comma separated raft addresses of every node in the group")
	httpList := flag.String("http", "", "comma separated http addresses of every node in the group")
	dir := flag.String("dir", "", "directory for this node's data")
	shardCount := flag.Int("shards", 1, "number of shards; every node holds one replica of each shard")
	durable := flag.Bool("sync", true, "fsync every write")
	syncRaft := flag.Bool("sync-raft", true, "fsync the raft log (overrides -sync)")
	syncEngine := flag.Bool("sync-engine", true, "fsync the storage engine log (overrides -sync)")
	profile := flag.String("pprof", "", "serve profiling data on this address")
	flag.Parse()
	if *profile != "" {
		go http.ListenAndServe(*profile, nil)
	}
	raftSync, engineSync := *durable, *durable
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "sync-raft" {
			raftSync = *syncRaft
		}
		if f.Name == "sync-engine" {
			engineSync = *syncEngine
		}
	})

	raftAddresses := strings.Split(*raftList, ",")
	httpAddresses := strings.Split(*httpList, ",")
	if *dir == "" || *shardCount < 1 || len(raftAddresses) < 1 || len(raftAddresses) != len(httpAddresses) || *id < 0 || *id >= len(raftAddresses) {
		fmt.Fprintln(os.Stderr, "usage: lsmkv -id N -raft a,b,c -http a,b,c -dir PATH [-shards N] [-sync=false]")
		os.Exit(2)
	}

	hash := ring.Standard(*shardCount)
	replicas := map[string]*replica.Replica{}
	nodes := map[string]*raft.Node{}
	var transports []*raft.TCPTransport
	closeAll := func() {
		for _, transport := range transports {
			transport.Close()
		}
		for _, member := range replicas {
			member.Close()
		}
	}
	for _, name := range hash.Shards() {
		transport := raft.NewGroupTransport(name, *id, raftAddresses, 300*time.Millisecond)
		transports = append(transports, transport)
		member, err := replica.Open(*id, len(raftAddresses), filepath.Join(*dir, name), transport, raft.DefaultConfig(), replica.Options{
			Engine:   engine.Options{Sync: engineSync},
			SyncRaft: raftSync,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "open:", name, err)
			closeAll()
			os.Exit(1)
		}
		replicas[name] = member
		nodes[name] = member.Node()
	}

	raftListener, err := net.Listen("tcp", raftAddresses[*id])
	if err != nil {
		fmt.Fprintln(os.Stderr, "raft listen:", err)
		closeAll()
		os.Exit(1)
	}
	go raft.ServeGroups(raftListener, nodes)
	for _, member := range replicas {
		member.Start()
	}

	server := &http.Server{Addr: httpAddresses[*id], Handler: httpapi.NewHandler(hash, replicas, httpAddresses)}
	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintln(os.Stderr, "http:", err)
			os.Exit(1)
		}
	}()
	fmt.Fprintf(os.Stderr, "node %d: %d shard(s), raft on %s, http on %s, data in %s\n", *id, *shardCount, raftAddresses[*id], httpAddresses[*id], *dir)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	server.Shutdown(shutdown)
	raftListener.Close()
	closeAll()
	fmt.Fprintf(os.Stderr, "node %d: stopped\n", *id)
}
