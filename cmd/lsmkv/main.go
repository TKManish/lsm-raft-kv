package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/TKManish/lsm-raft-kv/engine"
	"github.com/TKManish/lsm-raft-kv/httpapi"
	"github.com/TKManish/lsm-raft-kv/raft"
	"github.com/TKManish/lsm-raft-kv/replica"
)

func main() {
	id := flag.Int("id", 0, "index of this node in the -raft list")
	raftList := flag.String("raft", "", "comma separated raft addresses of every node in the group")
	httpList := flag.String("http", "", "comma separated http addresses of every node in the group")
	dir := flag.String("dir", "", "directory for this node's data")
	durable := flag.Bool("sync", true, "fsync every write")
	flag.Parse()

	raftAddresses := strings.Split(*raftList, ",")
	httpAddresses := strings.Split(*httpList, ",")
	if *dir == "" || len(raftAddresses) < 1 || len(raftAddresses) != len(httpAddresses) || *id < 0 || *id >= len(raftAddresses) {
		fmt.Fprintln(os.Stderr, "usage: lsmkv -id N -raft a,b,c -http a,b,c -dir PATH [-sync=false]")
		os.Exit(2)
	}

	transport := raft.NewTCPTransport(*id, raftAddresses, 300*time.Millisecond)
	node, err := replica.Open(*id, len(raftAddresses), *dir, transport, raft.DefaultConfig(), replica.Options{
		Engine:   engine.Options{Sync: *durable},
		SyncRaft: *durable,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}

	raftListener, err := net.Listen("tcp", raftAddresses[*id])
	if err != nil {
		fmt.Fprintln(os.Stderr, "raft listen:", err)
		os.Exit(1)
	}
	go raft.Serve(raftListener, node.Node())
	node.Start()

	server := &http.Server{Addr: httpAddresses[*id], Handler: httpapi.NewHandler(node, httpAddresses)}
	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintln(os.Stderr, "http:", err)
			os.Exit(1)
		}
	}()
	fmt.Fprintf(os.Stderr, "node %d: raft on %s, http on %s, data in %s\n", *id, raftAddresses[*id], httpAddresses[*id], *dir)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	server.Shutdown(shutdown)
	raftListener.Close()
	transport.Close()
	node.Close()
	fmt.Fprintf(os.Stderr, "node %d: stopped\n", *id)
}
