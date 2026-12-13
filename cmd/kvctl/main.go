package main

import (
	"crypto/rand"
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/TKManish/lsm-raft-kv/httpapi"
	"github.com/TKManish/lsm-raft-kv/ring"
)

func main() {
	nodes := flag.String("nodes", "http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002", "comma separated http addresses of the group")
	shards := flag.Int("shards", 1, "number of shards the cluster was started with")
	wait := flag.Duration("wait", 20*time.Second, "how long to keep retrying")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}

	addresses := strings.Split(*nodes, ",")

	if args[0] == "status" {
		for _, name := range ring.ShardNames(*shards) {
			for index, address := range addresses {
				client := httpapi.NewClient(address, 3*time.Second)
				status, err := client.StatusOf(name)
				if err != nil {
					fmt.Printf("%s node %d %s unreachable\n", name, index, address)
					continue
				}
				fmt.Printf("%s node %d %s role=%s term=%d leader=%d commit=%d applied=%d\n", name, status.ID, address, status.Role, status.Term, status.Leader, status.CommitIndex, status.Applied)
			}
		}
		return
	}

	var random [8]byte
	rand.Read(random[:])
	clerk, err := httpapi.NewRouter(addresses, *shards, binary.BigEndian.Uint64(random[:]), 3*time.Second, *wait)
	check(err)

	switch {
	case args[0] == "put" && len(args) == 3:
		check(clerk.Put([]byte(args[1]), []byte(args[2])))
	case args[0] == "append" && len(args) == 3:
		check(clerk.Append([]byte(args[1]), []byte(args[2])))
	case args[0] == "delete" && len(args) == 2:
		check(clerk.Delete([]byte(args[1])))
	case args[0] == "get" && len(args) == 2:
		value, found, err := clerk.Get([]byte(args[1]))
		check(err)
		if !found {
			fmt.Fprintln(os.Stderr, "not found")
			os.Exit(1)
		}
		fmt.Println(string(value))
	default:
		usage()
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kvctl [-nodes a,b,c] [-shards N] put KEY VALUE | get KEY | delete KEY | append KEY VALUE | status")
	os.Exit(2)
}
