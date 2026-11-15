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
	"github.com/TKManish/lsm-raft-kv/replica"
)

func main() {
	nodes := flag.String("nodes", "http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002", "comma separated http addresses of the group")
	wait := flag.Duration("wait", 20*time.Second, "how long to keep retrying")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}

	var clients []*httpapi.Client
	var servers []replica.Server
	for _, address := range strings.Split(*nodes, ",") {
		client := httpapi.NewClient(address, 3*time.Second)
		clients = append(clients, client)
		servers = append(servers, client)
	}

	if args[0] == "status" {
		for index, client := range clients {
			status, err := client.Status()
			if err != nil {
				fmt.Printf("node %d %s unreachable\n", index, client.Address())
				continue
			}
			fmt.Printf("node %d %s role=%s term=%d leader=%d commit=%d applied=%d\n", status.ID, client.Address(), status.Role, status.Term, status.Leader, status.CommitIndex, status.Applied)
		}
		return
	}

	var random [8]byte
	rand.Read(random[:])
	clerk := replica.NewClerk(servers, binary.BigEndian.Uint64(random[:]), *wait)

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
	fmt.Fprintln(os.Stderr, "usage: kvctl [-nodes a,b,c] put KEY VALUE | get KEY | delete KEY | append KEY VALUE | status")
	os.Exit(2)
}
