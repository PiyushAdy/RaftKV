package main

import (
	"flag"
	"log"
	"net"
	"strings"

	"raftkv/pkg/kv"
	"raftkv/pkg/raft"
)

func main() {
	var c raft.Config
	flag.IntVar(&c.ID, "id", 0, "zero-based node ID")
	flag.StringVar(&c.Dir, "dir", "data", "exclusive node data directory")
	flag.IntVar(&c.SnapshotBytes, "snapshot-bytes", 65536, "compact above this log size (0 disables)")
	peers := flag.String("peers", "127.0.0.1:7000", "ordered, comma-separated peer addresses")
	listen := flag.String("listen", "", "bind address (defaults to own peer address)")
	flag.Parse()
	c.Peers = strings.Split(*peers, ",")
	if c.ID < 0 || c.ID >= len(c.Peers) {
		log.Fatal("ID outside peer list")
	}
	if *listen == "" {
		*listen = c.Peers[c.ID]
	}
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	s, g, err := kv.New(c)
	if err != nil {
		log.Fatal(err)
	}
	defer s.Raft.Kill()
	log.Fatal(g.Serve(l))
}
