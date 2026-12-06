package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/domaingts/mygossip/gossip"
)

func main() {
	id := flag.String("id", "node-1", "the node ID")
	addr := flag.String("addr", "127.0.0.1:8001", "the addr to listen")
	seed := flag.String("seed", "", "the seed node's address")
	flag.Parse()

	node, err := gossip.NewNode(*id, *addr)
	if err != nil {
		log.Fatal(err)
	}
	node.Start()
	defer node.Stop()

	if *seed != "" {
		if err := node.Join(*seed); err != nil {
			log.Printf("Join failed: %v", err)
		}
	}

	go func() {
		for range time.Tick(5 * time.Second) {
			log.Printf("[%s] current cluster view: %+v", *id, node.Members())
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
}
