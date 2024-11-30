package main

import (
	"fmt"
	"log"
)

func main() {
	// Step 1: Start server and initialize Paxos protocol
	err := paxos.StartPaxosProtocol()
	if err != nil {
		log.Fatalf("Error starting Paxos: %v\n", err)
	}

	// Step 2: Manage shards and transactions
	err = shard.ManageShards()
	if err != nil {
		log.Fatalf("Error managing shards: %v\n", err)
	}

	// Server is running and waiting for transactions
	fmt.Println("Server is running and ready to process transactions.")
}
