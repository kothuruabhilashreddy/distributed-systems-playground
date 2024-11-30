package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/shard"
	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/types"
)

func initiateTransaction(tx types.Transaction, address string, wg *sync.WaitGroup) {
	// mu.Lock()
	// defer mu.Unlock()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Did not connect to server %s: %v", tx.Sender, err)
	}
	defer conn.Close()

	// Create the gRPC client
	client := pb.NewPaxosServiceClient(conn)

	if err != nil {
		return
	}
	// Prepare the transaction request
	req := &pb.TransactionRequest{
		TransactionId:  getUniqueTransactionID(),
		SenderServer:   tx.FromServer,
		ReceiverServer: tx.ToServer,
		Amount:         tx.Amount, // Define a helper to convert string to float
	}

	// Make the PerformTransaction gRPC call
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := client.PerformTransaction(ctx, req)
	if err != nil {
		log.Fatalf("Could not perform transaction: %v", err)
	}

	// Handle the response
	if res.Success {
		// fmt.Printf("Transaction from %s to %s of amount %d was successful\n", tx.FromServer, tx.ToServer, tx.Amount)
		// fmt.Printf("%s \n", res.Message)
	} else {
		fmt.Printf("Transaction from %s to %s failed: %s\n", tx.FromServer, tx.ToServer, res.Message)
	}
}

func main() {

	numClusters, clusterSize, err := getClusterConfig()
	if err != nil {
		log.Fatalf("Error in input: %v\n", err)
	}

	err = shard.InitClusters(numClusters, clusterSize)
	if err != nil {
		log.Fatalf("Error initializing clusters: %v\n", err)
	}
	sets, err := parseCSV("test.csv")
	if err != nil {
		fmt.Println("Error:", err)
		return
	}
	var wg sync.WaitGroup
	for _, set := range sets {
		// for _, server := se
		for _, trx := range set.Transactions {
			wg.Add(1)
			go func(trx types.Transaction, LiveServers []string, ContactNodes []string) {
				//need to implement
				defer wg.Done()
				SenderShard := shard.Servers[trx.Sender].ClusterID
				ReceiverShard := shard.Servers[trx.Receiver].ClusterID
				if SenderShard == ReceiverShard {
					ContactNode, _ := strconv.Atoi(strings.TrimPrefix(SenderShard, "C"))
					address := fmt.Sprintf(":%s", shard.Servers[ContactNodes[ContactNode]].Port)
					initiateTransaction(trx, address, &wg)
				}
			}(trx, set.LiveServers, set.ContactNodes)
		}
	}

	fmt.Println("System is ready. Awaiting next set of transactions.")
}

func getClusterConfig() (int, int, error) {
	var numClusters, clusterSize int
	fmt.Print("Enter the number of clusters: ")
	_, err := fmt.Scanln(&numClusters)
	if err != nil {
		return 0, 0, fmt.Errorf("error reading number of clusters: %v", err)
	}
	fmt.Print("Enter the number of servers per cluster: ")
	_, err = fmt.Scanln(&clusterSize)
	if err != nil {
		return 0, 0, fmt.Errorf("error reading number of servers per cluster: %v", err)
	}

	return numClusters, clusterSize, nil
}

func parseCSV(filename string) ([]types.Set, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	var sets []types.Set
	var currentSet *types.Set

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		// Start of a new set if the first field is a non-empty integer
		if record[0] != "" {
			if currentSet != nil {
				sets = append(sets, *currentSet)
			}
			currentSet = &types.Set{
				LiveServers:  parseList(record[2]),
				ContactNodes: parseList(record[3]),
			}
		}

		// Parse transaction
		if record[1] != "" {
			txn := parseTransaction(record[1])
			currentSet.Transactions = append(currentSet.Transactions, *txn)
		}
	}

	if currentSet != nil {
		sets = append(sets, *currentSet)
	}

	return sets, nil
}

func parseTransaction(s string) *types.Transaction {
	s = strings.Trim(s, "()")
	parts := strings.Split(s, ",")
	return &types.Transaction{
		Sender:   strings.TrimSpace(parts[0]),
		Receiver: strings.TrimSpace(parts[1]),
		Amount:   parseInt64(strings.TrimSpace(parts[2])),
	}
}

func parseList(s string) []string {
	s = strings.Trim(s, "[]")
	if s == "" {
		return []string{}
	}
	items := strings.Split(s, ",")
	for i := range items {
		items[i] = strings.TrimSpace(items[i])
	}
	return items
}

func parseInt64(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}
