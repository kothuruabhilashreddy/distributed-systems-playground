package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"pbft/connection"
	"pbft/constants"
	pb "pbft/proto"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
)

type Set struct {
	Transactions   []*pb.Transaction
	LiveServers    []string
	ByzantineNodes []string
}

func parseCSV(filename string) ([]Set, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	var sets []Set
	var currentSet *Set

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
			currentSet = &Set{
				LiveServers:    parseList(record[2]),
				ByzantineNodes: parseList(record[3]),
			}
		}

		// Parse transaction
		if record[1] != "" {
			txn := parseTransaction(record[1])
			currentSet.Transactions = append(currentSet.Transactions, txn)
		}
	}

	if currentSet != nil {
		sets = append(sets, *currentSet)
	}

	return sets, nil
}

func parseTransaction(s string) *pb.Transaction {
	s = strings.Trim(s, "()")
	parts := strings.Split(s, ",")
	return &pb.Transaction{
		SenderServer:   strings.TrimSpace(parts[0]),
		ReceiverServer: strings.TrimSpace(parts[1]),
		Amount:         parseInt64(strings.TrimSpace(parts[2])),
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

// func parseInt(s string) int {
// 	n, _ := strconv.Atoi(s)
// 	return n
// }

func parseInt64(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func Make(set Set) *Client {
	client := &Client{
		viewNumber:     0,
		transactions:   set.Transactions,
		byzantineNodes: set.ByzantineNodes,
		liveServers:    set.LiveServers,
	}
	return client
}

type Client struct {
	viewNumber     int64
	transactions   []*pb.Transaction
	byzantineNodes []string
	liveServers    []string
}

type ClientDigest struct {
	Transaction *pb.Transaction
	ViewNumber  int64
}

func sendToLeaderWithTimeout(tx *pb.Transaction, viewNumber int64, timeout time.Duration) bool {
	serverRespCh := make(chan *pb.PbftResponse)
	var res *pb.PbftResponse // Declare the result variable here
	fmt.Printf("Received new transaction %s -> %s = %d with leader %s\n", tx.SenderServer, tx.ReceiverServer, tx.Amount, constants.Servers[viewNumber%7])
	go func() {
		conn, err := connection.GetConnection(constants.Servers[viewNumber%7])
		fmt.Printf("inside go %s -> %s = %d with leader %s\n", tx.SenderServer, tx.ReceiverServer, tx.Amount, constants.Servers[viewNumber%7])
		if err != nil {
			// Wait until timeout is reached to trigger view change
			fmt.Println("Connection failed; need to initiate view change:", err)
			return // Exit the goroutine if connection fails
		}
		defer conn.Close()

		client := pb.NewPBFTClient(conn)

		dataToDigest := ClientDigest{
			Transaction: tx,
			ViewNumber:  viewNumber,
		}
		digest := connection.CalculateDigest(dataToDigest)
		pbftRequest := &pb.PbftRequest{
			// Populate request fields as needed
			Transaction: tx,
			Timestamp:   timestamppb.Now(),
			Client:      tx.SenderServer,
			Digest:      digest,
		}
		// Make the PerformTransaction gRPC call
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		response, err := client.InitiatePbft(ctx, pbftRequest)
		if err != nil {
			fmt.Println("Could not perform transaction:", err)
			return
		}

		// Send the actual response to the channel
		serverRespCh <- response
	}()

	select {
	case res = <-serverRespCh:
		fmt.Printf("Received response for transaction %s -> %s = %d\n", tx.SenderServer, tx.ReceiverServer, tx.Amount)
		if res.Success {
			return true
		}
		// ****** server is failed clearly because of some reason
		return false

	case <-time.After(timeout):
		// *********  Timeout, initiating view change
		fmt.Printf("Timeout for transaction %s -> %s = %d. Taking alternate action.\n", tx.SenderServer, tx.ReceiverServer, tx.Amount)
		fmt.Println("View change call initiated from client to all servers...")
		// ******* Call for a view change for all the servers ****/
		return false
	}
}

func updateNodeStatus(status string, nodeID string, viewNumber int64, state bool) error {
	conn, err := connection.GetConnection(constants.Servers[viewNumber%7])
	if err != nil {
		// Wait until timeout is reached to trigger view change
		fmt.Println("Connection failed; need to initiate view change:", err)
		return // Exit the goroutine if connection fails
	}
	defer conn.Close()

	client := pb.NewPBFTClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()


	switch status {
	case "Byzantine":
		response, err := client.InitiatePbft(ctx, &pb.State{Success: state})
		return setByzantineStatus(nodeID, isLive)
	case "Active":
		response, err := client.UpdateServerState(ctx, &pb.State{Success: state})
		return setActiveStatus(nodeID, isLive)
	default:
		// If the status is unknown, return an error
		return fmt.Errorf("unknown status type: %s", status)
	}
}

func main() {
	sets, err := parseCSV("test.csv")
	if err != nil {
		fmt.Println("Error:", err)
		return
	}
	for _, set := range sets {
		// flushing data at client side and servere side need to done
		client := Make(set)
		fmt.Println(client.viewNumber)
		// *****need to flush servers data
		// rpc function to respective server to update servers state weather it is live/ dead
		// rpc function to update all byzantite server to dead
		for _, bNode : range set.byzantineNodes {
			updateNodeStatus("Byzantine", bNode, client.viewNumber, true)
		}
		for _,activeNodes: range set.LiveServers {
			updateNodeStatus("Active", bNode, client.viewNumber, true)
		}
		index := 0
		for index < len(set.Transactions) {
			tx := set.Transactions[index]
			resp := sendToLeaderWithTimeout(tx, client.viewNumber, 10*time.Second)
			if resp {
				fmt.Printf("transaction from %s is success\n", tx.SenderServer)
			}
			if resp {
				index++
			}
		}
	}

}
