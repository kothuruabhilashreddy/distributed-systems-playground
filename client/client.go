package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"fmt"
	"log"
	"os"
	pb "rpc/proto"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
)

type Transaction struct {
	FromServer string
	ToServer   string
	Amount     int64
}

type Set struct {
	Transactions []Transaction
	LiveServers  []string
}

func getUniqueTransactionID() string {
	return uuid.New().String() // Returns a unique UUID string
}

func readCSV(filename string) ([]Set, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("could not open file: %v", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("could not read csv: %v", err)
	}
	var sets []Set
	var currentSet *Set

	// Skip the header line
	if len(records) > 0 {
		records = records[1:] // Remove the first record (header)
	}

	for _, record := range records {
		if len(record) == 0 {
			continue // Skip empty lines
		}

		// Check if the first column has a set number (indicating a new set)
		if record[0] != "" {
			// If we encounter a new set and currentSet is not nil, append it to sets
			if currentSet != nil {
				sets = append(sets, *currentSet)
			}

			// Create a new Set
			currentSet = &Set{
				LiveServers: parseLiveServers(record[2]), // Parse live servers from the third column
			}
		}

		// Parse the transaction if the second column has a transaction
		if len(record) > 1 && record[1] != "" {
			transactionStr := strings.Trim(record[1], "\"")
			parts := strings.Split(strings.Trim(transactionStr, "()"), ",")
			if len(parts) == 3 {
				amount, err := strconv.ParseInt(strings.TrimSpace(parts[2]), 10, 64)
				if err == nil { // Check if parsing was successful
					currentSet.Transactions = append(currentSet.Transactions, Transaction{
						FromServer: strings.TrimSpace(parts[0]),
						ToServer:   strings.TrimSpace(parts[1]),
						Amount:     amount,
					})
				}
			}
		}
	}

	// Append the last set if exists
	if currentSet != nil {
		sets = append(sets, *currentSet)
	}

	return sets, nil
}

func parseLiveServers(liveServersStr string) []string {
	// Remove brackets and split the string into a slice
	liveServersStr = strings.Trim(liveServersStr, "[]")
	return strings.Split(liveServersStr, ",")
}

var mu sync.Mutex

// , wg *sync.WaitGroup
func initiateTransaction(tx Transaction, wg *sync.WaitGroup) {
	defer wg.Done()
	mu.Lock()
	defer mu.Unlock()
	defer func() {
		if r := recover(); r != nil {
			fmt.Printf("Recovered in initiateTransaction: %v\n", r)
		}
	}()

	fmt.Printf("initiating transaction \n")

	address := getServerAddress(tx.FromServer)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Did not connect to server %s: %v", tx.FromServer, err)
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
		fmt.Printf("Transaction from %s to %s of amount %d was successful\n", tx.FromServer, tx.ToServer, tx.Amount)
		fmt.Printf("%s \n", res.Message)
	} else {
		fmt.Printf("Transaction from %s to %s failed: %s\n", tx.FromServer, tx.ToServer, res.Message)
	}
}

func printBalance(server string) int64 {
	address := getServerAddress(server)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Did not connect to server %s: %v", server, err)
	}
	defer conn.Close()

	// Create the gRPC client
	client := pb.NewPaxosServiceClient(conn)

	// Make the PerformTransaction gRPC call
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	res, err := client.GetBalance(ctx, &emptypb.Empty{})
	if err != nil {
		log.Fatalf("Could not perform transaction: %v", err)
	}
	return res.Balance
}

func getServerAddress(server string) string {
	switch server {
	case "S1":
		return "localhost:5001"
	case "S2":
		return "localhost:5002"
	case "S3":
		return "localhost:5003"
	case "S4":
		return "localhost:5004"
	case "S5":
		return "localhost:5005"
	default:
		return ""
	}
}

func printAllBalances() {
	fmt.Printf("Bal S1:  %d\t", printBalance("S1"))
	fmt.Printf("Bal S2:  %d\t", printBalance("S2"))
	fmt.Printf("Bal S3:  %d\t", printBalance("S3"))
	fmt.Printf("Bal S4:  %d\t", printBalance("S4"))
	fmt.Printf("Bal S5:  %d\n", printBalance("S5"))

}

func updateServerState(server string, state bool) {
	fmt.Printf("Updating server %s to %t function started \n", server, state)
	address := getServerAddress(server)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Did not connect to server %s: %v", server, err)
	}
	defer conn.Close()

	// Create the gRPC client
	client := pb.NewPaxosServiceClient(conn)

	// Make the PerformTransaction gRPC call
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stateUpdateRequest := &pb.StateUpdateRequest{
		State: state,
	}
	client.UpdateServerState(ctx, stateUpdateRequest)
	fmt.Printf("State update for server %s to %t  \n", server, state)

}

func main() {
	// Load transactions and servers from CSV file
	filename := "transactions.csv" // CSV file with transaction sets
	sets, err := readCSV(filename)
	if err != nil {
		log.Fatalf("Error reading CSV file: %v", err)
	}

	serverSet := []string{"S1", "S2", "S3", "S4", "S5"}

	// Keep track of the current set being processed
	currentSetIndex := 0
	totalSets := len(sets)

	// Loop until all sets have been processed
	for {
		set := sets[currentSetIndex] // Get the current set

		fmt.Printf("\n-- Processing Set %d with live servers: %v --\n", currentSetIndex+1, set.LiveServers)

		// Infinite loop to keep asking for user input for the current set
		// Display menu options
		reader := bufio.NewReader(os.Stdin)
		fmt.Println("\nSelect an action:")
		fmt.Println("1 - Begin Transaction set")
		fmt.Println("2 - PrintBalance")
		fmt.Println("3 - PrintLog")
		fmt.Println("4 - PrintDB")
		fmt.Println("5 - Performance")
		fmt.Println("6 - Print Client Balance")

		// Read user input
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Println("Error reading input:", err)
			continue
		}

		// Clean up the input
		input = strings.TrimSpace(input)

		// Convert input to integer
		option, err := strconv.Atoi(input)
		if err != nil || (option < 1 || option > 3) {
			fmt.Println("Select option between 1 and 6")
			continue
		}

		// Perform action based on input
		switch option {
		case 1:
			// Begin transaction set
			fmt.Printf("Entered case 1 with live servers %v \n", set.LiveServers)
			var wg sync.WaitGroup
			currentSetIndex++

			for _, server := range serverSet {
				isAlive := false
				for _, liveServer := range set.LiveServers {
					// Trim any potential spaces and compare
					if strings.TrimSpace(server) == strings.TrimSpace(liveServer) {
						isAlive = true
						break
					}
				}
				updateServerState(server, isAlive)
			}

			// Process each transaction in the current set
			for _, tx := range set.Transactions {
				fmt.Printf("Transaction %s -> %s -> %d initiated\n", tx.FromServer, tx.ToServer, tx.Amount)
				wg.Add(1)
				go initiateTransaction(tx, &wg)
			}

			// Wait for all goroutines to finish
			wg.Wait()
			fmt.Printf("Finished processing Set %d\n", currentSetIndex+1)

		case 2:
			// Show balances
			printAllBalances()

		case 3:
			for _, server := range serverSet {
				address := getServerAddress(server)
				conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					log.Fatalf("Did not connect to server %s: %v", server, err)
				}
				defer conn.Close()

				// Create the gRPC client
				client := pb.NewPaxosServiceClient(conn)

				// Make the PerformTransaction gRPC call
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				stateUpdateRequest := &pb.GetLocalLogsRequest{
					Server: server,
				}
				client.GetLocalLogs(ctx, stateUpdateRequest)
			}
		}

		// Check if all sets have been processed
		if currentSetIndex >= totalSets {
			break // Break out of the outer loop once all sets are processed
		}
	}

	// Allow the user to show the balance one last time before terminating
	fmt.Println("\nAll sets have been processed.")
	fmt.Println("Final balance")

	// Read user input

	printAllBalances()

	fmt.Println("Exiting. All sets have been processed.")
}
