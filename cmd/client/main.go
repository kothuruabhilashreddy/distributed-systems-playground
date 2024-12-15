package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/network"
	tpp "github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/proto"
	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/types"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Update the node live status
func updateNodeStatus(status string, nodeAdd string, state bool) error {
	conn, err := network.GetConnection(nodeAdd)
	if err != nil {
		// Wait until timeout is reached to trigger view change
		fmt.Println("Connection failed; need to initiate view change:", err)
		return err // Exit the goroutine if connection fails
	}
	defer conn.Close()

	client := tpp.NewTwoPhaseProtoClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	switch status {
	case "Byzantine":
		return nil
	case "Active":
		client.UpdateServerState(ctx, &tpp.State{State: state})
		return nil
	default:
		return fmt.Errorf("unknown status type: %s", status)
	}
}

// Create the clustered server map with peer info
func createClusteredServerMap(numClusters, numServersPerCluster, basePort int) (map[string]map[string]string, map[string]string) {
	clusteredServerMap := make(map[string]map[string]string)
	serverAddressMap := make(map[string]string)

	for i := 0; i < numClusters; i++ {
		clusterName := fmt.Sprintf("C%d", i+1)
		servers := make(map[string]string)
		for j := 0; j < numServersPerCluster; j++ {
			serverName := fmt.Sprintf("S%d", i*numServersPerCluster+j+1)
			serverAddress := fmt.Sprintf("localhost:%d", basePort+i*numServersPerCluster+j)
			servers[serverName] = serverAddress
			serverAddressMap[serverName] = serverAddress
		}
		clusteredServerMap[clusterName] = servers
	}
	return clusteredServerMap, serverAddressMap
}

func initiatePaxosTransaction(trx types.Transaction, address []string, senderCluster map[string]string, receiverCluster map[string]string, isCrossShard bool) (res bool, err error) {
	if !isCrossShard {
		conn, err := network.GetConnection(address[0])
		if err != nil {
			fmt.Println("Connection failed; need to initiate view change:", err)
			return false, err
		}
		defer conn.Close()
		client := tpp.NewTwoPhaseProtoClient(conn)

		req := &tpp.TransactionRequest{
			Sender:       trx.Sender,
			Receiver:     trx.Receiver,
			Amount:       trx.Amount,
			IsCrossShard: isCrossShard,
		}

		// Make the PerformTransaction gRPC call
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()

		res, err := client.PerformTransaction(ctx, req)
		if err != nil {
			log.Fatalf("Could not perform transaction: %v", err)
			return false, err
		}
		return res.Success, nil
	} else {
		var (
			conn1, conn2     *grpc.ClientConn
			client1, client2 tpp.TwoPhaseProtoClient
			err1, err2       error
			wg               sync.WaitGroup
			connectionMutex  sync.Mutex
		)

		// Context with timeout for gRPC calls
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()

		// Use WaitGroup to manage goroutines
		wg.Add(2)

		// Launch goroutines for connections
		go func() {
			defer wg.Done()
			connection, err := network.GetConnection(address[0])
			if err != nil {
				connectionMutex.Lock()
				err1 = err
				connectionMutex.Unlock()
				return
			}
			client := tpp.NewTwoPhaseProtoClient(connection) // Use the generated function to create the client
			connectionMutex.Lock()
			conn1 = connection
			client1 = client
			connectionMutex.Unlock()
		}()

		go func() {
			defer wg.Done()
			connection, err := network.GetConnection(address[1])
			if err != nil {
				connectionMutex.Lock()
				err2 = err
				connectionMutex.Unlock()
				return
			}
			client := tpp.NewTwoPhaseProtoClient(connection) // Use the generated function to create the client
			connectionMutex.Lock()
			conn2 = connection
			client2 = client
			connectionMutex.Unlock()
		}()

		// Wait for connections to complete
		wg.Wait()

		if err1 != nil || err2 != nil {
			fmt.Println("Connection failed;", err1, err2)
			return false, fmt.Errorf("connection errors: %v, %v", err1, err2)
		}

		defer conn1.Close()
		defer conn2.Close()

		// Transaction request
		req := &tpp.TransactionRequest{
			Sender:       trx.Sender,
			Receiver:     trx.Receiver,
			Amount:       trx.Amount,
			IsCrossShard: isCrossShard,
		}

		// Use another WaitGroup for gRPC calls
		var (
			res1, res2         *tpp.TransactionResponse
			grpcErr1, grpcErr2 error
		)
		wg.Add(2)

		go func() {
			defer wg.Done()
			response, err := client1.PerformTransaction(ctx, req)
			connectionMutex.Lock()
			res1 = response
			grpcErr1 = err
			connectionMutex.Unlock()
		}()

		go func() {
			defer wg.Done()
			response, err := client2.PerformTransaction(ctx, req)
			connectionMutex.Lock()
			res2 = response
			grpcErr2 = err
			connectionMutex.Unlock()
		}()

		// Wait for gRPC calls to complete
		wg.Wait()

		if grpcErr1 != nil || grpcErr2 != nil {
			log.Fatalf("Could not perform transaction: %v, %v", grpcErr1, grpcErr2)
			return false, fmt.Errorf("gRPC errors: %v, %v", grpcErr1, grpcErr2)
		}

		//fmt.Println("res1: ", res1, " res2: ", res2, "trnx:", req.Sender, " -> ", req.Receiver, " = ", req.Amount)
		// Handle the response
		if res1.Success && res2.Success {
			// commit call from client ******* Need to develop
			// pass transaction
			//fmt.Println("Cross Shard success, need to send call to servers again BN1: ", res1.BallotNumber, "BN2: ", res2.BallotNumber)
			for _, serAdd := range senderCluster {
				conn, err := network.GetConnection(serAdd)
				if err != nil {
					fmt.Println("Connection failed; need to initiate view change:", err)
					return false, err
				}
				defer conn.Close()
				client := tpp.NewTwoPhaseProtoClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				defer cancel()
				client.ClientCommit(ctx, &tpp.CommitState{
					State:         true,
					BallotNumber:  res1.BallotNumber,
					Accept_Server: res1.AcceptServer,
				})
			}
			for _, serAdd := range receiverCluster {
				conn, err := network.GetConnection(serAdd)
				if err != nil {
					fmt.Println("Connection failed; need to initiate view change:", err)
					return false, err
				}
				defer conn.Close()
				client := tpp.NewTwoPhaseProtoClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				defer cancel()
				client.ClientCommit(ctx, &tpp.CommitState{
					State:         true,
					BallotNumber:  res2.BallotNumber,
					Accept_Server: res2.AcceptServer,
				})
			}
			return true, nil
		} else {
			for _, serAdd := range senderCluster {
				conn, err := network.GetConnection(serAdd)
				if err != nil {
					fmt.Println("Connection failed; need to initiate view change:", err)
					return false, err
				}
				defer conn.Close()
				client := tpp.NewTwoPhaseProtoClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				defer cancel()
				client.ClientCommit(ctx, &tpp.CommitState{
					State:         false,
					BallotNumber:  res1.BallotNumber,
					Accept_Server: res1.AcceptServer,
				})
			}
			for _, serAdd := range receiverCluster {
				conn, err := network.GetConnection(serAdd)
				if err != nil {
					fmt.Println("Connection failed; need to initiate view change:", err)
					return false, err
				}
				defer conn.Close()
				client := tpp.NewTwoPhaseProtoClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				defer cancel()
				client.ClientCommit(ctx, &tpp.CommitState{
					State:         false,
					BallotNumber:  res2.BallotNumber,
					Accept_Server: res2.AcceptServer,
				})
			}
		}
	}
	return false, nil

}

func main() {
	numClusters, clusterSize, err := getClusterConfig()
	if err != nil {
		log.Fatalf("Error in input: %v\n", err)
	}

	sets, err := parseCSV("test.csv")
	if err != nil {
		fmt.Println("Error:", err)
		return
	}
	basePort := 8000

	// Create the clustered server map
	clusteredServerMap, serverAddressMap := createClusteredServerMap(numClusters, clusterSize, basePort)

	// Iterate through clusters and start each server
	for cluster, servers := range clusteredServerMap {
		// Collect peers for this cluster
		peers := []string{}
		for _, serverAddress := range servers {
			peers = append(peers, serverAddress)
		}

		for serverName, address := range servers {
			peerData, err := json.Marshal(peers)
			if err != nil {
				fmt.Println("error while converting to json")
			}

			cmd := exec.Command("cmd", "/C", "start", "cmd", "/K",
				fmt.Sprintf("cd /d %s && timeout /t 1 && go run ../server/main.go %s %s %s %s",
					"C:\\Users\\kothu\\OneDrive\\Documents\\golang\\2pc-kothuruabhilashreddy\\cmd\\server",
					serverName, address, cluster, string(peerData)))
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr

			if err := cmd.Start(); err != nil {
				fmt.Printf("Failed to start server %s: %v\n", serverName, err)
				continue
			}

			fmt.Printf("Server %s in %s started at %s\n", serverName, cluster, address)
		}

	}
	time.Sleep(10 * time.Second)
	var wg sync.WaitGroup
	var length = len(sets)
	var idx = 0
	for {
		fmt.Println("Select option")
		fmt.Println("1. Proceed to next set of transactions")
		fmt.Println("2. PrintBalance()")
		fmt.Println("3. PrintDatastore()")
		fmt.Println("0. Exit")

		// Read user input
		var input string
		fmt.Scanln(&input)

		// Convert input to integer
		num, err := strconv.Atoi(input)
		if err != nil {
			fmt.Println("Invalid input. Please enter a valid integer.")
			continue
		}

		// Switch case based on the input number
		switch num {
		case 1:
			// updating server state
			if idx >= length {
				fmt.Println("No further transaction sets available")
				continue
			}
			fmt.Println("Transaction set: ", idx+1)
			for server, address := range serverAddressMap {
				isActive := false
				for _, activeNode := range sets[idx].LiveServers {
					if server == activeNode {
						isActive = true
						break
					}
				}
				updateNodeStatus("Active", address, isActive)
			}

			for _, trx := range sets[idx].Transactions {
				wg.Add(1)
				go func(trx types.Transaction, LiveServers []string, ContactNodes []string) {
					//need to implement
					defer wg.Done()
					senderShard := fmt.Sprintf("C%d", (trx.Sender/1000)+1)
					receiverShard := fmt.Sprintf("C%d", (trx.Receiver/1000)+1)
					if senderShard == receiverShard {
						contactNode := sets[idx].ContactNodes[trx.Sender/1000]
						address := clusteredServerMap[senderShard][contactNode]
						res, err := initiatePaxosTransaction(trx, []string{address}, clusteredServerMap[senderShard], clusteredServerMap[receiverShard], false)
						if err != nil {
							// fmt.Println("Failed: ", trx.Sender, "->", trx.Receiver, "of Amount:", trx.Amount)
						} else {
							if res {
								// fmt.Println("Success: ", trx.Sender, "->", trx.Receiver, "of Amount:", trx.Amount)
							} else {
								// fmt.Println("Failed: ", trx.Sender, "->", trx.Receiver, "of Amount:", trx.Amount)
							}
						}
					} else {
						senderContactNode := sets[idx].ContactNodes[trx.Sender/1000]
						receiverContactNode := sets[idx].ContactNodes[trx.Receiver/1000]
						senderAddress := clusteredServerMap[senderShard][senderContactNode]
						receiverAddress := clusteredServerMap[receiverShard][receiverContactNode]
						res, err := initiatePaxosTransaction(trx, []string{senderAddress, receiverAddress}, clusteredServerMap[senderShard], clusteredServerMap[receiverShard], true)
						if err != nil {
							// fmt.Println("Failed: ", trx.Sender, "->", trx.Receiver, "of Amount:", trx.Amount)
						} else {
							if res {
								// fmt.Println("Success: ", trx.Sender, "->", trx.Receiver, "of Amount:", trx.Amount)
							} else {
								// fmt.Println("Failed: ", trx.Sender, "->", trx.Receiver, "of Amount:", trx.Amount)
							}
						}
					}
				}(trx, sets[idx].LiveServers, sets[idx].ContactNodes)
			}
			wg.Wait()
			idx = idx + 1

		case 2:
			fmt.Println("Input Data Item:")
			var dItem int64
			fmt.Scanln(&dItem)
			shard := fmt.Sprintf("C%d", (dItem/1000)+1)
			fmt.Println("     Server     ", dItem)
			// function to fetch the balances from all the servers in the cluster in which dataitem present
			for server, serAdd := range clusteredServerMap[shard] {
				conn, err := network.GetConnection(serAdd)
				if err != nil {
					fmt.Println("Connection failed; need to initiate view change:", err)
					continue
				}
				defer conn.Close()
				client := tpp.NewTwoPhaseProtoClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				defer cancel()
				balance, err := client.PrintBalance(ctx, &tpp.DataItem{
					DataItem: dItem,
				})
				if err != nil {
					fmt.Println("error fetching balance: ", err)
					continue
				}
				fmt.Println("     ", server, "     ", balance.Balance)
			}

		case 3:
			fmt.Println("     Server     ", "Datastore")
			for server, serAdd := range serverAddressMap {
				conn, err := network.GetConnection(serAdd)
				if err != nil {
					fmt.Println("Connection failed; need to initiate view change:", err)
					continue
				}
				client := tpp.NewTwoPhaseProtoClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				defer cancel()
				datarecords, err := client.PrintDataStore(ctx, &emptypb.Empty{})
				conn.Close()
				if err != nil {
					fmt.Println("error fetching balance: ", err)
					continue
				}
				fmt.Print("     ", server, "      DataStore")
				for _, record := range datarecords.Record {
					fmt.Print("[<", record.AcceptNumBN, " ", strings.TrimPrefix(record.AcceptNumServer, "S"), ">, ", record.TransactionStatus, " ( ", record.Sender, record.Receiver, record.Amount, " )] =>")
				}
				fmt.Println("")
			}

		case 0:
			fmt.Println("Exiting the program.")
			return // Exit the program
		default:
			fmt.Println("You entered an invalid option. Please enter positive numbers, or 0 to exit.")
		}
	}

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
		Sender:   parseInt64(strings.TrimSpace(parts[0])),
		Receiver: parseInt64(strings.TrimSpace(parts[1])),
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
