package main

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/csv"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"pbft/connection"
	"pbft/constants"
	pb "pbft/proto"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Set struct {
	Transactions   []*pb.Transaction
	LiveServers    []string
	ByzantineNodes []string
}

type pbftServer struct {
	pb.UnimplementedPBFTServer
	cx *Client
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
	viewNumber           int64
	transactions         []*pb.Transaction
	byzantineNodes       []string
	liveServers          []string
	currentTransaction   *pb.Transaction
	transactionTimeStamp *timestamppb.Timestamp
	privateKey           *rsa.PrivateKey
}

type ClientDigest struct {
	Transaction *pb.Transaction
	Timestamp   *timestamppb.Timestamp
	Client      string
	ViewNumber  int64
}

type Success struct {
	success bool
}

func initializePbftClient(port string, c *Client) bool {
	fmt.Println("trying to connect to the server")
	grpcServer := grpc.NewServer()
	pb.RegisterPBFTServer(grpcServer, &pbftServer{cx: c})
	lis, err := net.Listen("tcp", port)

	if err != nil {
		log.Fatalf("failed to listen: %v", err)
		return false
	}
	fmt.Printf("Server is listening on port %s\n", port)
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()
	return true
}

func signRequest(digest []byte, privateKey *rsa.PrivateKey) ([]byte, error) {
	hashed := sha256.Sum256(digest) // Hash the digest (ensure it's consistent)
	return rsa.SignPKCS1v15(rand.Reader, privateKey, crypto.SHA256, hashed[:])
}

var viewlogs []*pb.PbftRequest
var viewNum int64 = 0

func (s *pbftServer) SubscribeViewChange(ctx context.Context, req *pb.PbftRequest) (*emptypb.Empty, error) {
	//fmt.Println("View now changes to: ", req.ViewNumber)
	if viewNum < req.ViewNumber {
		viewNum = req.ViewNumber
	}
	viewlogs = append(viewlogs, req)
	return nil, nil
}

func (c *Client) notifyReplicasofFailure() {
	var wg sync.WaitGroup
	// timeoutCh := time.After(5 * time.Second)
	// successCount := 1
	for _, node := range constants.Servers {
		if node == constants.Servers[c.viewNumber%7] {
			continue
		}
		wg.Add(1)
		go func(peerServer string) {
			defer wg.Done()
			conn, err := connection.GetConnection(peerServer)
			if err != nil {
				fmt.Printf("Error connecting to peer %s: %v\n", peerServer, err)
				return
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			request := &pb.PbftRequest{
				Transaction: c.currentTransaction,
				ViewNumber:  c.viewNumber,
				Timestamp:   c.transactionTimeStamp,
			}

			client.InitiateRelay(ctx, request)
		}(node)
	}

	go func() {
		wg.Wait()
	}()

}

func savePrivateKeyToFile(fileName string, privateKey *rsa.PrivateKey) error {
	// Open or create the file to store the private key
	file, err := os.Create(fileName)
	if err != nil {
		return fmt.Errorf("failed to create private key file: %v", err)
	}
	defer file.Close()

	// Marshal the private key into DER format
	privBytes := x509.MarshalPKCS1PrivateKey(privateKey)

	// Write the private key to the file in PEM format
	err = pem.Encode(file, &pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: privBytes,
	})
	if err != nil {
		return fmt.Errorf("failed to write private key to file: %v", err)
	}

	return nil
}

func savePublicKeyToFile(fileName string, publicKey *rsa.PublicKey) error {
	publicKeyFile, err := os.Create(fileName)
	if err != nil {
		return fmt.Errorf("error creating public key file: %v", err)
	}
	defer publicKeyFile.Close()

	// Marshal public key to PEM format
	pubASN1, err := x509.MarshalPKIXPublicKey(publicKey)
	if err != nil {
		return fmt.Errorf("error marshaling public key: %v", err)
	}

	// Write the public key in PEM format to the file
	err = pem.Encode(publicKeyFile, &pem.Block{Type: "PUBLIC KEY", Bytes: pubASN1})
	if err != nil {
		return fmt.Errorf("error writing public key to file: %v", err)
	}
	return nil
}

func GenerateKeyPair(bits int, serverName string) (*rsa.PrivateKey, error) {
	// Generate the key pair
	privateKey, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		return nil, fmt.Errorf("error generating key pair: %v", err)
	}

	publicKey := &privateKey.PublicKey

	// Save private key to file securely
	privateKeyFileName := fmt.Sprintf("%s_private_key.pem", serverName)
	err = os.Remove(privateKeyFileName)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("failed to remove private key file: %v", err)
	}
	err = savePrivateKeyToFile(privateKeyFileName, privateKey)
	if err != nil {
		return nil, err
	}

	// Save the public key to the public keys file
	publicKeyFileName := fmt.Sprintf("%s_public_key.pem", serverName)
	err = os.Remove(publicKeyFileName)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("failed to remove public key file: %v", err)
	}
	err = savePublicKeyToFile(publicKeyFileName, publicKey)
	if err != nil {
		return nil, err
	}

	return privateKey, nil
}

func (c *Client) sendToLeaderWithTimeout(timeout time.Duration, viewNumber int64) bool {
	serverRespCh := make(chan *pb.PbftResponse)
	var res *pb.PbftResponse
	go func() {
		//fmt.Println("Sending the transaction to view:", viewNumber)
		conn, err := connection.GetConnection(constants.Servers[viewNumber%7])
		if err != nil {
			fmt.Println("Connection failed; need to initiate view change:", err)
			return
		}
		defer conn.Close()

		client := pb.NewPBFTClient(conn)

		dataToDigest := ClientDigest{
			Transaction: c.currentTransaction,
			Timestamp:   c.transactionTimeStamp,
			Client:      c.currentTransaction.SenderServer,
			ViewNumber:  c.viewNumber,
		}
		digest := connection.CalculateDigest(dataToDigest)
		signature, err := signRequest(digest, c.privateKey)
		if err != nil {
			fmt.Println("Error signing request:", err)
			return
		}

		pbftRequest := &pb.PbftRequest{
			// Populate request fields as needed
			Transaction: c.currentTransaction,
			Timestamp:   c.transactionTimeStamp,
			Client:      c.currentTransaction.SenderServer,
			Digest:      digest,
			Signature:   signature,
			ViewNumber:  c.viewNumber,
		}
		// Make the PerformTransaction gRPC call
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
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
		if res.Success {
			return true
		}
		// ****** server is failed clearly because of insuffcient balance
		return false

	case <-time.After(timeout):
		// *********  Timeout, initiating view change
		return false
	}
}

func updateNodeStatus(status string, nodeID string, state bool) error {
	conn, err := connection.GetConnection(nodeID)
	if err != nil {
		// Wait until timeout is reached to trigger view change
		fmt.Println("Connection failed; need to initiate view change:", err)
		return err // Exit the goroutine if connection fails
	}
	defer conn.Close()

	client := pb.NewPBFTClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	switch status {
	case "Byzantine":
		client.UpdateByzantineServer(ctx, &pb.State{State: state})
		return nil
	case "Active":
		client.UpdateServerState(ctx, &pb.State{State: state})
		return nil
	default:
		return fmt.Errorf("unknown status type: %s", status)
	}
}

func flushServerData(server string) {
	conn, err := connection.GetConnection(server)
	if err != nil {
		// Wait until timeout is reached to trigger view change
		fmt.Println("Flushing server data failed", err)
		return
	}
	defer conn.Close()

	client := pb.NewPBFTClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client.FlushServerData(ctx, &emptypb.Empty{})
}

func main() {
	sets, err := parseCSV("test.csv")
	if err != nil {
		fmt.Println("Error:", err)
		return
	}
	clientPrivateKey, err := GenerateKeyPair(2048, "C")
	if err != nil {
		fmt.Println("Error:", err)
		return
	}
	go func() {
		initializePbftClient("localhost:5008", &Client{})
	}()
	var length = len(sets)
	var idx = 0
	for {
		fmt.Println("Select option")
		fmt.Println("1. Proceed to next set of transactions")
		fmt.Println("2. PrintBalance()")
		fmt.Println("3. PrintStatus()")
		fmt.Println("4. PrintLogs()")
		fmt.Println("5. PrintView()")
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
			if idx >= length {
				fmt.Println("No further transaction sets available")
				continue
			}
			fmt.Println("Transaction set: ", idx+1)
			// flushing data at client side and servere side need to done
			client := Make(sets[idx])
			client.privateKey = clientPrivateKey
			viewlogs = []*pb.PbftRequest{}
			viewNum = 0
			for _, server := range constants.Servers {
				flushServerData(server)
			}
			for _, bNode := range sets[idx].ByzantineNodes {
				updateNodeStatus("Byzantine", bNode, true)
			}
			for _, activeNode := range sets[idx].LiveServers {
				updateNodeStatus("Active", activeNode, true)
			}
			index := 0
			const (
				consensusTimeout = 4 * time.Second
				totalTimeout     = 6 * time.Second
			)
			for index < len(sets[idx].Transactions) {
				client.currentTransaction = sets[idx].Transactions[index]
				transactionStartTime := timestamppb.Now()
				for {
					if time.Since(transactionStartTime.AsTime()) > totalTimeout {
						//fmt.Printf("Transaction timeout exceeded for %s to %s. Skipping transaction.\n", client.currentTransaction.SenderServer, client.currentTransaction.ReceiverServer)
						break
					}

					client.transactionTimeStamp = transactionStartTime
					client.viewNumber = viewNum
					resp := client.sendToLeaderWithTimeout(consensusTimeout, client.viewNumber)

					if resp {
						//fmt.Printf("Transaction from %s to %s is successful.\n", client.currentTransaction.SenderServer, client.currentTransaction.ReceiverServer)
						break
					}

					//fmt.Println("Consensus failed or no response. Initiating view change...")

					// oldView := client.viewNumber
					client.notifyReplicasofFailure()

					time.Sleep(2 * time.Second)

					// if oldView < client.viewNumber {
					// 	fmt.Println("View change successful. Retrying transaction...")
					// 	continue
					// } else {
					// 	fmt.Println("View change failed. Skipping transaction.")
					// 	break
					// }
				}
				index++
			}
			idx++
		case 2:
			for _, server := range constants.Servers {
				fmt.Print(server, ":	")
				conn, err := connection.GetConnection(server)
				if err != nil {
					fmt.Printf("Error connecting to peer %s: %v\n", server, err)
					return
				}
				defer conn.Close()

				client := pb.NewPBFTClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()

				resp, err := client.CheckClientsBalance(ctx, &emptypb.Empty{})
				for _, client := range resp.BalanceArray {
					fmt.Print(client.Balance, "	")
				}
				fmt.Println("")
			}
		case 3:
			fmt.Println("Print Status")
			sqno := 0
			for idx != 0 && sqno < len(sets[idx-1].Transactions) {
				fmt.Print("PrintStatus(", sqno+1, ")	")
				for _, server := range constants.Servers {
					conn, err := connection.GetConnection(server)
					if err != nil {
						fmt.Printf("Error connecting to peer %s: %v\n", server, err)
						return
					}
					defer conn.Close()

					client := pb.NewPBFTClient(conn)
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()

					resp, err := client.DisplayServerState(ctx, &pb.Server{SeqId: int64(sqno + 1)})
					if err != nil {
						fmt.Println("Failed connecting to server", err)
					}
					if len(resp.Status) == 0 {
						fmt.Print("X", "	")
					} else {
						fmt.Print(resp.Status, "	")
					}

				}
				fmt.Println("")
				sqno++
			}
		case 4:
			fmt.Println("Print Logs")
			sqno := 0
			for idx != 0 && sqno < len(sets[idx-1].Transactions) {
				fmt.Println("Sequence Number: ", sqno+1)
				for _, server := range constants.Servers {
					fmt.Println(server, ": ")
					conn, err := connection.GetConnection(server)
					if err != nil {
						fmt.Printf("Error connecting to peer %s: %v\n", server, err)
						return
					}
					defer conn.Close()

					client := pb.NewPBFTClient(conn)
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()

					resp, err := client.DisplayServerState(ctx, &pb.Server{SeqId: int64(sqno + 1)})
					if err != nil {
						fmt.Println("Failed connecting to server", err)
					}
					// fmt.Println(resp)
					if resp.Transaction != nil {
						fmt.Println(resp.Transaction.SenderServer, " => ", resp.Transaction.ReceiverServer, " = ", resp.Transaction.Amount)
						fmt.Println("PrePrepare Responses:")
						for _, ppresp := range resp.PrePrepareResponses {
							fmt.Println("Resp Message: ", ppresp.Success, "Server: ", ppresp.ServerID)
						}
						fmt.Println("Prepare Responses:")
						for _, presp := range resp.PrepareResponses {
							fmt.Println("Resp Message: ", presp.Success, "Server: ", presp.ServerID)
						}
						fmt.Println("Commit Responses:")
						for _, cresp := range resp.PrepareResponses {
							fmt.Println("Resp Message: ", cresp.Success, "Server: ", cresp.ServerID)
						}
					}

				}
				fmt.Println("")
				sqno++
			}
		case 5:
			fmt.Println("Print Viewlogs")
			for _, vlog := range viewlogs {
				println("Server Requested View Change: ", vlog.Server, "View Number: ", vlog.ViewNumber, " ", vlog.Transaction.SenderServer, " -> ", vlog.Transaction.ReceiverServer, " = ", vlog.Transaction.Amount)
			}

		case 0:
			fmt.Println("Exiting the program.")
			return
		default:
			fmt.Println("You entered an invalid option. Please enter positive numbers, or 0 to exit.")
		}

	}

}
