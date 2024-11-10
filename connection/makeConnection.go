package connection

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"pbft/constants"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var mu sync.Mutex

func GetConnection(serverID string) (*grpc.ClientConn, error) {
	mu.Lock()
	defer mu.Unlock()

	// Check if connection already exists
	// if conn, ok := connections[serverID]; ok {
	// 	return conn, nil
	// }

	// Establish a new connection
	serverAddr, exists := constants.ServerMap[serverID]
	if !exists {
		return nil, fmt.Errorf("server with ID %s not found", serverID)
	}
	// conn, err := net.Dial("tcp", serverAddr)
	conn, err := grpc.NewClient(serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to server %s: %v", serverID, err)
	}
	fmt.Println("tried to make connection")
	// Store connection in the map
	// connections[serverID] = conn
	return conn, nil
}

func CalculateDigest(message interface{}) []byte {
	messageData, err := json.Marshal(message)
	if err != nil {
		log.Fatalf("Failed to marshal transaction data: %v", err)
	}

	// Calculate the SHA-256 hash of the transaction data
	hash := sha256.New()
	hash.Write(messageData)
	digest := hash.Sum(nil)

	return digest
}

func CalculateSignature(server string, digest string) string {
	return "signature"
}
