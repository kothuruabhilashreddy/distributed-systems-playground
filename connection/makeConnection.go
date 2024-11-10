package connection

import (
	"fmt"
	"pbft/constants"
	pb "pbft/proto"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var connections = make(map[string]*grpc.ClientConn)
var mu sync.Mutex

func GetConnection(serverID string) (*grpc.ClientConn, error) {
	mu.Lock()
	defer mu.Unlock()

	// Check if connection already exists
	if conn, ok := connections[serverID]; ok {
		return conn, nil
	}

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

	// Store connection in the map
	connections[serverID] = conn
	return conn, nil
}

func CalculateDigest(message *pb.Transaction) string {
	return "hello"
}
