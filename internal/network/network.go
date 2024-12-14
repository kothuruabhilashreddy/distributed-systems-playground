// /internal/network/network.go

package network

import (
	"fmt"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// startServerListener starts the server's listener on the assigned port
func StartServerListener(port string) {
	address := fmt.Sprintf(":%s", port)

	ln, err := net.Listen("tcp", address)
	if err != nil {
		// handle error
		fmt.Println("Error starting listener:", err)
		return
	}
	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			// handle error
			fmt.Println("Error accepting connection:", err, conn)
			continue
		}
		// fmt.Printf("Server %s is listening...\n", server.ID)
		// Handle the connection (implement communication logic here)
	}
}

var mu sync.Mutex

func GetConnection(serverAddr string) (*grpc.ClientConn, error) {
	mu.Lock()
	defer mu.Unlock()
	// conn, err := net.Dial("tcp", serverAddr)
	conn, err := grpc.NewClient(serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to server %s: %v", serverAddr, err)
	}
	// Store connection in the map
	// connections[serverID] = conn
	return conn, nil
}
