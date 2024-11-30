// /internal/network/network.go

package network

import (
	"fmt"
	"net"

	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/types"
)

// startServerListener starts the server's listener on the assigned port
func StartServerListener(server *types.Server) {
	address := fmt.Sprintf(":%s", server.Port)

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
		fmt.Printf("Server %s is listening...\n", server.ID)
		// Handle the connection (implement communication logic here)
	}
}
