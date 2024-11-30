package shard

import (
	"fmt"
	"strconv"
	"sync"

	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/db"
	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/network"
	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/types"
)

// Global map to store all clusters by their ID
var Clusters = make(map[string]*types.Cluster)

// Global map to store all servers by their unique server ID
var Servers = make(map[string]*types.Server)

// InitClusters initializes clusters and servers based on the number of clusters and servers per cluster
func InitClusters(numClusters, clusterSize int) error {
	var wg sync.WaitGroup

	// Loop through the number of clusters
	for i := 1; i <= numClusters; i++ {
		// Initialize a new cluster
		cluster := &types.Cluster{
			ID:      "C" + strconv.Itoa(i),
			Servers: make([]*types.Server, 0), // Empty server slice
		}

		// Loop through the number of servers in each cluster
		for j := 1; j <= clusterSize; j++ {
			// Create a unique server ID
			serverID := "S" + strconv.Itoa((i-1)*clusterSize+j)
			// Assign a unique port
			port := string(5000 + (i-1)*clusterSize + j)

			// Create the server and associate it with the cluster
			server := &types.Server{
				ID:                 serverID,
				ClusterID:          cluster.ID,                            // Assign reference to the cluster
				BallotNumber:       0,                                     // Initially, ballot number is 0
				AcceptedNum:        0,                                     // Initially, no proposal
				AcceptedVal:        types.ProposalID{Number: 0, Value: 0}, // No accepted proposal yet
				IntraShardQueue:    []types.Transaction{},
				LastCommittedBlock: 0,
				Port:               port,
				IsActive:           false,
				CurrentState:       "prepare",
				IsLocked:           make(map[int]*bool, 1000),
			}

			// Create a new SQLite database for the server (if not exists)
			db, err := db.InitDB(serverID)
			if err != nil {
				return err
			}
			server.DB = db
			Servers[serverID] = server
			cluster.Servers = append(cluster.Servers, server)
			wg.Add(1)
			go func(s *types.Server) {
				defer wg.Done()
				fmt.Printf("Created Server: %s, Port: %s, Cluster: %s\n", s.ID, s.Port, s.ClusterID)
				network.StartServerListener(s)
			}(server)
		}

		Clusters[cluster.ID] = cluster
		fmt.Printf("Cluster %s has %d servers.\n", cluster.ID, clusterSize)
	}

	wg.Wait()

	return nil
}
