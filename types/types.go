package types

import "database/sql"

type Transaction struct {
	Sender   string
	Receiver string
	Amount   int64
}

type ProposalID struct {
	Number int64
	Value  int64
}

// Server represents a single server in a cluster
type Server struct {
	ID                 string
	ClusterID          string
	BallotNumber       int64
	AcceptedNum        int64      // Proposal ID for Paxos transactions
	AcceptedVal        ProposalID // Accepted proposal by the server
	IntraShardQueue    []Transaction
	LastCommittedBlock int64
	Port               string // Port assigned to the server
	IsActive           bool
	CurrentState       string  // State of the server in the Paxos phases (e.g., "prepare", "accept", "learn")
	DB                 *sql.DB // SQLite DB connection for the server
	IsLocked           map[int]*bool
}

// Cluster represents a group of servers
type Cluster struct {
	ID      string    // Unique identifier for the cluster (e.g., "C1", "C2")
	Servers []*Server // List of servers in this cluster
}

type Set struct {
	Transactions []Transaction
	LiveServers  []string
	ContactNodes []string
}
