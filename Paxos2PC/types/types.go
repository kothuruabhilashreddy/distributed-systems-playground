package types

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"time"

	db "github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/db"
	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/network"
	tpp "github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/proto"
)

type Transaction struct {
	Sender   int64
	Receiver int64
	Amount   int64
}

type PaxosResponse struct {
	ACK          bool
	BallotNumber int64
	AcceptServer string
}

type PreparePhaseResponse struct {
	Success      bool
	BallotNumber int64
	CatchUpData  []*tpp.DataStore
	transaction  *tpp.TransactionRequest
}

// Server represents a single server in a cluster
type Server struct {
	Mu                 sync.Mutex
	ID                 string
	Peers              []string
	ClusterID          string
	BallotNumber       int64
	AcceptedNumBn      int64
	AcceptedNumServer  string                  // Proposal ID for Paxos transactions
	AcceptedVal        *tpp.TransactionRequest // Accepted proposal by the server
	IntraShardQueue    []*tpp.TransactionRequest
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

func (px *Server) insertCatchUpRecord(record *tpp.DataStore) error {
	// Create the SQL statement to insert the record into the DataStore table
	fmt.Println("Inserting catch up record")
	query := `
    INSERT INTO DataStore (AcceptNumBN, AcceptNumServer, TransactionStatus, Sender, Receiver, Amount)
    VALUES (?, ?, ?, ?, ?, ?)
    `

	// Execute the query with the values from the record
	_, err := px.DB.Exec(query, record.AcceptNumBN, record.AcceptNumServer, record.TransactionStatus,
		record.Sender, record.Receiver, record.Amount, record.BallotNumber)
	if err != nil {
		return fmt.Errorf("failed to insert catch-up record: %w", err)
	}

	return nil
}

func (px *Server) activeCatchUp(prepareSuccess PreparePhaseResponse) {
	fmt.Printf("Server enter to catch up function.... \n")

	px.BallotNumber = prepareSuccess.BallotNumber
	fmt.Println("Catch up data:", len(prepareSuccess.CatchUpData))
	for _, record := range prepareSuccess.CatchUpData {
		print("Catching trnx of sender: ", record.Sender)
		if record.TransactionStatus == "C" {
			err := db.CatchUpBalance(px.ID, int64(record.Sender), int64(record.Receiver), int64(record.Amount))
			if err != nil {
				fmt.Printf("Error updating balance during catch-up record: %v\n", err)
				continue
			}
		}
		err := px.insertCatchUpRecord(record)
		if err != nil {
			fmt.Printf("Error inserting catch-up record: %v\n", err)
			continue
		}
		fmt.Printf("Inserted catch-up record: %+v\n", record)
	}
}

// wg *sync.WaitGroup
func (px *Server) ProcessPendingTransactions(wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		if len(px.IntraShardQueue) > 0 {
			px.Mu.Lock()
			transaction := px.IntraShardQueue[0]
			px.IntraShardQueue = px.IntraShardQueue[1:]
			px.Mu.Unlock()
			fmt.Printf("Processing transaction from %d to %d for amount %d\n", transaction.Sender, transaction.Receiver, transaction.Amount)
			_, err := px.InitiatePaxosConsensus(transaction)
			if err != nil {
				fmt.Println("Transaction failed")
			}
		}
		time.Sleep(1 * time.Second)
	}
}

func (px *Server) InitiatePaxosConsensus(transaction *tpp.TransactionRequest) (resp PaxosResponse, err error) {

	px.Mu.Lock()
	defer px.Mu.Unlock()
	px.BallotNumber = px.BallotNumber + 1
	serverBN := px.BallotNumber
	prepareSuccess := px.sendPreparePhase(transaction, serverBN)
	if !prepareSuccess.Success {
		if prepareSuccess.CatchUpData != nil || px.BallotNumber <= prepareSuccess.BallotNumber {
			px.activeCatchUp(prepareSuccess)
			px.BallotNumber = px.BallotNumber + 1
			serverBN := px.BallotNumber
			prepareSuccess := px.sendPreparePhase(transaction, serverBN)
			if !prepareSuccess.Success {
				return PaxosResponse{
					ACK:          false,
					BallotNumber: serverBN,
					AcceptServer: px.ID,
				}, nil
			}
		} else {
			log.Printf("Prepare phase of server %s failed\n", px.ID)
			return PaxosResponse{
				ACK:          false,
				BallotNumber: serverBN,
				AcceptServer: px.ID}, nil
		}
	}
	fmt.Printf("Server %s completed prepare phase\n", px.ID)
	// Phase 2: Accept phase

	fmt.Printf("Server %s initiating paxos accept phase \n", px.ID)
	acceptSuccess := px.sendAcceptPhase(prepareSuccess)
	if !acceptSuccess.ACK {
		log.Println("Accept phase failed of server", px.ID, "failed")
		return PaxosResponse{
			ACK:          false,
			BallotNumber: serverBN,
			AcceptServer: px.ID}, nil
	}
	fmt.Printf("Accept phase for server %s completed \n", px.ID)

	// Phase 3: Commit phase
	fmt.Printf("Server %s initiating paxos commit phase \n", px.ID)
	res, err := px.sendCommitPhase(acceptSuccess)
	if err != nil {
		fmt.Println("Error after commit phase:", err)
		return PaxosResponse{
			ACK:          false,
			BallotNumber: serverBN,
			AcceptServer: px.ID}, nil
	}
	return PaxosResponse{
		ACK:          res,
		BallotNumber: serverBN,
		AcceptServer: px.ID}, nil
}

// Phase 1: Prepare phase
func (px *Server) sendPreparePhase(transaction *tpp.TransactionRequest, currentBallot int64) PreparePhaseResponse {
	fmt.Printf("Sending prepare phase from %s trnx: %d -> %d = %d \n", px.ID, transaction.Sender, transaction.Receiver, transaction.Amount)
	quorum := (len(px.Peers) / 2) + 1
	prepareSuccessCount := 1
	highestBN := px.BallotNumber
	catchUpData := []*tpp.DataStore{}
	fmt.Println("Entered prepare phase")
	for _, peer := range px.Peers {
		if peer == px.Port {
			continue
		}
		conn, err := network.GetConnection(peer)
		if err != nil {
			fmt.Println("Connection failed; need to initiate view change:", err)
			return PreparePhaseResponse{
				Success: false,
			}
		}
		defer conn.Close()

		client := tpp.NewTwoPhaseProtoClient(conn)

		prepareRequest := &tpp.PrepareRequest{
			BallotNumber: currentBallot,
			ID:           px.ID,
		}

		// Make the PerformTransaction gRPC call
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()

		prepareReply, err := client.Prepare(ctx, prepareRequest)

		if err != nil {
			fmt.Println("Got an error for prepare reply")
			fmt.Errorf("Prepare request to peer %s failed: %v", peer, err)
			continue
		}

		if prepareReply.ACK {
			fmt.Printf("got prepare reply response to %s with local tramsactions \n", px.ID)
			prepareSuccessCount++
			if prepareReply.AcceptedNumBn != 0 {
				// This is basically the peer has something which is not yet commit
				// Need to pass the commit call again with this data to all servers.
			} else {

			}
		}
		if !prepareReply.ACK {
			fmt.Printf("got false response for prepare reply to %s  \n", px.ID)
			// here we need to call the catch up to make sure the leader has the latest data
			fmt.Println("Check before catchup 1. PR_BN: ", prepareReply.BallotNumber, " 2. PX_BN: ", px.BallotNumber, " 3. HBN: ", highestBN)
			if prepareReply.BallotNumber >= currentBallot && highestBN <= prepareReply.BallotNumber {
				fmt.Printf("Entering Catchup updation of BN from %d to %d  \n", currentBallot, prepareReply.BallotNumber)

				highestBN = prepareReply.BallotNumber
				catchUpData = prepareReply.CatchUpData
			}
		}

	}
	if prepareSuccessCount >= quorum {
		return PreparePhaseResponse{
			Success:      true,
			BallotNumber: highestBN,
			transaction:  transaction,
		}
	} else {
		prepareResponse := &PreparePhaseResponse{
			Success:      false,
			BallotNumber: highestBN,
			CatchUpData:  catchUpData,
			transaction:  transaction,
		}
		return *prepareResponse
	}

}

// Phase 2: Accept phase
func (px *Server) sendAcceptPhase(prepareSuccess PreparePhaseResponse) tpp.AcceptResponse {
	fmt.Println("Sending accept phase for tnx ", prepareSuccess.transaction.Sender, " -> ", prepareSuccess.transaction.Receiver, " ServerBN ", prepareSuccess.BallotNumber, "with BN: ", prepareSuccess.BallotNumber)
	// px.outgoingRPCCount += 1
	quorum := (len(px.Peers) / 2) + 1 // Majority quorum
	acceptSuccessCount := 1

	// check lock for data items
	// check balance in server for data item
	fmt.Println("checking sender balance of trns:", prepareSuccess.transaction.Sender, prepareSuccess.transaction.Receiver, prepareSuccess.transaction.Amount)
	balanceAvailable, err := db.CheckSenderBalance(px.ID, prepareSuccess.transaction.Sender, prepareSuccess.transaction.Amount)
	if err != nil {
		log.Printf("DB error while checking balance at Sender %s: %v", px.ID, err)
		return tpp.AcceptResponse{ACK: false}
	}

	if !balanceAvailable {
		log.Printf("Insufficient balance at sender %d", prepareSuccess.transaction.Sender)
		return tpp.AcceptResponse{ACK: false}
	}
	fmt.Println("checking locks of trns:", prepareSuccess.transaction.Sender, prepareSuccess.transaction.Receiver, prepareSuccess.transaction.Amount)
	isLocked, err := db.IsLocked(px.ID, prepareSuccess.transaction.Sender, prepareSuccess.transaction.Receiver)
	if err != nil {
		log.Printf("Error checking locks for server %s: %v", px.ID, err)
		return tpp.AcceptResponse{ACK: false}
	}

	if isLocked {
		log.Printf("Lock detected for sender %d or receiver %d in server %s", prepareSuccess.transaction.Sender, prepareSuccess.transaction.Receiver, px.ID)
		return tpp.AcceptResponse{ACK: false}
	}
	fmt.Println("Locking data items of trns:", prepareSuccess.transaction.Sender, prepareSuccess.transaction.Receiver, prepareSuccess.transaction.Amount)
	err = db.LockDataItems(px.ID, prepareSuccess.transaction.Sender, prepareSuccess.transaction.Receiver)
	if err != nil {
		log.Printf("DB error while locking to data items %d & %d, err: %v", prepareSuccess.transaction.Sender, prepareSuccess.transaction.Receiver, err)
		return tpp.AcceptResponse{ACK: false}
	}

	px.AcceptedNumBn = prepareSuccess.BallotNumber
	px.AcceptedNumServer = px.ID
	px.AcceptedVal = prepareSuccess.transaction

	acceptRequest := &tpp.AcceptRequest{
		BallotNumber: prepareSuccess.BallotNumber,
		ID:           px.ID,
		Transaction:  prepareSuccess.transaction,
	}

	for _, peer := range px.Peers {
		if peer == px.Port {
			continue
		}

		conn, err := network.GetConnection(peer)
		if err != nil {
			fmt.Println("Connection failed; need to initiate view change:", err)
			continue
		}
		defer conn.Close()

		client := tpp.NewTwoPhaseProtoClient(conn)

		// Create the PaxosRequest for the Prepare phase
		// Send the Prepare gRPC request

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		acceptReply, err := client.Accept(ctx, acceptRequest)

		if err != nil {
			fmt.Printf("Accept request to peer %s failed: %v \n", peer, err)
			continue
		}
		if acceptReply.ACK {
			acceptSuccessCount++
		}
	}
	if acceptSuccessCount >= quorum {
		fmt.Println("Accept PHASE Success")
	}
	// Return true if quorum is reached
	return tpp.AcceptResponse{
		ACK:               acceptSuccessCount >= quorum,
		AcceptNumBn:       prepareSuccess.BallotNumber,
		AcceptedNumServer: px.ID,
		AcceptedVal:       prepareSuccess.transaction,
	}
}

// Phase 3: Commit phase
func (px *Server) sendCommitPhase(acceptSuccess tpp.AcceptResponse) (res bool, err error) {
	fmt.Printf("Commit phase started for trx %d -> %d = %d with ballot number %d and server number %s \n", acceptSuccess.AcceptedVal.Sender, acceptSuccess.AcceptedVal.Receiver, acceptSuccess.AcceptedVal.Amount, acceptSuccess.AcceptNumBn, acceptSuccess.AcceptedNumServer)
	if acceptSuccess.AcceptedVal.IsCrossShard {
		// update wahl table dont relase locks
		fmt.Printf("Adding to wahl %d -> %d = %d with ballot number %d and server number %s \n", acceptSuccess.AcceptedVal.Sender, acceptSuccess.AcceptedVal.Receiver, acceptSuccess.AcceptedVal.Amount, acceptSuccess.AcceptNumBn, acceptSuccess.AcceptedNumServer)
		err := db.AddToWAHL(px.ID, acceptSuccess.AcceptNumBn, acceptSuccess.AcceptedNumServer, acceptSuccess.AcceptedVal.Sender, acceptSuccess.AcceptedVal.Receiver, acceptSuccess.AcceptedVal.Amount, "P")
		if err != nil {
			fmt.Println("wahl table updation failed in commit phase")
			return false, err
		}
		err = db.AddToDataStore(px.ID, acceptSuccess.AcceptNumBn, acceptSuccess.AcceptedNumServer, "P", acceptSuccess.AcceptedVal.Sender, acceptSuccess.AcceptedVal.Receiver, acceptSuccess.AcceptedVal.Amount)
		if err != nil {
			fmt.Println("datastore table updation failed in commit phase")
			return false, err
		}
	} else {
		//update table, release locks
		fmt.Println("This is intra shard:", acceptSuccess.AcceptNumBn, acceptSuccess.AcceptedNumServer, acceptSuccess.AcceptedVal.Sender, acceptSuccess.AcceptedVal.Receiver, acceptSuccess.AcceptedVal.Amount, acceptSuccess.AcceptNumBn, acceptSuccess.AcceptedNumServer, "so adding into datastore")
		err := db.CommitIntraShard(px.ID, acceptSuccess.AcceptNumBn, acceptSuccess.AcceptedNumServer, acceptSuccess.AcceptedVal.Sender, acceptSuccess.AcceptedVal.Receiver, acceptSuccess.AcceptedVal.Amount)
		if err != nil {
			fmt.Println("table updation failed in commit phase")
			return false, err
		}
	}
	var wg sync.WaitGroup
	for _, peer := range px.Peers {
		if peer == px.Port {
			continue
		}

		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			conn, err := network.GetConnection(peer)
			if err != nil {
				fmt.Println("Connection failed; need to initiate view change:", err)
				return
			}
			defer conn.Close()

			client := tpp.NewTwoPhaseProtoClient(conn)

			commitRequest := &tpp.CommitRequest{
				AcceptedVal:       acceptSuccess.AcceptedVal,
				AcceptedNumBn:     acceptSuccess.AcceptNumBn,
				AcceptedNumServer: acceptSuccess.AcceptedNumServer,
			}

			// Make the PerformTransaction gRPC call
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			_, err = client.Commit(ctx, commitRequest)

			if err != nil {
				fmt.Printf("Commit request to peer %s failed: %v \n", peer, err)
				return
			}

		}(peer)
	}

	wg.Wait() // Wait for all goroutines to complete
	px.AcceptedNumBn = 0
	px.AcceptedNumServer = ""
	px.AcceptedVal = &tpp.TransactionRequest{}
	return true, nil
}
