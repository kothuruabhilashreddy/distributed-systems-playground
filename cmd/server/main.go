package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"sync"

	tpp "github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/db"
	"github.com/F24-CSE535/2pc-kothuruabhilashreddy/types"
)

type PaxosState int

type Transaction struct {
	From   string
	To     string
	Amount int
}

type PreparePhaseResponse struct {
	Success              bool
	CombinedTransactions []*tpp.TransactionRequest
	ActivateCatchUp      bool
}

// type MainBlock struct {
// 	BallotNumber         int32
// 	CombinedTransactions []*pb.TransactionRequest
// }

// PrepareArgs defines the RPC arguments for the Prepare phase
type PrepareArgs struct {
	ProposalBallot int // Proposal number
}

// PrepareReply defines the RPC reply for the Prepare phase
type PrepareReply struct {
	AcceptedBallot    int           // The highest ballot number this acceptor has accepted
	AcceptedValue     interface{}   // The value associated with the accepted ballot
	ACK               bool          // Whether the prepare was accepted
	LocalTransactions []Transaction // Return current balance
}

// AcceptArgs defines the RPC arguments for the Accept phase
type AcceptArgs struct {
	ProposalBallot int         // Proposal number
	Value          interface{} // Value being proposed
}

// AcceptReply defines the RPC reply for the Accept phase
type AcceptReply struct {
	AcceptOK       bool // Whether the accept was successful
	CurrentBalance int  // Return current balance
}

// CommitArgs defines the RPC arguments for the Commit phase
type CommitArgs struct {
	ProposalBallot int
	Value          interface{}
}

// CommitReply defines the RPC reply for the Commit phase
type CommitReply struct {
	Committed bool
	Balance   int
}

type TwoPhaseServer struct {
	tpp.UnimplementedTwoPhaseProtoServer
	px *types.Server
	// Add other fields as necessary
}

func (s *TwoPhaseServer) fetchCatchupData(startBallot, endBallot int64) ([]*tpp.DataStore, error) {
	fmt.Println("checking values before quering start and end:", startBallot, endBallot)

	records, err := db.CatchUpDataStore(s.px.ID, startBallot, endBallot)

	if err != nil {
		return nil, fmt.Errorf("error iterating over rows: %v", err)
	}
	return records, nil
}

func (s *TwoPhaseServer) fetchWAHLRecord(ballotNumber int64, acceptServer string) (*tpp.WAHLStore, error) {
	fmt.Println("fetching record from wahl for BN:", ballotNumber, "acceptserver:", acceptServer)
	query := `
        SELECT BallotNumber, AcceptServer, Sender, Receiver, Amount, Status
        FROM WAHL
        WHERE BallotNumber = ? AND AcceptServer = ?`

	s.px.Mu.Lock()
	rows, err := s.px.DB.Query(query, ballotNumber, acceptServer)
	s.px.Mu.Unlock()
	if err != nil {
		fmt.Println("error1 fetching wahl record", err)
		return nil, fmt.Errorf("failed to query database: %v", err)
	}
	defer rows.Close()

	s.px.Mu.Lock()
	var record *tpp.WAHLStore
	s.px.Mu.Unlock()

	if rows.Next() {
		s.px.Mu.Lock()
		record = &tpp.WAHLStore{}
		s.px.Mu.Unlock()
		if err := rows.Scan(&record.BallotNumber, &record.AcceptServer, &record.Sender, &record.Receiver, &record.Amount, &record.Status); err != nil {
			fmt.Println("error2 fetching wahl record", err)
			return nil, fmt.Errorf("failed to scan row: %v", err)
		}
	}

	if rows.Next() {
		fmt.Println("error3 fetching wahl record", err)
		return nil, fmt.Errorf("expected only one record, but found multiple")
	}

	if record == nil {
		fmt.Println("No row found in wahl")
		return nil, fmt.Errorf("no record found for ballot number %d and accept server %s", ballotNumber, acceptServer)
	}
	fmt.Println("record fetching from wahl success: ", record.Sender, " -> ", record.Receiver, " = ", record.Amount)
	return record, nil
}

func (s *TwoPhaseServer) Prepare(ctx context.Context, req *tpp.PrepareRequest) (*tpp.PrepareResponse, error) {
	fmt.Println("got preapre request from ", req.ID, "with ballot number:", req.BallotNumber)
	fmt.Println("Current Ballot Number:", s.px.BallotNumber)
	//activeupdate
	if !s.px.IsActive {
		return nil, fmt.Errorf("server is not live")
	}

	prepareResponse := &tpp.PrepareResponse{}
	if s.px.BallotNumber < req.BallotNumber {
		s.px.Mu.Lock()
		s.px.BallotNumber = req.BallotNumber
		s.px.Mu.Unlock()
		if s.px.AcceptedNumBn == 0 {
			prepareResponse = &tpp.PrepareResponse{
				ACK: true,
			}
		} else {
			fmt.Println("Got Acc Num")
			prepareResponse = &tpp.PrepareResponse{
				ACK:               true,
				BallotNumber:      s.px.BallotNumber,
				AcceptedNumBn:     s.px.AcceptedNumBn,
				AcceptedNumServer: s.px.AcceptedNumServer,
				AcceptValue:       s.px.AcceptedVal,
			}
		}
		// s.px.currentBallot = prepareRequest.BallotNumber
	} else {
		// this is the place wher I fetch the datarecords wher ballot number in between s.px.BallotNumber and req.BallotNumber
		fmt.Println("Sending false as a prepare response actually with records between:", req.BallotNumber, " and ", s.px.BallotNumber)

		catchupData, err := s.fetchCatchupData(req.BallotNumber, s.px.BallotNumber)
		fmt.Println("Catchupdata length:", len(catchupData))
		prepareResponse = &tpp.PrepareResponse{
			ACK:          false,
			BallotNumber: s.px.BallotNumber,
			CatchUpData:  catchupData,
		}
		if err != nil {
			return nil, fmt.Errorf("catch up failed")
		}
		fmt.Printf("sending false for prepare phase request from server %s for ballot number request %d as my current ballot is %d \n", s.px.ID, req.BallotNumber, s.px.BallotNumber)
	}

	return prepareResponse, nil
}

func (s *TwoPhaseServer) Accept(ctx context.Context, req *tpp.AcceptRequest) (*tpp.AcceptResponse, error) {
	fmt.Println("Received accept phase for BN", req.BallotNumber)
	fmt.Println("Current BN:", s.px.BallotNumber)
	//activeupdate
	if !s.px.IsActive {
		return nil, fmt.Errorf("server is not live")
	}
	fmt.Printf("Accept phase enter request ballnumber: %d, from server %s, current accNum %d \n", req.BallotNumber, req.ID, s.px.AcceptedNumBn)

	// lock check
	isLocked, err := db.IsLocked(px.ID, req.Transaction.Sender, req.Transaction.Receiver)
	if err != nil {
		fmt.Printf("Error checking locks for server %s: %v \n", px.ID, err)
		return &tpp.AcceptResponse{ACK: false}, nil
	}

	if isLocked {
		fmt.Printf("Lock detected for sender %d or receiver %d in server %s \n", req.Transaction.Sender, req.Transaction.Receiver, px.ID)
		return &tpp.AcceptResponse{ACK: false}, nil
	}

	// balance check
	balanceAvailable, err := db.CheckSenderBalance(px.ID, req.Transaction.Sender, req.Transaction.Amount)
	if err != nil {
		fmt.Printf("DB error while checking balance at Sender %s: %v \n", px.ID, err)
		return &tpp.AcceptResponse{ACK: false}, nil
	}

	if !balanceAvailable {
		fmt.Printf("Insufficient balance at sender %d \n", req.Transaction.Sender)
		return &tpp.AcceptResponse{ACK: false}, nil
	}

	err = db.LockDataItems(px.ID, req.Transaction.Sender, req.Transaction.Receiver)
	if err != nil {
		fmt.Printf("DB error while locking to data items %d & %d, err: %v \n", req.Transaction.Sender, req.Transaction.Receiver, err)
		return &tpp.AcceptResponse{ACK: false}, nil
	}
	fmt.Printf("response for accept phase sent \n")
	s.px.Mu.Lock()
	defer s.px.Mu.Unlock()
	acceptRequest := &tpp.AcceptRequest{
		BallotNumber: req.BallotNumber,
		ID:           req.ID,
		Transaction:  req.Transaction,
	}
	// if s.px.AcceptedNumBn == 0 {
	// 	s.px.AcceptedNumBn = acceptRequest.BallotNumber
	// 	s.px.AcceptedNumServer = acceptRequest.ID
	// 	s.px.AcceptedVal = acceptRequest.Transaction
	// } else {
	// 	return &tpp.AcceptResponse{
	// 		ACK: false,
	// 	}, nil
	// }
	s.px.AcceptedNumBn = acceptRequest.BallotNumber
	s.px.AcceptedNumServer = acceptRequest.ID
	s.px.AcceptedVal = acceptRequest.Transaction
	return &tpp.AcceptResponse{
		ACK: true,
	}, nil

}

func (s *TwoPhaseServer) Commit(ctx context.Context, req *tpp.CommitRequest) (*emptypb.Empty, error) {
	fmt.Println("Received commit phase")
	fmt.Println("Current Data AcceptedNumBn:", req.AcceptedNumBn, " AcceptedNumServer: ", req.AcceptedNumServer, " Sender: ", req.AcceptedVal.Sender, " Receiver: ", req.AcceptedVal.Receiver, " Amount: ", req.AcceptedVal.Amount)
	//activeupdate
	if !s.px.IsActive {
		return &emptypb.Empty{}, nil
	}

	s.px.Mu.Lock()
	defer s.px.Mu.Unlock()

	if req.AcceptedVal.IsCrossShard {
		// update wahl table dont relase locks
		err := db.AddToWAHL(px.ID, req.AcceptedNumBn, req.AcceptedNumServer, px.AcceptedVal.Sender, px.AcceptedVal.Receiver, px.AcceptedVal.Amount, "P")
		if err != nil {
			fmt.Println("wahl table updation failed in commit phase")
			return nil, err
		}
		err = db.AddToDataStore(px.ID, req.AcceptedNumBn, req.AcceptedNumServer, "P", px.AcceptedVal.Sender, px.AcceptedVal.Receiver, px.AcceptedVal.Amount)
		if err != nil {
			fmt.Println("data record table updation failed in commit phase")
			return nil, err
		}
	} else {
		//update table, release locks
		err := db.CommitIntraShard(px.ID, req.AcceptedNumBn, req.AcceptedNumServer, req.AcceptedVal.Sender, req.AcceptedVal.Receiver, req.AcceptedVal.Amount)
		if err != nil {
			fmt.Println("datstore table updation failed in commit phase")
			return nil, err
		}
	}

	px.AcceptedNumBn = 0
	px.AcceptedNumServer = ""
	px.AcceptedVal = &tpp.TransactionRequest{}

	return &emptypb.Empty{}, nil
}

func (s *TwoPhaseServer) PerformTransaction(ctx context.Context, req *tpp.TransactionRequest) (*tpp.TransactionResponse, error) {
	if !s.px.IsActive {
		return &tpp.TransactionResponse{
			Success: false,
			Message: "server is not live",
		}, nil
	}

	// Create a new transaction from the request
	newTransaction := &tpp.TransactionRequest{
		Sender:       req.Sender,
		Receiver:     req.Receiver,
		Amount:       req.Amount,
		IsCrossShard: req.IsCrossShard,
	}

	// Add the transaction to the unexecuted queue
	if !req.IsCrossShard {
		s.px.IntraShardQueue = append(s.px.IntraShardQueue, newTransaction)
		fmt.Printf("Transaction from %d to %d for amount %d added to pending queue.\n", newTransaction.Sender, newTransaction.Receiver, newTransaction.Amount)
	} else {
		fmt.Println("A cross shard ", req.Sender, " -> ", req.Receiver, " = ", req.Amount, " started")
		resp, err := s.px.InitiatePaxosConsensus(newTransaction)
		if err != nil {
			return &tpp.TransactionResponse{
				Success:      false,
				BallotNumber: resp.BallotNumber,
				AcceptServer: s.px.ID,
				Message:      "Transaction failed",
			}, err
		}
		return &tpp.TransactionResponse{
			Success:      resp.ACK,
			BallotNumber: resp.BallotNumber,
			AcceptServer: s.px.ID,
			Message:      "True response for cross shard execution",
		}, nil
	}
	return &tpp.TransactionResponse{
		Success:      true,
		BallotNumber: s.px.BallotNumber,
		AcceptServer: s.px.ID,
		Message:      "Transaction added to pending queue",
	}, nil

}

func (s *TwoPhaseServer) ClientCommit(ctx context.Context, req *tpp.CommitState) (*emptypb.Empty, error) {
	fmt.Println("Client commit called State: ", req.State, " BN: ", req.BallotNumber, "Accept_Server", req.Accept_Server)
	// Check if the server is active
	if !s.px.IsActive {
		return nil, fmt.Errorf("server is not active")
	}
	WAHLData, err := s.fetchWAHLRecord(req.BallotNumber, req.Accept_Server)
	if err != nil {
		return nil, fmt.Errorf("failed to remove from WAHL: %v", err)
	}
	// Handle commit or rollback based on the `req.State`
	if req.State {
		fmt.Println("Commiting the record from wahl to data record")
		fmt.Println("WAHL record - Sender: ", WAHLData.Sender, " Receiver: ", WAHLData.Receiver, " Amount: ", WAHLData.Amount)
		err = db.RemoveFromWAHL(s.px.ID, req.BallotNumber, req.Accept_Server)
		if err != nil {
			return nil, fmt.Errorf("failed to remove from WAHL: %v", err)
		}

		err = db.AddToDataStore(s.px.ID, WAHLData.BallotNumber, WAHLData.AcceptServer, "C", WAHLData.Sender, WAHLData.Receiver, WAHLData.Amount) // Add data to the primary data store
		if err != nil {
			return nil, fmt.Errorf("failed to add to datastore: %v", err)
		}

		err = db.UpdateBalance(s.px.ID, WAHLData.Sender, WAHLData.Receiver, WAHLData.Amount) // Update the balance in the database
		if err != nil {
			return nil, fmt.Errorf("failed to update balance: %v", err)
		}

	}
	err = db.ReleaseLocks(s.px.ID, WAHLData.Sender, WAHLData.Receiver)
	fmt.Println("locks released...")
	if err != nil {
		return nil, fmt.Errorf("failed to release locks: %v", err)
	}
	// Return success
	return &emptypb.Empty{}, nil
}

func (s *TwoPhaseServer) PrintBalance(ctx context.Context, req *tpp.DataItem) (*tpp.BalanceResponse, error) {
	balance, err := db.PrintBalance(s.px.ID, req.DataItem)
	if err != nil {
		fmt.Println("error fetching balance: ", err)
	}
	return &tpp.BalanceResponse{
		Balance: balance,
	}, nil
}

func (s *TwoPhaseServer) PrintDataStore(ctx context.Context, req *emptypb.Empty) (*tpp.DataStoreRecords, error) {
	fmt.Println("Server getting called")
	dataRecords, err := db.FetchDataStore(s.px.ID)
	fmt.Println("Length:", len(dataRecords.Record))
	if err != nil {
		fmt.Println("error fetching balance: ", err)
	}
	return dataRecords, nil
}

func (s *TwoPhaseServer) UpdateServerState(_ context.Context, req *tpp.State) (*emptypb.Empty, error) {
	s.px.Mu.Lock()
	s.px.IsActive = req.State
	s.px.Mu.Unlock()
	return &emptypb.Empty{}, nil
}

func initializePaxosServer(px *types.Server) bool {
	grpcServer := grpc.NewServer()
	tpp.RegisterTwoPhaseProtoServer(grpcServer, &TwoPhaseServer{px: px})
	lis, err := net.Listen("tcp", px.Port)

	if err != nil {
		log.Fatalf("failed to listen: %v", err)
		return false
	}

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		} else {
			fmt.Println("Server: ", px.ID, "started....")
		}
	}()
	return true
}

func Make(serverName string, address string, cluster string, peers []string) *types.Server {
	server := &types.Server{
		ID:                 serverName,
		Peers:              peers,
		ClusterID:          cluster, // Assign reference to the cluster
		BallotNumber:       0,       // Initially, ballot number is 0
		AcceptedNumBn:      0,
		AcceptedNumServer:  "",                        // Initially, no proposal
		AcceptedVal:        &tpp.TransactionRequest{}, // No accepted proposal yet
		IntraShardQueue:    []*tpp.TransactionRequest{},
		LastCommittedBlock: 0,
		Port:               address,
		IsActive:           true,
		CurrentState:       "prepare",
		IsLocked:           make(map[int]*bool, 1000),
	}
	return server
}

var px *types.Server

func main() {
	var wg sync.WaitGroup
	serverName := os.Args[1]
	address := os.Args[2]
	cluster := os.Args[3]
	peerData := os.Args[4]
	fmt.Println("Server: ", serverName)
	var peers []string
	err := json.Unmarshal([]byte(peerData), &peers)
	if err != nil {
		fmt.Printf("Failed to parse peers: %v\n", err)
		return
	}
	px = Make(serverName, address, cluster, peers)
	db, err := db.InitDB(serverName, cluster)
	if err != nil {
		fmt.Println("Error while creating table", err)
	}
	px.DB = db

	if initializePaxosServer(px) {
		wg.Add(1)
		go px.ProcessPendingTransactions(&wg)
	}
	wg.Wait()
}
