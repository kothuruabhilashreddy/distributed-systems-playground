package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/ioutil"
	"log"
	"net"
	"os"
	"pbft/connection"
	"pbft/constants"
	pb "pbft/proto"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type PrePrepareRequestDigest struct {
	Transaction *pb.Transaction        `json:"transaction"`
	SequenceNo  int64                  `json:"sequenceNo"`
	Timestamp   *timestamppb.Timestamp `json:"timeStamp"`
}

type PublicKeyEntry struct {
	ServerName string         `json:"server_name"`
	PublicKey  *rsa.PublicKey `json:"public_key"`
}

type pbftServer struct {
	pb.UnimplementedPBFTServer
	px *Server
}

type SuccessMessage struct {
	Success bool
}

type SequenceBlock struct {
	viewNo              int64
	transaction         *pb.Transaction
	digest              []byte
	status              string
	prePrepareResponses []*pb.PrePrepareResponse
	prepareResponses    []*pb.PrepareResponse
	commitResponses     []*pb.CommitResponse
	timestamp           time.Time
}

type ViewBlock struct {
	currentLeader string
	viewChangeLog map[int64][]string
	viewTimestamp time.Time
}

type AccountBlock struct {
	balance int64
}

type Server struct {
	mu                sync.Mutex
	peers             []string
	me                string
	privateKey        *rsa.PrivateKey
	isActive          bool
	isByzantine       bool
	isInViewChange    bool
	lastUpdatedView   int64
	viewChangeCount   map[int64]int64
	currentView       int64
	currentSequenceNo int64
	sequenceHash      map[int64]*pb.SequenceBlock
	viewHash          map[int64]ViewBlock
	accountHash       map[string]AccountBlock
	transactionOrder  map[string]bool
	pastDigests       map[string]bool
	phaseTimeouts     map[string]time.Duration
}

func (s *pbftServer) FlushServerData(_ context.Context, req *emptypb.Empty) (*emptypb.Empty, error) {

	s.px = makeServer(constants.Servers, s.px.me, s.px.privateKey)
	return &emptypb.Empty{}, nil
}

func (s *pbftServer) NewView(_ context.Context, req *pb.PbftRequest) (*emptypb.Empty, error) {
	s.px.mu.Lock()
	s.px.currentView = req.ViewNumber
	s.px.isInViewChange = false
	s.px.mu.Unlock()
	return nil, nil
}

func (s *pbftServer) ViewChange(_ context.Context, req *pb.PbftRequest) (*emptypb.Empty, error) {
	if !s.px.isActive {
		fmt.Println("Server is not active in view change phase")
		return nil, fmt.Errorf("server is not live")
	}
	s.px.mu.Lock()
	if _, exists := s.px.viewChangeCount[req.ViewNumber]; !exists {
		s.px.viewChangeCount[req.ViewNumber] = 1
	}
	s.px.viewChangeCount[req.ViewNumber]++
	s.px.mu.Unlock()
	fmt.Println("View Change function incremented:", s.px.viewChangeCount[req.ViewNumber], req.ViewNumber, s.px.isByzantine)
	if s.px.viewChangeCount[req.ViewNumber] >= 2*int64(constants.F) {
		if s.px.me == constants.Servers[req.ViewNumber%7] && !s.px.isByzantine {
			fmt.Println("***********server initiating the new view and view number initiated:", s.px.me, req.ViewNumber)
			var wg sync.WaitGroup
			for _, server := range constants.Servers {
				if server == s.px.me {
					s.px.currentView = req.ViewNumber
					continue
				}
				wg.Add(1)
				go func(server string) {
					defer wg.Done()
					conn, err := connection.GetConnection(server)
					if err != nil {
						fmt.Printf("initiatePrePreparePhase - Error connecting to peer %s: %v\n", server, err)
						return
					}
					defer conn.Close()

					client := pb.NewPBFTClient(conn)
					ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
					defer cancel()

					client.NewView(ctx, req)
				}(server)
			}

			go func() {
				wg.Wait()
			}()
			clientID := "C"
			conn, err := connection.GetConnection(clientID)
			if err != nil {
				return nil, err
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			client.SubscribeViewChange(ctx, req)

		}
	}
	return nil, nil
}

func (s *pbftServer) InitiateRelay(_ context.Context, req *pb.PbftRequest) (*emptypb.Empty, error) {
	if !s.px.isActive {
		fmt.Println("Server is not active")
		return nil, fmt.Errorf("server is not live")
	}
	fmt.Println("Server is sending relay meesage for view number", s.px.me, req.Transaction.SenderServer, req.Transaction.ReceiverServer)
	s.px.mu.Lock()
	s.px.isInViewChange = true
	var updatedView int64
	fmt.Println("Initialized updatedview to xero:", updatedView, "for tx", req.Transaction.SenderServer, req.Transaction.ReceiverServer)
	if s.px.currentView >= s.px.lastUpdatedView {
		updatedView = s.px.currentView + 1
	} else {
		updatedView = s.px.lastUpdatedView + 1
	}
	s.px.lastUpdatedView = updatedView
	if _, exists := s.px.viewChangeCount[updatedView]; !exists {
		s.px.viewChangeCount[updatedView] = 0
	}
	s.px.viewChangeCount[updatedView]++
	s.px.mu.Unlock()

	var wg sync.WaitGroup
	for _, server := range constants.Servers {
		if server == s.px.me {
			continue
		}
		wg.Add(1)
		go func(server string) {
			defer wg.Done()
			conn, err := connection.GetConnection(server)
			if err != nil {
				fmt.Printf("initiatePrePreparePhase - Error connecting to peer %s: %v\n", server, err)
				return
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			client.ViewChange(ctx, &pb.PbftRequest{
				ViewNumber:  updatedView,
				Transaction: req.Transaction,
				Timestamp:   req.Timestamp,
				Server:      s.px.me,
			})
		}(server)
	}

	go func() {
		wg.Wait()
	}()
	return nil, nil
}

func (s *pbftServer) CheckClientsBalance(_ context.Context, req *emptypb.Empty) (*pb.ClientsBalance, error) {
	clientsBalances := &pb.ClientsBalance{}
	for _, client := range constants.Clients {
		account := s.px.accountHash[client]
		clientBalance := &pb.Balance{
			Client:  client,
			Balance: account.balance,
		}
		clientsBalances.BalanceArray = append(clientsBalances.BalanceArray, clientBalance)
	}
	return clientsBalances, nil
}

func (s *pbftServer) DisplayServerState(_ context.Context, req *pb.Server) (*pb.SequenceBlock, error) {
	return s.px.sequenceHash[req.SeqId], nil
}

func (s *pbftServer) UpdateServerState(_ context.Context, req *pb.State) (*emptypb.Empty, error) {
	s.px.isActive = req.State
	return &emptypb.Empty{}, nil
}

func (s *pbftServer) UpdateByzantineServer(_ context.Context, req *pb.State) (*emptypb.Empty, error) {
	s.px.isByzantine = req.State
	return &emptypb.Empty{}, nil
}

func (s *pbftServer) PrePreparePhase(ctx context.Context, req *pb.PrePrepareRequest) (*pb.PrePrepareResponse, error) {
	fmt.Println("PrePreparePhase - Received Pre-Prepare Request")
	fmt.Println("Sequence Number and VN:", req.SeqNumber, req.ViewNumber)

	if !s.px.isActive {
		fmt.Println("PrePreparePhase - Server is not active")
		return nil, fmt.Errorf("server is not live")
	}

	s.px.mu.Lock()
	timeStampKey := fmt.Sprintf("%s_%s_%d_%v",
		req.Transaction.SenderServer,
		req.Transaction.ReceiverServer,
		req.Transaction.Amount,
		req.Timestamp,
	)
	if _, exists := s.px.transactionOrder[timeStampKey]; !exists {
		fmt.Println("New transaction this is key not found before")
		s.px.transactionOrder[timeStampKey] = true
	}
	s.px.mu.Unlock()
	if s.px.currentView != req.ViewNumber {
		fmt.Println("PrePreparePhase - View mismatch:", s.px.currentView, req.ViewNumber)
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("mismatch view")
	}

	// if !s.px.verifySignature(req.Digest, req.Signature, s.px.leaderID) {
	//     fmt.Println("PrePreparePhase - Invalid leader signature")
	//     return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("invalid leader signature")
	// }

	// Verify digest
	calculatedDigest := connection.CalculateDigest(PrePrepareRequestDigest{
		Transaction: req.Transaction,
		SequenceNo:  req.SeqNumber,
		Timestamp:   req.Timestamp,
	})
	if !bytes.Equal(calculatedDigest, req.Digest) {
		fmt.Println("PrePreparePhase - Digest mismatch")
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("digest mismatch")
	}

	s.px.mu.Lock()
	defer s.px.mu.Unlock()

	sequenceNo := req.SeqNumber
	if accepted, exists := s.px.sequenceHash[sequenceNo]; exists {
		if !bytes.Equal(accepted.Digest, req.Digest) {
			fmt.Println("PrePreparePhase - Digest mismatch:", accepted.Digest, req.Digest)
			return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("different request with the same sequence number")
		}
	}

	// Digest and signature processing
	signature, err := s.px.signDigest(req.Digest)
	if err != nil {
		fmt.Println("PrePreparePhase - Signature creation failed")
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("signature verification failed: %v", err)
	}

	// Save request in sequenceHash
	s.px.sequenceHash[sequenceNo] = &pb.SequenceBlock{
		ViewNo:              req.ViewNumber,
		Digest:              calculatedDigest,
		Timestamp:           req.Timestamp,
		Status:              "PP",
		PrePrepareResponses: []*pb.PrePrepareResponse{},
	}
	s.px.currentSequenceNo = sequenceNo

	response := &pb.PrePrepareResponse{
		Success:     true,
		ViewNumber:  req.ViewNumber,
		SeqNumber:   req.SeqNumber,
		Digest:      calculatedDigest,
		Transaction: req.Transaction,
		Signature:   signature,
		ServerID:    s.px.me,
	}
	s.px.sequenceHash[sequenceNo].PrePrepareResponses = append(s.px.sequenceHash[sequenceNo].PrePrepareResponses, response)
	fmt.Println("PrePreparePhase - Pre-Prepare Response created successfully")
	return response, nil
}

func (s *pbftServer) PreparePhase(ctx context.Context, req *pb.PrepareRequest) (*pb.PrepareResponse, error) {
	fmt.Println("Gor prepare reques with values Seq:", req.SeqNumber, "Time:", req.Timestamp, "Trans:", req.Transaction)
	fmt.Println("Current sEQUENCE:", s.px.currentSequenceNo)
	// Step 1: Ensure the server is active and not Byzantine
	if !s.px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	if s.px.isByzantine {
		time.Sleep(250 * time.Millisecond)
		return nil, fmt.Errorf("server is Byzantine")
	}

	// Step 2: Validate the incoming request
	if req.ViewNumber != s.px.currentView {
		return &pb.PrepareResponse{Success: false}, fmt.Errorf("invalid view number")
	}

	s.px.mu.Lock()
	defer s.px.mu.Unlock()

	// Check if we have already processed this sequence number
	sequenceBlock, exists := s.px.sequenceHash[req.SeqNumber]
	if !exists {
		return &pb.PrepareResponse{Success: false}, fmt.Errorf("sequence block not found")
	}
	if sequenceBlock.Status != "PP" {
		return &pb.PrepareResponse{Success: false}, fmt.Errorf("invalid sequence status")
	}

	//  Validate the digest
	expectedDigest := connection.CalculateDigest(PrePrepareRequestDigest{
		Transaction: req.Transaction,
		SequenceNo:  s.px.currentSequenceNo,
		Timestamp:   req.Timestamp,
	})
	if !bytes.Equal(expectedDigest, req.Digest) {
		fmt.Println("ikkade poiyndhi")
		return &pb.PrepareResponse{Success: false}, fmt.Errorf("digest mismatch")
	}

	// Verify leader's signature
	// if !s.px.verifySignature(req.Digest, req.Signature, s.px.leaderID) {
	//     return &pb.PrepareResponse{Success: false}, fmt.Errorf("invalid leader signature")
	// }

	// Verify PrePrepare responses
	matchingCount := 0
	for _, prePrepareResp := range req.PrePrepareResponses {
		if prePrepareResp.SeqNumber == req.SeqNumber &&
			prePrepareResp.ViewNumber == req.ViewNumber &&
			bytes.Equal(prePrepareResp.Digest, req.Digest) {
			// && s.px.verifySignature(prePrepareResp.Digest, prePrepareResp.Signature, prePrepareResp.ServerID) {
			matchingCount++
		}
	}

	// Step 7: Check if the matching count exceeds 2f + 1 (consensus threshold)
	requiredCount := 2*constants.F + 1
	if matchingCount < requiredCount {
		return &pb.PrepareResponse{Success: false}, fmt.Errorf("insufficient matching PrePrepare responses")
	}

	// Step 8: Create and sign the PrepareResponse
	prepareResponse := &pb.PrepareResponse{
		Success:     true,
		ViewNumber:  s.px.currentView,
		SeqNumber:   req.SeqNumber,
		Digest:      req.Digest,
		Transaction: req.Transaction,
		ServerID:    s.px.me,
		Timestamp:   req.Timestamp,
	}
	signature, err := s.px.signDigest(req.Digest)
	if err != nil {
		return nil, fmt.Errorf("failed to sign prepare response: %v", err)
	}
	prepareResponse.Signature = signature

	// Step 9: Update local state
	sequenceBlock.Status = "P"
	sequenceBlock.PrepareResponses = append(sequenceBlock.PrepareResponses, prepareResponse)
	s.px.sequenceHash[req.SeqNumber] = sequenceBlock

	return prepareResponse, nil
}

func (s *pbftServer) Commit(ctx context.Context, req *pb.CommitRequest) (*pb.CommitResponse, error) {
	fmt.Println("Request for commit phase with sn:", req.SeqNumber)

	// Ensure the server is active and not Byzantine
	if !s.px.isActive {
		fmt.Println("Server is not active")
		return nil, fmt.Errorf("server is not live")
	}
	if s.px.isByzantine {
		fmt.Println("Server is Byzantine, waiting 10 seconds....")
		time.Sleep(20 * time.Millisecond)
		return nil, fmt.Errorf("server is Byzantine")
	}

	// Validate the incoming request for view number and sequence number
	fmt.Println("Checking basic conditions in commit phase")
	if req.ViewNumber != s.px.currentView || req.SeqNumber != s.px.currentSequenceNo {
		fmt.Println("Basic conditions failed:")
		fmt.Println("req VN and currentView:", req.ViewNumber, s.px.currentView)
		fmt.Println("Seq of both:", req.SeqNumber, s.px.currentSequenceNo)
		return &pb.CommitResponse{Success: false}, fmt.Errorf("invalid view number or sequence number")
	}

	// Lock to access shared state
	s.px.mu.Lock()
	defer s.px.mu.Unlock()

	// Check if we have already processed this sequence number
	// if _, exists := s.px.sequenceHash[req.SeqNumber]; exists {
	// 	fmt.Println("Sequence number already exists")
	// 	s.px.mu.Unlock()
	// 	return &pb.CommitResponse{Success: true}, nil
	// }

	// Verify that there are enough valid Prepare responses
	if !s.verifyPrepareResponses(req.PrepareResonses) {
		fmt.Println("Insufficient Prepare Responses")
		return &pb.CommitResponse{Success: false}, fmt.Errorf("insufficient valid Prepare responses")
	}
	fmt.Println("enter step 6")

	// Mark the transaction as committed and execute it
	sequenceBlock := &pb.SequenceBlock{
		ViewNo:           req.ViewNumber,
		Transaction:      req.Transaction,
		Status:           "C",
		CommitResponses:  []*pb.CommitResponse{},
		PrepareResponses: req.PrepareResonses,
	}

	// Store the sequence block
	s.px.sequenceHash[req.SeqNumber] = sequenceBlock

	// Execute the transaction
	fmt.Println("entering step 7")
	// s.px.mu.Unlock()
	// s.px.mu.Lock()
	err := s.px.executeTransaction(req.Transaction)
	if err != nil {
		// s.px.mu.Unlock()
		return &pb.CommitResponse{Success: false}, fmt.Errorf("execution failed: %v", err)
	}
	// s.px.mu.Unlock()
	fmt.Println("step 7 success")

	// Create and send a Commit response back to the leader
	fmt.Println("Sending commit response back....")
	dataToDigest := struct {
		Transaction *pb.Transaction
		SeqNumber   int64
		Timestamp   *timestamppb.Timestamp
	}{
		Transaction: req.Transaction,
		SeqNumber:   req.SeqNumber,
		Timestamp:   req.Timestamp,
	}
	// s.px.mu.Lock()
	digest := connection.CalculateDigest(dataToDigest)
	// s.px.mu.Unlock()
	commitResponse := &pb.CommitResponse{
		Success:     true,
		ViewNumber:  req.ViewNumber,
		SeqNumber:   req.SeqNumber,
		Digest:      digest,
		Transaction: req.Transaction,
		ServerID:    s.px.me,
	}

	return commitResponse, nil
}

// Helper function to verify prepare responses
func (s *pbftServer) verifyPrepareResponses(preparedResponses []*pb.PrepareResponse) bool {
	validCount := 1
	for _, resp := range preparedResponses {
		if resp.ViewNumber == s.px.currentView && resp.SeqNumber == s.px.currentSequenceNo {
			validCount++
		}
	}

	requiredCount := 2*constants.F + 1
	return validCount >= requiredCount
}

func (s *pbftServer) InitiatePbft(ctx context.Context, req *pb.PbftRequest) (*pb.PbftResponse, error) {
	fmt.Println("Initiating PBFT process")
	if !s.px.isActive {
		return &pb.PbftResponse{Success: false}, fmt.Errorf("server is not live")
	}

	// First Phase: PrePrepare
	prePrepareResp, err := s.initiatePhaseWithTimeout(ctx, req, s.px.initiatePrePreparePhase, "PrePrepare")
	if err != nil || !prePrepareResp.Success {
		fmt.Println("PrePrepare phase failed.")
		return &pb.PbftResponse{Success: false}, nil
	}
	fmt.Println("PrePrepare phase succeeded.")

	// Second Phase: Prepare
	prepareResp, err := s.initiatePhaseWithTimeout(ctx, prePrepareResp, s.px.initiatePreparePhase, "Prepare")
	if err != nil || !prepareResp.Success {
		fmt.Println("Prepare phase failed.")
		return &pb.PbftResponse{Success: false}, nil
	}
	fmt.Println("Prepare phase succeeded.")

	// Third Phase: Commit
	commitResp, err := s.initiatePhaseWithTimeout(ctx, prepareResp, s.px.initiateCommitPhase, "Commit")
	if err != nil || !commitResp.Success {
		fmt.Println("Commit phase failed.")
		return &pb.PbftResponse{Success: false}, nil
	}
	fmt.Println("Commit phase succeeded.")

	// If all phases succeeded, return success
	return &pb.PbftResponse{Success: true}, nil
}

// initiatePhaseWithTimeout handles the phase execution with a timeout and logging
func (s *pbftServer) initiatePhaseWithTimeout(_ context.Context, req *pb.PbftRequest, phaseFunc func(*pb.PbftRequest) (*pb.PbftRequest, error), phaseName string) (*pb.PbftRequest, error) {
	phaseDone := make(chan *pb.PbftRequest, 1)
	errChan := make(chan error, 1)

	// Start the phase function asynchronously
	go func() {
		resp, err := phaseFunc(req)
		if err != nil {
			errChan <- err
		} else {
			phaseDone <- resp
		}
	}()

	// Define phase timeout
	select {
	case resp := <-phaseDone:
		// Log the response for replica reference in the linear PBFT setup
		s.logResponse(phaseName, req, resp)
		return resp, nil
	case err := <-errChan:
		return nil, err
	case <-time.After(500 * time.Millisecond):
		fmt.Printf("%s phase timed out, initiating view change.\n", phaseName)
		// s.px.initiateViewChange()
		return nil, fmt.Errorf("%s phase timed out", phaseName)
	}
}

// logResponse logs the response for replicas to refer to in a linear PBFT setup
func (s *pbftServer) logResponse(phaseName string, req *pb.PbftRequest, resp *pb.PbftRequest) {
	// Implement logging logic for the given phase, req, and resp.
	// This can involve storing the responses in a structure accessible to replicas.
	// fmt.Printf("Logged %s phase response for request %v: %v\n", phaseName, req, resp)
}

// func (px *Server) initiateViewChange() {
// 	fmt.Println("Initiating view change due to phase failure.")
// }

func (px *Server) initiatePrePreparePhase(req *pb.PbftRequest) (*pb.PbftRequest, error) {
	if !px.isActive {
		return nil, fmt.Errorf("server is not live")
	}

	px.mu.Lock()
	timeStampKey := fmt.Sprintf("%s_%s_%d_%v",
		req.Transaction.SenderServer,
		req.Transaction.ReceiverServer,
		req.Transaction.Amount,
		req.Timestamp,
	)
	sequenceNo := px.currentSequenceNo
	if _, exists := px.transactionOrder[timeStampKey]; !exists {
		fmt.Println("This is the new key: ", timeStampKey)
		fmt.Println("Transaction not recorded before so sending it with new sequence number to initate prepare phase: ", px.currentSequenceNo+1)
		px.currentSequenceNo++
		sequenceNo = px.currentSequenceNo
		px.transactionOrder[timeStampKey] = true
	}
	fmt.Println("This is a old transaction with sNo and VNo:", sequenceNo, px.currentView)
	dataToDigest := PrePrepareRequestDigest{
		Transaction: req.Transaction,
		SequenceNo:  sequenceNo,
		Timestamp:   req.Timestamp,
	}
	digest := connection.CalculateDigest(dataToDigest)
	px.sequenceHash[sequenceNo] = &pb.SequenceBlock{
		ViewNo:              px.currentView,
		Transaction:         req.Transaction,
		Timestamp:           req.Timestamp,
		Digest:              digest,
		Status:              "PP",
		PrePrepareResponses: []*pb.PrePrepareResponse{},
		PrepareResponses:    []*pb.PrepareResponse{},
	}

	px.mu.Unlock()

	responseCh := make(chan *pb.PrePrepareResponse, len(px.peers))
	var wg sync.WaitGroup

	timer := time.AfterFunc(500*time.Millisecond, func() {
		fmt.Println("PrePreparePhase - Consensus timer expired, initiating view change")
		// px.initiateViewChange()
		close(responseCh)
	})
	defer timer.Stop()

	for _, peer := range px.peers {
		if peer == px.me {
			px.mu.Lock()
			signature, err := px.signDigest(px.sequenceHash[px.currentSequenceNo].Digest)
			if err != nil {
				fmt.Println("initiatePrePreparePhase - Signature creation failed")
				return &pb.PbftRequest{Success: false}, fmt.Errorf("signature verification failed: %v", err)
			}
			selfLog := &pb.PrePrepareResponse{
				Success:     true,
				ViewNumber:  px.currentView,
				SeqNumber:   px.currentSequenceNo,
				Digest:      px.sequenceHash[px.currentSequenceNo].Digest,
				Transaction: req.Transaction,
				Signature:   signature,
				ServerID:    px.me,
			}
			sequenceBlock := px.sequenceHash[px.currentSequenceNo]
			sequenceBlock.PrePrepareResponses = append(sequenceBlock.PrePrepareResponses, selfLog)
			px.mu.Unlock()
			continue
		}

		wg.Add(1)
		go func(peerServer string) {
			defer wg.Done()
			conn, err := connection.GetConnection(peerServer)
			if err != nil {
				fmt.Printf("initiatePrePreparePhase - Error connecting to peer %s: %v\n", peerServer, err)
				responseCh <- nil
				return
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			px.mu.Lock()
			signature, err := px.signDigest(digest)
			if err != nil {
				fmt.Printf("initiatePrePreparePhase - Signature error: %v\n", err)
				px.mu.Unlock()
				responseCh <- nil
				return
			}
			prePrepareRequest := &pb.PrePrepareRequest{
				ViewNumber:  px.currentView,
				SeqNumber:   sequenceNo,
				Digest:      digest,
				Transaction: req.Transaction,
				Signature:   signature,
				Timestamp:   req.Timestamp,
			}
			px.mu.Unlock()

			peerResp, err := client.PrePreparePhase(ctx, prePrepareRequest)
			if err != nil || !peerResp.Success {
				fmt.Printf("initiatePrePreparePhase - Failed to receive PrePrepare response from peer %s: %v\n", peerServer, err)
				responseCh <- nil
				return
			}
			responseCh <- peerResp
		}(peer)
	}

	go func() {
		wg.Wait()
		close(responseCh)
	}()

	successCount := 0
	peerResponses := make(map[string]bool)

	for peerResp := range responseCh {
		if peerResp == nil || !peerResp.Success {
			continue
		}
		if _, exists := peerResponses[peerResp.ServerID]; exists {
			fmt.Printf("Duplicate response from peer %s\n", peerResp.ServerID)
			continue
		}
		if peerResp.ViewNumber != px.currentView || peerResp.SeqNumber != sequenceNo {
			fmt.Printf("View or sequence number mismatch from peer %s\n", peerResp.ServerID)
			continue
		}
		if !bytes.Equal(peerResp.Digest, digest) {
			fmt.Printf("Digest mismatch from peer %s\n", peerResp.ServerID)
			continue
		}
		// if !px.verifySignature(peerResp.Digest, peerResp.Signature, peerResp.ServerID) {
		// 	fmt.Printf("Invalid signature from peer %s\n", peerResp.ServerID)
		// 	continue
		// }

		peerResponses[peerResp.ServerID] = true
		successCount++
		px.mu.Lock()
		sequenceBlock := px.sequenceHash[sequenceNo]
		sequenceBlock.PrePrepareResponses = append(sequenceBlock.PrePrepareResponses, peerResp)
		px.sequenceHash[sequenceNo] = sequenceBlock
		px.mu.Unlock()
	}

	requiredCount := 2 * constants.F
	if successCount >= requiredCount {
		fmt.Println("initiatePrePreparePhase - Consensus achieved in PrePrepare phase")
		return &pb.PbftRequest{
			Success:     true,
			Transaction: req.Transaction,
			Timestamp:   req.Timestamp,
			Digest:      digest,
			Signature:   req.Signature,
			ViewNumber:  req.ViewNumber,
		}, nil
	}

	fmt.Println("initiatePrePreparePhase - Consensus not achieved, triggering view change")
	// px.initiateViewChange()
	return &pb.PbftRequest{Success: false}, nil
}

func (px *Server) initiatePreparePhase(req *pb.PbftRequest) (*pb.PbftRequest, error) {
	if !px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	if px.isByzantine {
		time.Sleep(200 * time.Millisecond)
		return nil, fmt.Errorf("server is Byzantine")
	}
	fmt.Println("Entering Prepare phase")

	responseCh := make(chan *pb.PrepareResponse, len(px.peers))
	var wg sync.WaitGroup
	timeoutCh := time.After(500 * time.Millisecond)
	successCount := 1

	// Leader's own prepare response
	dataToDigest := PrePrepareRequestDigest{
		Transaction: req.Transaction,
		SequenceNo:  px.currentSequenceNo,
		Timestamp:   req.Timestamp,
	}
	digest := connection.CalculateDigest(dataToDigest)
	signature, err := px.signDigest(digest)
	if err != nil {
		return &pb.PbftRequest{Success: false}, fmt.Errorf("leader signature creation failed: %v", err)
	}
	leaderResponse := &pb.PrepareResponse{
		Success:     true,
		ViewNumber:  px.currentView,
		SeqNumber:   px.currentSequenceNo,
		Digest:      digest,
		Transaction: req.Transaction,
		Signature:   signature,
		ServerID:    px.me,
	}
	px.mu.Lock()
	sequenceBlock, exists := px.sequenceHash[px.currentSequenceNo]
	if !exists || sequenceBlock.Status != "PP" {
		px.mu.Unlock()
		return nil, fmt.Errorf("transaction not prepared in PrePrepare phase")
	}
	sequenceBlock.PrepareResponses = append(sequenceBlock.PrepareResponses, leaderResponse)
	px.mu.Unlock()

	// Send Prepare requests to all other replicas
	for _, peer := range px.peers {
		if peer == px.me {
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
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			prepareRequest := &pb.PrepareRequest{
				ViewNumber:          px.currentView,
				SeqNumber:           px.currentSequenceNo,
				Digest:              digest,
				Transaction:         req.Transaction,
				PrePrepareResponses: sequenceBlock.PrePrepareResponses,
				Timestamp:           req.Timestamp,
			}

			peerResp, err := client.PreparePhase(ctx, prepareRequest)
			if err != nil || !peerResp.Success {
				fmt.Printf("Failed to receive Prepare response from peer %s: %v\n", peerServer, err)
				return
			}
			responseCh <- peerResp
		}(peer)
	}

	go func() {
		wg.Wait()
		close(responseCh)
	}()

	for {
		select {
		case peerResp, ok := <-responseCh:
			if !ok {
				// All responses received, check consensus
				requiredCount := 2*constants.F + 1
				if successCount >= requiredCount {
					fmt.Println("Consensus achieved in Prepare phase")
					px.mu.Lock()
					sequenceBlock.Status = "P"
					px.sequenceHash[px.currentSequenceNo] = sequenceBlock
					px.mu.Unlock()
					return &pb.PbftRequest{
						Success:     true,
						Transaction: req.Transaction,
						Digest:      digest,
						Signature:   signature,
						ViewNumber:  req.ViewNumber,
						Timestamp:   req.Timestamp,
					}, nil
				}
				fmt.Println("Consensus not achieved in Prepare phase")
				return &pb.PbftRequest{Success: false}, nil
			}
			if peerResp == nil || !peerResp.Success {
				continue
			}
			if !px.verifyPrepareResponse(peerResp) {
				fmt.Printf("Invalid Prepare response from peer %s\n", peerResp.ServerID)
				continue
			}
			successCount++
			px.mu.Lock()
			sequenceBlock := px.sequenceHash[peerResp.SeqNumber]
			sequenceBlock.PrepareResponses = append(sequenceBlock.PrepareResponses, peerResp)
			px.sequenceHash[peerResp.SeqNumber] = sequenceBlock
			px.mu.Unlock()

		case <-timeoutCh:
			fmt.Println("Prepare phase timed out")
			return &pb.PbftRequest{Success: false}, fmt.Errorf("prepare phase timeout")
		}
	}
}

func (px *Server) verifyPrepareResponse(resp *pb.PrepareResponse) bool {
	if resp.ViewNumber != px.currentView {
		return false
	}
	if resp.SeqNumber != px.currentSequenceNo {
		return false
	}
	// Verify signature
	// if !px.verifySignature(resp.Digest, resp.Signature, resp.ServerID) {
	//     return false
	// }
	// Verify digest
	dataToDigest := PrePrepareRequestDigest{
		Transaction: resp.Transaction,
		SequenceNo:  resp.SeqNumber,
		Timestamp:   resp.Timestamp,
	}
	expectedDigest := connection.CalculateDigest(dataToDigest)
	return bytes.Equal(resp.Digest, expectedDigest)
}

func (px *Server) initiateCommitPhase(req *pb.PbftRequest) (*pb.PbftRequest, error) {
	if !px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	if px.isByzantine {
		time.Sleep(200 * time.Millisecond)
		return nil, fmt.Errorf("server is Byzantine")
	}
	fmt.Println("Entered commit phase")

	px.mu.Lock()
	sequenceBlock, exists := px.sequenceHash[px.currentSequenceNo]
	if !exists || sequenceBlock.Status != "P" {
		px.mu.Unlock()
		return nil, fmt.Errorf("invalid sequence state for commit phase")
	}
	sequenceBlock.Status = "C"
	px.sequenceHash[px.currentSequenceNo] = sequenceBlock
	px.mu.Unlock()

	// Channel to gather responses
	responseCh := make(chan *pb.CommitResponse, len(px.peers))
	var wg sync.WaitGroup

	// Timeout setup
	timeoutCh := time.After(500 * time.Millisecond)
	successCount := 1 // Start with 1 to account for the leader's own "vote"

	// Leader's own commit response
	leaderCommitResponse := px.createCommitResponse(req)
	px.mu.Lock()
	sequenceBlock = px.sequenceHash[px.currentSequenceNo]
	sequenceBlock.CommitResponses = append(sequenceBlock.CommitResponses, leaderCommitResponse)
	px.sequenceHash[px.currentSequenceNo] = sequenceBlock
	px.mu.Unlock()

	// Send Commit requests to all other replicas
	for _, peer := range px.peers {
		if peer == px.me {
			continue
		}
		wg.Add(1)
		go px.sendCommitRequest(peer, req, responseCh, &wg)
	}

	go func() {
		wg.Wait()
		close(responseCh)
	}()

	// Process responses with threshold
	threshold := 2*constants.F + 1
	for {
		select {
		case peerResp, ok := <-responseCh:
			if !ok {
				// Channel closed, all responses received
				return px.checkCommitConsensus(successCount)
			}
			if peerResp == nil || !peerResp.Success {
				continue
			}
			if !px.verifyCommitResponse(peerResp) {
				continue
			}
			successCount++

			px.mu.Lock()
			sequenceBlock := px.sequenceHash[peerResp.SeqNumber]
			sequenceBlock.CommitResponses = append(sequenceBlock.CommitResponses, peerResp)
			px.sequenceHash[peerResp.SeqNumber] = sequenceBlock
			px.mu.Unlock()

			if successCount >= threshold {
				err := px.executeTransaction(peerResp.Transaction)
				if err != nil {
					fmt.Println("execution failed", err)
				}
				return &pb.PbftRequest{Success: true}, nil
			}

		case <-timeoutCh:
			fmt.Println("Commit phase timed out")
			return &pb.PbftRequest{Success: false}, fmt.Errorf("commit phase timeout")
		}
	}
}

func (px *Server) createCommitResponse(req *pb.PbftRequest) *pb.CommitResponse {
	px.mu.Lock()
	defer px.mu.Unlock()

	digest := connection.CalculateDigest(req.Transaction)
	signature, _ := px.signDigest(digest)

	return &pb.CommitResponse{
		Success:     true,
		ViewNumber:  px.currentView,
		SeqNumber:   px.currentSequenceNo,
		Digest:      digest,
		Transaction: req.Transaction,
		Signature:   signature,
		ServerID:    px.me,
	}
}

func (px *Server) sendCommitRequest(peer string, req *pb.PbftRequest, responseCh chan<- *pb.CommitResponse, wg *sync.WaitGroup) {
	defer wg.Done()
	conn, err := connection.GetConnection(peer)
	if err != nil {
		fmt.Printf("Error connecting to peer %s: %v\n", peer, err)
		return
	}
	defer conn.Close()

	client := pb.NewPBFTClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	commitRequest := &pb.CommitRequest{
		ViewNumber:      px.currentView,
		SeqNumber:       px.currentSequenceNo,
		PrepareResonses: px.sequenceHash[px.currentSequenceNo].PrepareResponses,
		Transaction:     req.Transaction,
	}

	peerResp, err := client.Commit(ctx, commitRequest)
	if err != nil || !peerResp.Success {
		fmt.Println("**", peerResp)
		fmt.Printf("Failed to receive Commit response from peer %s: %v\n", peer, err)
		return
	}
	responseCh <- peerResp
}

func (px *Server) verifyCommitResponse(resp *pb.CommitResponse) bool {
	if resp.ViewNumber != px.currentView {
		return false
	}
	if resp.SeqNumber != px.currentSequenceNo {
		print(resp.SeqNumber, px.currentSequenceNo)
		return false
	}
	// Verify signature
	// if !px.verifySignature(resp.Digest, resp.Signature, resp.ServerID) {
	//     return false
	// }
	// Verify digest
	return true
	// expectedDigest := connection.CalculateDigest(resp.Transaction)
	// return bytes.Equal(resp.Digest, expectedDigest)
}

func (px *Server) checkCommitConsensus(successCount int) (*pb.PbftRequest, error) {
	fmt.Println("******checking leader xonsesus to execute it*******")
	requiredCount := 2 * constants.F
	if successCount >= requiredCount {
		fmt.Println("Consensus achieved in Commit phase")
		err := px.executeTransaction(px.sequenceHash[px.currentSequenceNo].Transaction)
		if err != nil {
			return &pb.PbftRequest{Success: false}, fmt.Errorf("execution failed: %v", err)
		}

		// Update the sequence number and clean up
		// delete(px.sequenceHash, px.currentSequenceNo-1)

		return &pb.PbftRequest{Success: true}, nil
	}
	fmt.Println("Consensus not achieved in Commit phase")
	return &pb.PbftRequest{Success: false}, nil
}

func (px *Server) executeTransaction(transaction *pb.Transaction) error {
	// px.mu.Lock()
	// defer px.mu.Unlock()

	fmt.Println("entered execute phase")

	// prevSeqNo := px.currentSequenceNo - 1
	// if prevSeqNo > 0 {
	// 	fmt.Println("Checking previous sequence no status for execution....", prevSeqNo, "current:", px.currentSequenceNo)
	// 	if block, exists := px.sequenceHash[prevSeqNo]; !exists || block.Status != "E" {
	// 		fmt.Println("previous sequence not executed, failed*")
	// 		return fmt.Errorf("cannot execute transaction: previous sequence %d not in executed state", prevSeqNo)
	// 	}
	// }

	// Get the current sequence block
	sequenceBlock, exists := px.sequenceHash[px.currentSequenceNo]
	if !exists {
		fmt.Println("Sequence block not found to update account balance")
		return fmt.Errorf("sequence block %d not found", px.currentSequenceNo)
	}

	// Update account balances
	senderAccount, senderExists := px.accountHash[transaction.SenderServer]
	receiverAccount, receiverExists := px.accountHash[transaction.ReceiverServer]

	if !senderExists {
		fmt.Println("Sender server not found for account balance update")
		return fmt.Errorf("sender account %s not found", transaction.SenderServer)
	}
	if !receiverExists {
		return fmt.Errorf("receiver account %s not found", transaction.ReceiverServer)
	}

	// Check if sender has sufficient balance
	sufficientBalance := senderAccount.balance >= transaction.Amount
	if sufficientBalance {
		senderAccount.balance -= transaction.Amount
		receiverAccount.balance += transaction.Amount
		px.accountHash[transaction.SenderServer] = senderAccount
		px.accountHash[transaction.ReceiverServer] = receiverAccount
	}

	// Update transaction status to "E" (Executed)
	sequenceBlock.Status = "E"
	px.sequenceHash[px.currentSequenceNo] = sequenceBlock

	// Move to the next sequence number if needed
	// px.currentSequenceNo++

	// Unlock before informing client to prevent potential blocking
	// px.mu.Unlock()

	// Inform the client about the execution
	go px.informClient(transaction, sufficientBalance)

	return nil
}

func (px *Server) informClient(transaction *pb.Transaction, success bool) {
	// Implement the logic to inform the client about the transaction execution
	// This could involve sending a gRPC message back to the client
	// clientResponse := &pb.TransactionResponse{
	// 	SenderServer:   transaction.SenderServer,
	// 	ReceiverServer: transaction.ReceiverServer,
	// 	Amount:         transaction.Amount,
	// 	Success:        success,
	// 	SequenceNumber: px.currentSequenceNo - 1,
	// }

	// You would typically send this response to the client via gRPC
	// For now, we'll just print it
	fmt.Printf("Informing client: %+v: %v\n", transaction, success)
}
func (s *Server) signDigest(digest []byte) ([]byte, error) {
	hashed := sha256.Sum256(digest) // Hash the digest (ensure it's consistent)
	return rsa.SignPKCS1v15(rand.Reader, s.privateKey, crypto.SHA256, hashed[:])
}

// Example function to generate and save keys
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

// Function to create a public key file for the server and save the public key in it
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

// Function to save the private key to a file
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

// Function to get the public key for a specific server from the file

func (s *Server) findPublicKeyFromFile(serverName string) (*rsa.PublicKey, error) {
	// Create the public key file name based on the server name
	publicKeyFileName := fmt.Sprintf("%s_public_key.pem", serverName)

	// Read the file content
	keyData, err := ioutil.ReadFile(publicKeyFileName)
	if err != nil {
		return nil, fmt.Errorf("failed to open public key file: %v", err)
	}

	// Decode the PEM block
	block, _ := pem.Decode(keyData)
	if block == nil || block.Type != "PUBLIC KEY" {
		return nil, fmt.Errorf("failed to decode PEM block containing public key")
	}

	// Parse the RSA public key
	pubKey, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse public key: %v", err)
	}

	// Assert the parsed key is of type *rsa.PublicKey
	rsaPubKey, ok := pubKey.(*rsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("not an RSA public key")
	}

	return rsaPubKey, nil
}

func (s *Server) verifySignatureFromFile(serverName string, digest, signature []byte) error {
	// Get the public key for the given server from the file
	publicKey, err := s.findPublicKeyFromFile(serverName)
	if err != nil {
		return fmt.Errorf("failed to get public key: %v", err)
	}

	// Verify the signature using the public key
	err = verifySignature(publicKey, digest, signature)
	if err != nil {
		return fmt.Errorf("signature verification failed: %v", err)
	}

	return nil
}

// Verify the signature using the peer's public key
func verifySignature(publicKey *rsa.PublicKey, digest, signature []byte) error {
	// Step 1: Hash the digest again (to ensure consistency)
	hashed := sha256.Sum256(digest)

	// Step 2: Use the public key to verify the signature
	err := rsa.VerifyPKCS1v15(publicKey, crypto.SHA256, hashed[:], signature)

	// Step 3: Return an error if the signature verification fails
	if err != nil {
		return errors.New("signature verification failed")
	}
	return nil
}

func initializePbftServer(port string, px *Server) bool {
	fmt.Println("trying to connect to the server")
	grpcServer := grpc.NewServer()
	pb.RegisterPBFTServer(grpcServer, &pbftServer{px: px})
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

func makeServer(peers []string, me string, privateKey *rsa.PrivateKey) *Server {
	server := &Server{
		peers:             peers,
		me:                me,
		privateKey:        privateKey,
		isActive:          false,
		isByzantine:       false,
		isInViewChange:    false,
		viewChangeCount:   make(map[int64]int64),
		lastUpdatedView:   0,
		currentView:       0,
		currentSequenceNo: 0,
		sequenceHash:      make(map[int64]*pb.SequenceBlock),
		viewHash:          make(map[int64]ViewBlock),
		accountHash:       make(map[string]AccountBlock),
		transactionOrder:  make(map[string]bool),
	}
	for _, client := range constants.Clients {
		server.accountHash[client] = AccountBlock{
			balance: 10,
		}
	}

	return server
}

func main() {

	serverName := os.Args[1]
	address, exists := constants.ServerMap[serverName]

	if !exists {
		fmt.Printf("Server %s not found in the map\n", serverName)
		return
	}
	privateKey, err := GenerateKeyPair(2048, serverName)
	if err != nil {
		return
	}
	px := makeServer(constants.Servers, serverName, privateKey)
	fmt.Printf("Starting server %s at %s\n", serverName, address)
	if !initializePbftServer(address, px) {
		fmt.Printf("Failed starting server %s at %s\n", serverName, address)
	}
	select {}

}
