package main

import (
	"context"
	"fmt"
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
)

// func (s *pbftServer) InitatePbft(ctx context.Context, req *pb.PbftRequest) (*pb.PbftResponse, error) {
// 	if !s.px.isActive {
// 		return &pb.PbftResponse{Success: false}, fmt.Errorf("server is not live")
// 	}
// 	if s.px.isByzantine {
// 		time.Sleep(10 * time.Second)
// 		return nil, fmt.Errorf("server is Byzantine")
// 	}

// 	go func() {
// 		// Run InitiatePrePreparePhase in a separate goroutine
// 		resp, err := s.px.initiatePrePreparePhase(req)

// 		if err != nil || !resp.Success {
// 			fmt.Printf("Failed in PrePrepare phase: %v\n", err)
// 			return
// 		}

// 		// If PrePrepare was successful, initiate the PreparePhase
// 		prepareResp, err := s.px.initiatePreparePhase()

// 		if err != nil || !prepareResp.Success {
// 			fmt.Printf("Failed in Prepare phase: %v\n", err)
// 		}
// 	}()

// 	return &pb.PbftResponse{Success: true}, nil

// }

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
	digest              string
	status              string
	prePrepareResponses []*pb.PrePrepareResponse
	prepareResponses    []*pb.PrepareResponse
}

type ViewBlock struct {
	currentLeader string
}

type AccountBlock struct {
	balance int64
}

type Server struct {
	mu                sync.Mutex
	peers             []string
	me                string
	isActive          bool
	isByzantine       bool
	currentView       int64
	currentSequenceNo int64
	sequenceHash      map[int64]SequenceBlock
	viewHash          map[int64]ViewBlock
	accountHash       map[string]AccountBlock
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
	if s.px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	if s.px.currentView != req.ViewNumber {
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("Mismatch view")
	}
	if s.px.currentView != req.ViewNumber {
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("Mismatch view")
	}
	if s.px.currentView != req.ViewNumber {
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("Mismatch view")
	}
	s.px.mu.Lock()
	s.px.currentSequenceNo += 1

	response := &pb.PrePrepareResponse{
		Success: true,
	}
	return response, nil
}

func (s *pbftServer) InitiatePbft(ctx context.Context, req *pb.PbftRequest) (*pb.PbftResponse, error) {
	if !s.px.isActive {
		time.Sleep(2 * time.Second)
		return &pb.PbftResponse{Success: false}, fmt.Errorf("server is not live")
	}

	// First Phase: PrePrepare
	prePrepareResp, err := s.px.initiatePrePreparePhase(req)
	if err != nil || !prePrepareResp.Success {
		fmt.Println("PrePrepare phase failed.")
		return &pb.PbftResponse{Success: false}, nil
	}
	fmt.Println("PrePrepare phase succeeded.")

	// Second Phase: Prepare
	prepareRequest := &pb.PrepareRequest{
		ViewNumber:          s.px.currentView,
		SeqNumber:           s.px.currentSequenceNo,
		Digest:              connection.CalculateDigest(s.px.sequenceHash[s.px.currentSequenceNo].transaction),
		PrePrepareResponses: s.px.sequenceHash[s.px.currentSequenceNo].prePrepareResponses,
	}
	prepareResp, err := s.px.initiatePreparePhase(prepareRequest)
	if err != nil || !prepareResp.Success {
		fmt.Println("Prepare phase failed.")
		return &pb.PbftResponse{Success: false}, nil
	}
	fmt.Println("Prepare phase succeeded.")

	// If both phases succeeded
	return &pb.PbftResponse{Success: true}, nil
}

func (px *Server) initiatePrePreparePhase(req *pb.PbftRequest) (*SuccessMessage, error) {
	if px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	px.mu.Lock()
	px.currentSequenceNo += 1
	sequenceNo := px.currentSequenceNo
	px.mu.Unlock()

	responseCh := make(chan bool, len(px.peers))
	var wg sync.WaitGroup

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
				responseCh <- false
				return
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)

			// Make the gRPC call to initiate PrePrepare phase on the peer
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			px.mu.Lock()
			// *** Neeed to handle digest *** //
			prePrepareRequest := &pb.PrePrepareRequest{
				ViewNumber:  px.currentView,
				SeqNumber:   sequenceNo,
				Digest:      connection.CalculateDigest(req.Transaction),
				Transaction: req.Transaction,
			}
			px.mu.Unlock()

			peerResp, err := client.PrePreparePhase(ctx, prePrepareRequest)
			if err != nil || !peerResp.Success {
				fmt.Printf("Failed to send PrePrepare request to leader %s from %s: %v\n", peerServer, peer, err)
			} else {
				sequenceBlock, exists := px.sequenceHash[sequenceNo]
				if exists {
					sequenceBlock.prePrepareResponses = append(sequenceBlock.prePrepareResponses, peerResp)
				} else {
					// ***** digest ****** //
					sequenceBlock = SequenceBlock{
						viewNo:              px.currentView,
						transaction:         req.Transaction,
						digest:              req.Digest,
						status:              "PP",
						prePrepareResponses: []*pb.PrePrepareResponse{},
						prepareResponses:    []*pb.PrepareResponse{},
					}
				}
				px.sequenceHash[sequenceNo] = sequenceBlock
				responseCh <- true
			}
		}(peer)
	}

	go func() {
		wg.Wait()
		close(responseCh)
	}()

	successCount := 0
	for res := range responseCh {
		if res {
			successCount++
		}
	}

	requiredCount := 2 * constants.F
	if successCount >= requiredCount {
		fmt.Println("Consensus achieved in PrePrepare phase.")
		return &SuccessMessage{Success: true}, nil
	}

	fmt.Println("Consensus not achieved in PrePrepare phase.")
	return &SuccessMessage{Success: false}, nil
}

func (px *Server) initiatePreparePhase(req *pb.PrepareRequest) (*SuccessMessage, error) {
	if px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	if px.isByzantine {
		time.Sleep(10 * time.Second)
		return nil, fmt.Errorf("server is Byzantine")
	}
	responseCh := make(chan bool, len(px.peers))
	var wg sync.WaitGroup

	for _, peer := range px.peers {
		if peer == px.me {
			sequenceBlock := px.sequenceHash[px.currentSequenceNo]
			sequenceBlock.status = "P"
			px.sequenceHash[px.currentSequenceNo] = sequenceBlock
			continue
		}
		wg.Add(1)
		go func(peerServer string) {
			defer wg.Done()
			conn, err := connection.GetConnection(peerServer)
			if err != nil {
				fmt.Printf("Error connecting to peer %s: %v\n", peerServer, err)
				responseCh <- false
				return
			}
			defer conn.Close()
			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			peerResp, err := client.PreparePhase(ctx, req)
			if err != nil || !peerResp.Success {
				fmt.Printf("Failed to send PrePrepare request to leader %s from %s: %v\n", peerServer, peer, err)
			} else {
				sequenceBlock, exists := px.sequenceHash[req.SeqNumber]
				if exists {
					sequenceBlock.prepareResponses = append(sequenceBlock.prepareResponses, peerResp)
				} else {
					return
				}
				px.sequenceHash[req.SeqNumber] = sequenceBlock
				responseCh <- true
			}
		}(peer)
	}

	go func() {
		wg.Wait()
		close(responseCh)
	}()

	successCount := 0
	for res := range responseCh {
		if res {
			successCount++
		}
	}

	requiredCount := 2 * constants.F
	if successCount >= requiredCount {
		fmt.Println("Consensus achieved in PrePrepare phase.")
		return &SuccessMessage{Success: true}, nil
	}

	fmt.Println("Consensus not achieved in PrePrepare phase.")
	return &SuccessMessage{Success: false}, nil
}

// func (px *Server) initiateCommitPhase(req *pb.PrepareResponse) (*emptypb.Empty, error) {
// 	if px.isActive {
// 		return nil, fmt.Errorf("server is not live")
// 	}
// 	if px.isByzantine {
// 		time.Sleep(10 * time.Second)
// 		return nil, fmt.Errorf("server is Byzantine")
// 	}
// 	px.mu.Lock()
// 	px.currentSequenceNo += 1

// 	response := &pb.PrePrepareResponse{
// 		Success: true,
// 	}
// 	return response, nil
// }

func initializePbftServer(port string, px *Server) bool {
	grpcServer := grpc.NewServer()
	pb.RegisterPBFTServer(grpcServer, &pbftServer{px: px})
	lis, err := net.Listen("tcp", port)

	if err != nil {
		log.Fatalf("failed to listen: %v", err)
		return false
	}

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()
	return true
}

func makeServer(peers []string, me string) *Server {
	server := &Server{
		peers:             peers,
		me:                me,
		isActive:          false,
		isByzantine:       false,
		currentView:       1,
		currentSequenceNo: 0,
		sequenceHash:      make(map[int64]SequenceBlock),
		viewHash:          make(map[int64]ViewBlock),
		accountHash:       make(map[string]AccountBlock),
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
	px := makeServer(constants.Servers, serverName)

	fmt.Printf("Starting server %s at %s\n", serverName, address)
	if !initializePbftServer(address, px) {
		fmt.Printf("Failed starting server %s at %s\n", serverName, address)
	}

}
