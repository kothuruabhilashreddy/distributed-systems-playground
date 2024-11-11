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
)

type PrepareRequestDigest struct {
	Transaction *pb.Transaction `json:"transaction"`
	ViewNumber  int64           `json:"viewNumber"`
	SequenceNo  int64           `json:"sequenceNo"`
}

type PrePrepareResponseDigest struct {
	Transaction *pb.Transaction `json:"transaction"`
	ViewNumber  int64           `json:"viewNumber"`
	SequenceNo  int64           `json:"sequenceNo"`
	Success     bool            `json:"success"`
	ServerID    string          `json:"serverId"`
}

type PrepareResponseDigest struct {
	Transaction *pb.Transaction `json:"transaction"`
	ViewNumber  int64           `json:"viewNumber"`
	SequenceNo  int64           `json:"sequenceNo"`
	Success     bool            `json:"success"`
	ServerID    string          `json:"serverId"`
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
	balance        int64
	transactionLog []string
}

type Server struct {
	mu                sync.Mutex
	peers             []string
	me                string
	privateKey        *rsa.PrivateKey
	isActive          bool
	isByzantine       bool
	currentView       int64
	currentSequenceNo int64
	sequenceHash      map[int64]SequenceBlock
	viewHash          map[int64]ViewBlock
	accountHash       map[string]AccountBlock
	pastDigests       map[string]bool
	phaseTimeouts     map[string]time.Duration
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
	fmt.Println("server got pre - prepare request")
	if !s.px.isActive {
		fmt.Println("server is not live")
		return nil, fmt.Errorf("server is not live")
	}
	if s.px.currentView != req.ViewNumber {
		fmt.Println("Mismatch view:", s.px.currentView, req.ViewNumber)
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("mismatch view")
	}
	// Lock to prevent race conditions when updating shared state
	s.px.mu.Lock()
	defer s.px.mu.Unlock()

	// Check if the pre-prepare request has already been accepted for the same view and sequence number
	sequenceNo := req.SeqNumber
	if accepted, exists := s.px.sequenceHash[sequenceNo]; exists {
		// If we already have a record for this sequence number, check the digest
		if !bytes.Equal(accepted.digest, req.Digest) {
			// If the digest doesn't match, we reject the request
			fmt.Println("Mismatch Digest:", accepted.digest, req.Digest)
			return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("different request with the same sequence number")
		}
		// If we have already accepted the pre-prepare request for this sequence, return success
		return &pb.PrePrepareResponse{Success: true}, nil
	}

	// If the sequence number is not already accepted, we need to validate the digest and signature

	// Verify the signature of the pre-prepare request
	// err := s.px.verifySignatureFromFile(constants.Servers[s.px.currentView%7], req.Digest, req.Signature)
	// if err != nil {
	// 	// If signature verification fails, reject the request
	// 	fmt.Println("Mismatch Signature:")
	// 	return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("signature verification failed: %v", err)
	// }

	dataToDigest := &PrePrepareResponseDigest{
		Transaction: req.Transaction,
		ViewNumber:  req.ViewNumber,
		SequenceNo:  req.SeqNumber,
		Success:     true,
		ServerID:    s.px.me,
	}
	digest := connection.CalculateDigest(dataToDigest)
	signature, err := s.px.signDigest(digest)
	if err != nil {
		fmt.Println("Signature creation failed")
		return &pb.PrePrepareResponse{Success: false}, fmt.Errorf("signature verification failed: %v", err)
	}
	// s.px.sequenceHash[sequenceNo] = SequenceBlock{
	// 	viewNo:              req.ViewNumber,
	// 	digest:              digest,
	// 	status:              "PP",
	// 	prePrepareResponses: []*pb.PrePrepareResponse{},
	// }

	response := &pb.PrePrepareResponse{
		Success:     true,
		ViewNumber:  req.ViewNumber,
		SeqNumber:   req.SeqNumber,
		Digest:      digest,
		Transaction: req.Transaction,
		Signature:   signature,
		ServerID:    s.px.me,
	}

	// Return the response
	fmt.Println("Sending true response")
	return response, nil
}

func (s *pbftServer) PreparePhase(ctx context.Context, req *pb.PrepareRequest) (*pb.PrepareResponse, error) {
	fmt.Println("Request for prepare phase")
	if !s.px.isActive {
		fmt.Println("Server is not active")
		return nil, fmt.Errorf("server is not live")
	}
	if s.px.isByzantine {
		fmt.Println("server is byzantine, waiting 10 seconds....")
		time.Sleep(10 * time.Second)
		return nil, fmt.Errorf("server is Byzantine")
	}
	fmt.Println("sent respnse true from prepare phase")
	return &pb.PrepareResponse{
		Success: true,
	}, nil
}

func (s *pbftServer) Commit(ctx context.Context, req *pb.CommitRequest) (*pb.CommitResponse, error) {
	fmt.Println("Request for commit phase")
	if !s.px.isActive {
		fmt.Println("Server is not active")
		return nil, fmt.Errorf("server is not live")
	}
	if s.px.isByzantine {
		fmt.Println("server is byzantine, waiting 10 seconds....")
		time.Sleep(10 * time.Second)
		return nil, fmt.Errorf("server is Byzantine")
	}
	fmt.Println("sent respnse true from prepare phase")
	return &pb.CommitResponse{
		Success: true,
	}, nil
}

func (s *pbftServer) InitiatePbft(ctx context.Context, req *pb.PbftRequest) (*pb.PbftResponse, error) {
	fmt.Println("hello I'm herer")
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
	prepareResp, err := s.px.initiatePreparePhase(req)
	if err != nil || !prepareResp.Success {
		fmt.Println("Prepare phase failed.")
		return &pb.PbftResponse{Success: false}, nil
	}
	fmt.Println("Prepare phase succeeded.")

	commitResp, err := s.px.initiateCommitPhase(req)
	if err != nil || !commitResp.Success {
		fmt.Println("Prepare phase failed.")
		return &pb.PbftResponse{Success: false}, nil
	}
	fmt.Println("Prepare phase succeeded.")

	// If both phases succeeded
	return &pb.PbftResponse{Success: prePrepareResp.Success}, nil
}

func (px *Server) initiatePrePreparePhase(req *pb.PbftRequest) (*SuccessMessage, error) {
	if !px.isActive {
		return nil, fmt.Errorf("server is not live")
	}

	// Lock and update sequence number and sequence block
	px.mu.Lock()
	px.currentSequenceNo += 1
	sequenceNo := px.currentSequenceNo
	dataToDigest := PrepareRequestDigest{
		Transaction: req.Transaction,
		ViewNumber:  px.currentView,
		SequenceNo:  sequenceNo,
	}
	digest := connection.CalculateDigest(dataToDigest)
	px.sequenceHash[sequenceNo] = SequenceBlock{
		viewNo:              px.currentView,
		transaction:         req.Transaction,
		digest:              digest,
		status:              "PP",
		prePrepareResponses: []*pb.PrePrepareResponse{},
		prepareResponses:    []*pb.PrepareResponse{},
	}
	px.mu.Unlock()

	// Channel to gather responses
	responseCh := make(chan *pb.PrePrepareResponse, len(px.peers))
	var wg sync.WaitGroup

	for _, peer := range px.peers {
		if peer == px.me {
			px.mu.Lock()
			dataToDigest := &PrePrepareResponseDigest{
				Transaction: req.Transaction,
				ViewNumber:  px.currentView,
				SequenceNo:  px.currentSequenceNo,
				Success:     true,
				ServerID:    px.me,
			}
			digest := connection.CalculateDigest(dataToDigest)
			signature, err := px.signDigest(digest)
			if err != nil {
				fmt.Println("Signature creation failed")
				return &SuccessMessage{Success: false}, fmt.Errorf("signature verification failed: %v", err)
			}
			selfLog := &pb.PrePrepareResponse{
				Success:     true,
				ViewNumber:  px.currentView,
				SeqNumber:   px.currentSequenceNo,
				Digest:      digest,
				Transaction: req.Transaction,
				Signature:   signature,
				ServerID:    px.me,
			}
			sequenceBlock := px.sequenceHash[px.currentSequenceNo]
			sequenceBlock.prePrepareResponses = append(sequenceBlock.prePrepareResponses, selfLog)
			px.mu.Unlock()
			continue
		}

		wg.Add(1)
		go func(peerServer string) {
			defer wg.Done()
			conn, err := connection.GetConnection(peerServer)
			if err != nil {
				fmt.Printf("Error connecting to peer %s: %v\n", peerServer, err)
				responseCh <- nil
				return
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			px.mu.Lock()
			signature, err := px.signDigest(digest)
			if err != nil {
				responseCh <- nil
				return
			}

			prePrepareRequest := &pb.PrePrepareRequest{
				ViewNumber:  px.currentView,
				SeqNumber:   sequenceNo,
				Digest:      digest,
				Transaction: req.Transaction,
				Signature:   signature,
			}
			px.mu.Unlock()

			peerResp, err := client.PrePreparePhase(ctx, prePrepareRequest)
			if err != nil || !peerResp.Success {
				fmt.Printf("Failed to receive PrePrepare response from peer %s: %v\n", peerServer, err)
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

	// Track unique responses and verify signatures
	successCount := 0
	peerResponses := make(map[string]bool) // Track unique PeerIDs for each response

	for peerResp := range responseCh {
		fmt.Println("inside the loop which count successcount")
		fmt.Println(peerResp.ServerID)
		if peerResp == nil || !peerResp.Success {
			fmt.Println("not success response")
			continue
		}

		// Check for unique PeerID and verify the signature
		if _, exists := peerResponses[peerResp.ServerID]; !exists {
			// err := px.verifySignatureFromFile(peerResp.ServerID, peerResp.Digest, peerResp.Signature)
			// if err != nil {
			// 	fmt.Printf("Invalid signature from peer \n")
			// 	continue
			// }
			// Register the unique, verified response
			peerResponses[peerResp.ServerID] = true
			successCount++

			px.mu.Lock()
			sequenceBlock := px.sequenceHash[sequenceNo]
			sequenceBlock.prePrepareResponses = append(sequenceBlock.prePrepareResponses, peerResp)
			px.sequenceHash[sequenceNo] = sequenceBlock
			px.mu.Unlock()
		}
	}
	fmt.Println("success count:", successCount)
	requiredCount := 2 * constants.F
	if successCount >= requiredCount {
		fmt.Println("Consensus achieved in PrePrepare phase.")
		return &SuccessMessage{Success: true}, nil
	}

	fmt.Println("Consensus not achieved in PrePrepare phase.")
	return &SuccessMessage{Success: false}, nil
}

func (px *Server) initiatePreparePhase(req *pb.PbftRequest) (*SuccessMessage, error) {
	if !px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	if px.isByzantine {
		time.Sleep(10 * time.Second)
		return nil, fmt.Errorf("server is Byzantine")
	}
	fmt.Println("enter prepare phase succesfully")

	px.mu.Lock()
	sequenceBlock := px.sequenceHash[px.currentSequenceNo]
	sequenceBlock.status = "P"
	px.sequenceHash[px.currentSequenceNo] = sequenceBlock
	px.mu.Unlock()

	// Channel to gather responses
	responseCh := make(chan *pb.PrepareResponse, len(px.peers))
	var wg sync.WaitGroup

	for _, peer := range px.peers {
		if peer == px.me {
			// Leader node adds its own response directly
			px.mu.Lock()
			dataToDigest := &PrepareResponseDigest{
				Transaction: req.Transaction,
				ViewNumber:  px.currentView,
				SequenceNo:  px.currentSequenceNo,
				Success:     true,
				ServerID:    px.me,
			}
			digest := connection.CalculateDigest(dataToDigest)
			signature, err := px.signDigest(digest)
			if err != nil {
				fmt.Println("Signature creation failed")
				return &SuccessMessage{Success: false}, fmt.Errorf("signature verification failed: %v", err)
			}
			selfLog := &pb.PrepareResponse{
				Success:     true,
				ViewNumber:  px.currentView,
				SeqNumber:   px.currentSequenceNo,
				Digest:      digest,
				Transaction: req.Transaction,
				Signature:   signature,
				ServerID:    px.me,
			}
			sequenceBlock := px.sequenceHash[px.currentSequenceNo]
			sequenceBlock.prepareResponses = append(sequenceBlock.prepareResponses, selfLog)
			px.mu.Unlock()
			continue
		}

		wg.Add(1)
		go func(peerServer string) {
			defer wg.Done()
			conn, err := connection.GetConnection(peerServer)
			if err != nil {
				fmt.Printf("Error connecting to peer %s: %v\n", peerServer, err)
				responseCh <- nil
				return
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			prepareRequest := &pb.PrepareRequest{
				ViewNumber:          px.currentView,
				SeqNumber:           px.currentSequenceNo,
				PrePrepareResponses: px.sequenceHash[px.currentSequenceNo].prePrepareResponses,
			}

			peerResp, err := client.PreparePhase(ctx, prepareRequest)
			if err != nil || !peerResp.Success {
				fmt.Printf("Failed to receive Prepare response from peer %s: %v\n", peerServer, err)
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

	for peerResp := range responseCh {
		if peerResp == nil || !peerResp.Success {
			fmt.Println("not success response")
			continue
		}

		// fmt.Printf("Postive vote from %s in prepare phase \n", peerResp.ServerID)
		successCount++

		px.mu.Lock()
		sequenceBlock := px.sequenceHash[peerResp.SeqNumber]
		sequenceBlock.prepareResponses = append(sequenceBlock.prepareResponses, peerResp)
		px.sequenceHash[peerResp.SeqNumber] = sequenceBlock
		px.mu.Unlock()
	}
	fmt.Println("success count prepare pahse:", successCount)
	requiredCount := 2 * constants.F
	if successCount >= requiredCount {
		fmt.Println("Consensus achieved in PrePrepare phase.")
		return &SuccessMessage{Success: true}, nil
	}

	fmt.Println("Consensus not achieved in PrePrepare phase.")
	return &SuccessMessage{Success: false}, nil
}

func (px *Server) initiateCommitPhase(req *pb.PbftRequest) (*SuccessMessage, error) {
	if px.isActive {
		return nil, fmt.Errorf("server is not live")
	}
	if px.isByzantine {
		time.Sleep(10 * time.Second)
		return nil, fmt.Errorf("server is Byzantine")
	}
	fmt.Println("entered commit phase")
	px.mu.Lock()
	sequenceBlock := px.sequenceHash[px.currentSequenceNo]
	sequenceBlock.status = "C"
	px.sequenceHash[px.currentSequenceNo] = sequenceBlock
	px.mu.Unlock()

	// Channel to gather responses
	responseCh := make(chan *pb.CommitResponse, len(px.peers))
	var wg sync.WaitGroup

	for _, peer := range px.peers {
		if peer == px.me {
			// Leader node adds its own response directly
			px.mu.Lock()
			dataToDigest := &PrepareResponseDigest{
				Transaction: req.Transaction,
				ViewNumber:  px.currentView,
				SequenceNo:  px.currentSequenceNo,
				Success:     true,
				ServerID:    px.me,
			}
			digest := connection.CalculateDigest(dataToDigest)
			signature, err := px.signDigest(digest)
			if err != nil {
				fmt.Println("Signature creation failed")
				return &SuccessMessage{Success: false}, fmt.Errorf("signature verification failed: %v", err)
			}
			selfLog := &pb.CommitResponse{
				Success:     true,
				ViewNumber:  px.currentView,
				SeqNumber:   px.currentSequenceNo,
				Digest:      digest,
				Transaction: req.Transaction,
				Signature:   signature,
				ServerID:    px.me,
			}
			sequenceBlock := px.sequenceHash[px.currentSequenceNo]
			sequenceBlock.commitResponses = append(sequenceBlock.commitResponses, selfLog)
			px.mu.Unlock()
			continue
		}

		wg.Add(1)
		go func(peerServer string) {
			defer wg.Done()
			conn, err := connection.GetConnection(peerServer)
			if err != nil {
				fmt.Printf("Error connecting to peer %s: %v\n", peerServer, err)
				responseCh <- nil
				return
			}
			defer conn.Close()

			client := pb.NewPBFTClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			commitRequest := &pb.CommitRequest{
				ViewNumber:      px.currentView,
				SeqNumber:       px.currentSequenceNo,
				PrepareResonses: px.sequenceHash[px.currentSequenceNo].prepareResponses,
			}

			peerResp, err := client.Commit(ctx, commitRequest)
			if err != nil || !peerResp.Success {
				fmt.Printf("Failed to receive Prepare response from peer %s: %v\n", peerServer, err)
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

	for peerResp := range responseCh {
		if peerResp == nil || !peerResp.Success {
			fmt.Println("not success response")
			continue
		}
		px.mu.Lock()
		sequenceBlock := px.sequenceHash[peerResp.SeqNumber]
		sequenceBlock.commitResponses = append(sequenceBlock.commitResponses, peerResp)
		px.sequenceHash[peerResp.SeqNumber] = sequenceBlock
		px.mu.Unlock()
	}

	fmt.Println("Commit phase done.")
	return &SuccessMessage{Success: false}, nil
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
		isActive:          true,
		isByzantine:       false,
		currentView:       0,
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
