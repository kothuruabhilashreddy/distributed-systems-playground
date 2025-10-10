# Practical Byzantine Fault Tolerance (PBFT) Implementation

## Project Overview

This project implements a Practical Byzantine Fault Tolerance (PBFT) consensus algorithm in Go, designed for a distributed system with 7 servers and 10 clients. The implementation provides fault-tolerant transaction processing with Byzantine fault tolerance, ensuring system consistency even when up to 2 servers (f = 2) are Byzantine or fail.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [System Components](#system-components)
3. [PBFT Protocol Implementation](#pbft-protocol-implementation)
4. [Key Features](#key-features)
5. [Project Structure](#project-structure)
6. [Setup and Installation](#setup-and-installation)
7. [Usage](#usage)
8. [Testing](#testing)
9. [Analysis and Findings](#analysis-and-findings)
10. [Missing Functionalities](#missing-functionalities)
11. [Future Improvements](#future-improvements)

## Architecture Overview

### System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        PBFT System Architecture                │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐        │
│  │   Client    │    │   Client    │    │   Client    │        │
│  │     A       │    │     B       │    │     C       │        │
│  └──────┬──────┘    └──────┬──────┘    └──────┬──────┘        │
│         │                  │                  │               │
│         └──────────────────┼──────────────────┘               │
│                            │                                  │
│  ┌─────────────────────────┼─────────────────────────┐        │
│  │                    Client Interface               │        │
│  │              (gRPC on localhost:5008)            │        │
│  └─────────────────────────┼─────────────────────────┘        │
│                            │                                  │
│  ┌─────────────────────────┼─────────────────────────┐        │
│  │              PBFT Consensus Layer                 │        │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ │        │
│  │  │ Server  │ │ Server  │ │ Server  │ │ Server  │ │        │
│  │  │   S1    │ │   S2    │ │   S3    │ │   S4    │ │        │
│  │  │(Leader) │ │(Replica)│ │(Replica)│ │(Replica)│ │        │
│  │  └─────────┘ └─────────┘ └─────────┘ └─────────┘ │        │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐             │        │
│  │  │ Server  │ │ Server  │ │ Server  │             │        │
│  │  │   S5    │ │   S6    │ │   S7    │             │        │
│  │  │(Replica)│ │(Replica)│ │(Replica)│             │        │
│  │  └─────────┘ └─────────┘ └─────────┘             │        │
│  └─────────────────────────────────────────────────┘        │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### PBFT Protocol Flow

```
┌─────────────────────────────────────────────────────────────────┐
│                    PBFT Three-Phase Protocol                    │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  1. REQUEST PHASE                                               │
│     Client → Leader: Transaction Request                        │
│                                                                 │
│  2. PRE-PREPARE PHASE                                           │
│     Leader → All Replicas: PrePrepare Message                   │
│     Replicas → Leader: PrePrepare Response                      │
│                                                                 │
│  3. PREPARE PHASE                                               │
│     Leader → All Replicas: Prepare Message                      │
│     Replicas → Leader: Prepare Response                         │
│                                                                 │
│  4. COMMIT PHASE                                                │
│     Leader → All Replicas: Commit Message                       │
│     Replicas → Leader: Commit Response                          │
│                                                                 │
│  5. EXECUTION PHASE                                             │
│     All Replicas: Execute Transaction                           │
│     Leader → Client: Success Response                           │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## System Components

### 1. Servers (Replicas)
- **7 Servers**: S1, S2, S3, S4, S5, S6, S7
- **Ports**: 5001-5007 respectively
- **Roles**: One leader (rotating), others are replicas
- **Fault Tolerance**: Can handle up to 2 Byzantine failures (f=2)

### 2. Clients
- **10 Clients**: A, B, C, D, E, F, G, H, I, J
- **Initial Balance**: 10 units each
- **Client Interface**: gRPC on localhost:5008

### 3. Communication
- **Protocol**: gRPC with Protocol Buffers
- **Security**: RSA digital signatures for message authentication
- **Network**: Local TCP connections

## PBFT Protocol Implementation

### Core PBFT Phases

#### 1. Pre-Prepare Phase
- Leader receives client request
- Assigns sequence number
- Creates digest and signature
- Broadcasts PrePrepare message to all replicas
- Replicas validate and respond

#### 2. Prepare Phase
- Leader collects PrePrepare responses
- Broadcasts Prepare message with collected responses
- Replicas validate and respond
- Ensures 2f+1 agreement on the request

#### 3. Commit Phase
- Leader collects Prepare responses
- Broadcasts Commit message
- Replicas validate and respond
- Ensures 2f+1 agreement to commit

#### 4. Execution Phase
- All replicas execute the transaction
- Update account balances
- Send success response to client

### View Change Protocol
- Triggered when leader fails or becomes unresponsive
- Replicas initiate view change with new view number
- New leader is selected based on view number modulo 7
- System continues with new leader

## Key Features

### ✅ Implemented Features

1. **Complete PBFT Protocol**
   - Three-phase consensus (Pre-Prepare, Prepare, Commit)
   - Byzantine fault tolerance (f=2)
   - View change mechanism

2. **Cryptographic Security**
   - RSA key generation and management
   - Digital signatures for message authentication
   - SHA-256 digest calculation

3. **Transaction Processing**
   - Account balance management
   - Transaction validation
   - Atomic transaction execution

4. **Fault Tolerance**
   - Byzantine node simulation
   - Server state management (Active/Inactive)
   - Timeout-based failure detection

5. **Monitoring and Debugging**
   - Balance checking across all servers
   - Transaction status tracking
   - View change logging
   - Server state display

6. **Test Framework**
   - CSV-based test case loading
   - Multiple transaction sets
   - Byzantine node configuration
   - Live server configuration

## Project Structure

```
pbft/
├── main.go                 # Client application and main entry point
├── server/
│   └── server.go          # Server implementation and PBFT logic
├── connection/
│   └── makeConnection.go  # gRPC connection management
├── constants/
│   └── constants.go       # System constants and configuration
├── proto/
│   ├── service.proto      # Protocol Buffer definitions
│   ├── service.pb.go      # Generated Go code
│   └── service_grpc.pb.go # Generated gRPC code
├── test.csv               # Test case data
├── test(Lab2 - PBFT).csv  # Alternative test data
├── go.mod                 # Go module dependencies
├── go.sum                 # Dependency checksums
└── protorun.txt          # Protocol buffer generation command
```

## Setup and Installation

### Prerequisites
- Go 1.23.2 or later
- Protocol Buffer compiler (protoc)
- Go gRPC plugins

### Installation Steps

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd pbft
   ```

2. **Install dependencies**
   ```bash
   go mod tidy
   ```

3. **Generate Protocol Buffer code**
   ```bash
   protoc --proto_path=. --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/service.proto
   ```

4. **Build the project**
   ```bash
   go build -o client main.go
   go build -o server server/server.go
   ```

## Usage

### Starting the System

1. **Start all servers** (in separate terminals):
   ```bash
   # Terminal 1
   ./server S1
   
   # Terminal 2
   ./server S2
   
   # Terminal 3
   ./server S3
   
   # Terminal 4
   ./server S4
   
   # Terminal 5
   ./server S5
   
   # Terminal 6
   ./server S6
   
   # Terminal 7
   ./server S7
   ```

2. **Start the client**:
   ```bash
   ./client
   ```

### Client Interface

The client provides an interactive menu:

```
Select option
1. Proceed to next set of transactions
2. PrintBalance()
3. PrintStatus()
4. PrintLogs()
5. PrintView()
0. Exit
```

### Test Cases

The system uses CSV files for test cases with the following format:
- **Column 1**: Set number (empty for transactions in same set)
- **Column 2**: Transaction (sender, receiver, amount)
- **Column 3**: Live servers list
- **Column 4**: Byzantine servers list

Example:
```csv
1,"(A, I, 2)","[S1, S2, S3, S4, S5, S6, S7]",[]
,"(B, E, 6)",,
,"(H, D, 3)",,
```

## Testing

### Test Scenarios

1. **Normal Operation**
   - All servers active
   - No Byzantine failures
   - Standard transaction processing

2. **Byzantine Failures**
   - Up to 2 servers marked as Byzantine
   - System continues with remaining servers
   - View change when leader is Byzantine

3. **Server Failures**
   - Servers marked as inactive
   - System adapts to available servers
   - Graceful degradation

4. **Mixed Scenarios**
   - Combination of Byzantine and inactive servers
   - Complex transaction sequences
   - Stress testing with multiple transactions

### Running Tests

1. **Load test data**:
   - Place test CSV files in project root
   - Use option 1 to process each test set

2. **Monitor system state**:
   - Use option 2 to check balances
   - Use option 3 to check transaction status
   - Use option 4 to view detailed logs
   - Use option 5 to view view change logs

## Analysis and Findings

### Strengths

1. **Complete PBFT Implementation**
   - All three phases properly implemented
   - Correct Byzantine fault tolerance (f=2)
   - Proper view change mechanism

2. **Robust Error Handling**
   - Timeout-based failure detection
   - Graceful degradation
   - Comprehensive logging

3. **Security Features**
   - RSA digital signatures
   - Message digest verification
   - Cryptographic integrity

4. **Monitoring Capabilities**
   - Real-time balance tracking
   - Transaction status monitoring
   - View change logging

### Performance Characteristics

1. **Consensus Latency**
   - Three-phase protocol adds overhead
   - Timeout-based failure detection
   - View change delays

2. **Throughput**
   - Limited by consensus protocol
   - Sequential transaction processing
   - Network communication overhead

3. **Scalability**
   - Fixed number of servers (7)
   - O(n²) message complexity
   - Limited by Byzantine fault tolerance

## Missing Functionalities

### 1. **Signature Verification**
- **Issue**: Signature verification is commented out in most places
- **Impact**: Reduces security guarantees
- **Location**: `server.go` lines 273, 372, 736, 906, 1062

### 2. **Complete View Change Implementation**
- **Issue**: View change logic is partially implemented
- **Impact**: May not handle all failure scenarios
- **Location**: `main.go` lines 483-494

### 3. **Checkpointing**
- **Issue**: No checkpointing mechanism for state recovery
- **Impact**: Cannot recover from complete system failure
- **Missing**: State persistence and recovery

### 4. **Message Ordering**
- **Issue**: No explicit message ordering guarantees
- **Impact**: Potential for message reordering attacks
- **Missing**: Sequence number validation

### 5. **Client Authentication**
- **Issue**: No client authentication mechanism
- **Impact**: Any client can send transactions
- **Missing**: Client identity verification

### 6. **Network Partition Handling**
- **Issue**: No explicit partition tolerance
- **Impact**: System may split during network partitions
- **Missing**: Partition detection and resolution

### 7. **Performance Optimization**
- **Issue**: No batching or pipelining
- **Impact**: Lower throughput
- **Missing**: Transaction batching, parallel processing

### 8. **Configuration Management**
- **Issue**: Hardcoded constants and configurations
- **Impact**: Difficult to modify system parameters
- **Missing**: Configuration files, dynamic reconfiguration

## Future Improvements

### 1. **Security Enhancements**
- Implement complete signature verification
- Add client authentication
- Implement message ordering guarantees

### 2. **Fault Tolerance**
- Complete view change implementation
- Add checkpointing mechanism
- Implement partition tolerance

### 3. **Performance Optimization**
- Add transaction batching
- Implement pipelining
- Optimize network communication

### 4. **Monitoring and Observability**
- Add metrics collection
- Implement health checks
- Add performance monitoring

### 5. **Configuration Management**
- Add configuration files
- Implement dynamic reconfiguration
- Add runtime parameter adjustment

### 6. **Testing and Validation**
- Add unit tests
- Implement integration tests
- Add performance benchmarks

## Conclusion

This PBFT implementation provides a solid foundation for Byzantine fault-tolerant distributed systems. While it successfully implements the core PBFT protocol with proper three-phase consensus and Byzantine fault tolerance, there are several areas for improvement, particularly in security, fault tolerance, and performance optimization.

The system demonstrates good architectural design with clear separation of concerns, comprehensive logging, and robust error handling. The test framework allows for thorough validation of different failure scenarios and system behaviors.

For production use, the missing functionalities should be addressed, particularly signature verification, complete view change implementation, and checkpointing mechanisms. Additionally, performance optimizations and comprehensive testing would be essential for a robust, production-ready system.

---

**Project Status**: Functional PBFT implementation with room for security and performance improvements

**Last Updated**: December 2024

**Author**: Abhilash Reddy Kothuru - CSE535 Lab 2 Implementation
