# Distributed Two-Phase Commit (2PC) with Paxos Consensus

A distributed systems implementation of Two-Phase Commit protocol with Paxos consensus algorithm for handling both intra-shard and cross-shard transactions in a clustered environment.

## Project Overview

This project implements a distributed transaction system that ensures ACID properties across multiple shards using a combination of Two-Phase Commit (2PC) and Paxos consensus algorithm. The system supports both intra-shard transactions (within the same cluster) and cross-shard transactions (across different clusters) with proper consensus mechanisms.

### Key Features

- **Distributed Architecture**: Multi-cluster, multi-server setup with configurable cluster sizes
- **Two-Phase Commit Protocol**: Ensures atomicity and consistency across distributed transactions
- **Paxos Consensus Algorithm**: Handles consensus for cross-shard transactions
- **Intra-shard and Cross-shard Transactions**: Supports both local and distributed transaction types
- **Fault Tolerance**: Handles server failures and network partitions
- **Data Persistence**: SQLite database for each server with proper transaction logging
- **Concurrent Processing**: Goroutine-based concurrent transaction processing
- **gRPC Communication**: High-performance inter-server communication

## Architecture

### System Components

1. **Client (`cmd/client/main.go`)**
   - Manages transaction execution
   - Handles cluster configuration
   - Processes transaction sets from CSV files
   - Manages server state updates

2. **Server (`cmd/server/main.go`)**
   - Implements Two-Phase Commit protocol
   - Handles Paxos consensus for cross-shard transactions
   - Manages local database operations
   - Processes transaction requests via gRPC

3. **Database Layer (`internal/db/db.go`)**
   - SQLite database management
   - Transaction logging and recovery
   - Lock management for data items
   - Balance tracking and updates

4. **Network Layer (`internal/network/network.go`)**
   - gRPC connection management
   - Inter-server communication
   - Connection pooling and error handling

5. **Protocol Buffers (`internal/proto/`)**
   - gRPC service definitions
   - Message serialization
   - API contract definitions

### Transaction Flow

#### Intra-shard Transactions
1. Client sends transaction to contact node in the appropriate cluster
2. Server processes transaction locally using 2PC
3. Prepare phase: Check locks and balances
4. Accept phase: Lock data items and validate transaction
5. Commit phase: Update balances and release locks

#### Cross-shard Transactions
1. Client sends transaction to both sender and receiver clusters
2. Both clusters run Paxos consensus independently
3. If both clusters agree, client commits the transaction
4. If either cluster disagrees, transaction is aborted
5. WAHL (Write-Ahead Log) maintains transaction state during cross-shard operations

## Technologies Used

- **Go 1.22.7**: Primary programming language
- **gRPC**: Inter-service communication
- **Protocol Buffers**: Message serialization
- **SQLite**: Local database storage
- **Concurrent Programming**: Goroutines and channels for parallel processing

## Prerequisites

- Go 1.22.7 or later
- SQLite3
- Git

## Installation and Setup

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd 2PC
   ```

2. **Install dependencies**
   ```bash
   go mod tidy
   ```

3. **Generate Protocol Buffer code** (if needed)
   ```bash
   protoc --go_out=. --go-grpc_out=. internal/proto/service.proto
   ```

## Running the System

### 1. Start the Client

The client will automatically start all servers and manage the distributed system:

```bash
cd cmd/client
go run main.go
```

When prompted, enter:
- Number of clusters (e.g., 3)
- Number of servers per cluster (e.g., 3)

### 2. System Operations

Once the system is running, you'll see a menu with the following options:

1. **Proceed to next set of transactions**: Execute the next batch of transactions from the CSV file
2. **PrintBalance()**: Query the balance of a specific data item across all servers in its cluster
3. **PrintDatastore()**: Display the transaction log for all servers
4. **Exit**: Terminate the system

### 3. Transaction Processing

The system processes transactions in sets defined in `test.csv`. Each set contains:
- Transaction details (sender, receiver, amount)
- Live servers (active servers for this set)
- Contact nodes (designated servers for each cluster)

## Configuration

### Cluster Configuration

The system supports configurable cluster sizes:
- **Clusters**: Named C1, C2, C3, etc.
- **Servers**: Named S1, S2, S3, etc. (sequentially across clusters)
- **Ports**: Starting from 8000, incrementing for each server

### Data Item Distribution

- **Cluster 1**: Data items 1-1000
- **Cluster 2**: Data items 1001-2000
- **Cluster 3**: Data items 2001-3000
- And so on...

### Initial Balance

Each data item starts with a balance of 10 units.

## Database Schema

Each server maintains its own SQLite database with the following tables:

### DataStore
- `AcceptNumBN`: Ballot number for the transaction
- `AcceptNumServer`: Server that accepted the transaction
- `TransactionStatus`: Status (P for Pending, C for Committed)
- `Sender`, `Receiver`, `Amount`: Transaction details

### WAHL (Write-Ahead Log)
- `BallotNumber`: Ballot number
- `AcceptServer`: Server identifier
- `Sender`, `Receiver`, `Amount`: Transaction details
- `Status`: Transaction status

### Locks
- `DataItem`: Data item identifier
- `IsLocked`: Lock status (boolean)

### Balances
- `DataItem`: Data item identifier
- `Amount`: Current balance

## API Reference

### gRPC Services

#### TwoPhaseProto Service

- `PerformTransaction`: Execute a transaction
- `Prepare`: Paxos prepare phase
- `Accept`: Paxos accept phase
- `Commit`: Commit transaction
- `ClientCommit`: Client-initiated commit
- `UpdateServerState`: Update server active status
- `PrintBalance`: Query data item balance
- `PrintDataStore`: Get transaction log

## Error Handling

The system includes comprehensive error handling for:
- Network failures and timeouts
- Database connection issues
- Server unavailability
- Transaction conflicts and deadlocks
- Consensus failures

## Performance Considerations

- **Concurrent Processing**: Uses goroutines for parallel transaction processing
- **Connection Pooling**: Efficient gRPC connection management
- **Database Optimization**: Indexed queries and prepared statements
- **Timeout Management**: Configurable timeouts for network operations

## Testing

The system includes test data in `cmd/client/test.csv` with various transaction scenarios:
- Intra-shard transactions
- Cross-shard transactions
- Server failure scenarios
- Different cluster configurations

## Troubleshooting

### Common Issues

1. **Port Conflicts**: Ensure ports 8000+ are available
2. **Database Locking**: Check for concurrent access issues
3. **Network Timeouts**: Verify network connectivity between servers
4. **Memory Issues**: Monitor goroutine usage for large transaction sets

### Debugging

- Enable verbose logging by modifying log levels in the code
- Check individual server databases for transaction state
- Monitor gRPC connection status
- Verify cluster configuration matches expected setup

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

This project is part of CSE535 Distributed Systems coursework.

## Authors

- Kothuru Abhilash Reddy

## Acknowledgments

- CSE535 Distributed Systems Course
- Paxos consensus algorithm implementation
- Two-Phase Commit protocol design
