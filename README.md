# Raft Consensus Protocol Implementation in Go

This project implements the Raft consensus algorithm as described in the [Raft paper](https://raft.github.io/raft.pdf). Raft is a consensus algorithm designed to be easy to understand and implement, making it suitable for distributed systems that need to maintain consistency across multiple servers.

## What is Raft?

Raft is a consensus algorithm that manages a replicated log. It's used in distributed systems to ensure that multiple servers can agree on a shared state even when some servers fail or network partitions occur.

### Key Features:

- **Leader Election**: One server becomes the leader, others become followers
- **Log Replication**: The leader handles all client requests and replicates them to followers
- **Safety**: Ensures consistency even during failures
- **Leader Changes**: Automatic leader election when current leader fails

### Raft States:

1. **Follower**: Passive state, responds to requests from leaders and candidates
2. **Candidate**: Used to elect a new leader
3. **Leader**: Handles all client requests and log replication

## Project Structure

```
raft/
├── cmd/
│   └── server/          # Main server application
├── internal/
│   ├── raft/            # Core Raft implementation
│   ├── network/         # Network communication
│   └── storage/         # Persistent storage
├── pkg/
│   └── client/          # Client library
├── examples/            # Example applications
├── tests/              # Integration tests
└── docs/               # Documentation
```

## Getting Started

### Prerequisites

- Go 1.21 or later
- Git

### Installation

```bash
git clone <repository-url>
cd raft
go mod tidy
```

### Running the Server

```bash
go run cmd/server/main.go --id=1 --peers=localhost:8081,localhost:8082,localhost:8083
```

### Running Tests

```bash
go test ./...
```

## Implementation Details

### Core Components

1. **RaftNode**: Main Raft node implementation
2. **StateMachine**: Interface for application state machine
3. **Log**: Replicated log implementation
4. **Network**: RPC communication layer
5. **Storage**: Persistent storage for logs and state

### Key Algorithms

1. **Leader Election**: Timeout-based election with randomized timeouts
2. **Log Replication**: AppendEntries RPC with consistency checks
3. **Safety**: Leader completeness and log matching properties

## Contributing

This project follows Git Flow branching model:

- `main`: Production-ready code
- `develop`: Development branch
- `feature/*`: Feature branches
- `release/*`: Release preparation branches
- `hotfix/*`: Critical bug fixes

## License

MIT License - see LICENSE file for details.

## References

- [Raft Paper](https://raft.github.io/raft.pdf)
- [Raft Website](https://raft.github.io/)
- [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf) 