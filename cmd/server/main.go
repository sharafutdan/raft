package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/yourusername/raft/internal/network"
	"github.com/yourusername/raft/internal/raft"
	"github.com/yourusername/raft/internal/storage"
)

func main() {
	// Parse command line flags
	var (
		nodeID            = flag.Uint64("id", 1, "Node ID")
		peersStr          = flag.String("peers", "", "Comma-separated list of peer IDs")
		electionTimeout   = flag.Duration("election-timeout", 300*time.Millisecond, "Election timeout")
		heartbeatInterval = flag.Duration("heartbeat-interval", 100*time.Millisecond, "Heartbeat interval")
	)
	flag.Parse()

	// Parse peer IDs
	var peers []raft.NodeID
	if *peersStr != "" {
		peerStrs := strings.Split(*peersStr, ",")
		for _, peerStr := range peerStrs {
			peerID, err := strconv.ParseUint(strings.TrimSpace(peerStr), 10, 64)
			if err != nil {
				log.Fatalf("Invalid peer ID: %s", peerStr)
			}
			peers = append(peers, raft.NodeID(peerID))
		}
	}

	// Create configuration
	config := raft.Config{
		ID:                raft.NodeID(*nodeID),
		Peers:             peers,
		ElectionTimeout:   *electionTimeout,
		HeartbeatInterval: *heartbeatInterval,
		MaxLogEntries:     1000,
	}

	// Create components
	stateMachine := raft.NewKeyValueStateMachine()
	storage := storage.NewMemoryStorage()
	network := network.NewLocalNetwork()

	// Create Raft node
	node := raft.NewRaftNode(config, stateMachine, storage, network)

	// Register node with network
	network.RegisterNode(config.ID, node)

	// Start the node
	if err := node.Start(); err != nil {
		log.Fatalf("Failed to start node: %v", err)
	}

	log.Printf("Raft node %d started", config.ID)
	log.Printf("Peers: %v", peers)
	log.Printf("Election timeout: %v", config.ElectionTimeout)
	log.Printf("Heartbeat interval: %v", config.HeartbeatInterval)

	// Set up signal handling for graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Start a goroutine to monitor node state
	go monitorNodeState(node)

	// Wait for shutdown signal
	<-sigCh
	log.Println("Shutting down...")

	// Stop the node
	node.Stop()
	log.Println("Node stopped")
}

// monitorNodeState monitors and logs the node's state changes
func monitorNodeState(node *raft.RaftNode) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var lastState raft.RaftState
	var lastTerm raft.Term
	var lastLeaderID raft.NodeID

	for {
		select {
		case <-ticker.C:
			state, term, leaderID := node.GetState()

			// Log state changes
			if state != lastState || term != lastTerm || leaderID != lastLeaderID {
				log.Printf("State: %s, Term: %d, Leader: %d", state, term, leaderID)
				lastState = state
				lastTerm = term
				lastLeaderID = leaderID
			}
		}
	}
}

// Example usage:
// go run cmd/server/main.go --id=1 --peers=2,3 --port=8081
// go run cmd/server/main.go --id=2 --peers=1,3 --port=8082
// go run cmd/server/main.go --id=3 --peers=1,2 --port=8083
