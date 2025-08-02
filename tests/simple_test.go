package tests

import (
	"testing"
	"time"

	"github.com/yourusername/raft/internal/network"
	"github.com/yourusername/raft/internal/raft"
	"github.com/yourusername/raft/internal/storage"
)

func TestSimpleLeaderElection(t *testing.T) {
	// Create a shared network
	network := network.NewLocalNetwork()

	// Create 3 nodes
	nodes := make([]*raft.RaftNode, 3)
	for i := 0; i < 3; i++ {
		nodeID := raft.NodeID(i + 1)
		
		var peers []raft.NodeID
		for j := 1; j <= 3; j++ {
			if j != int(nodeID) {
				peers = append(peers, raft.NodeID(j))
			}
		}

		config := raft.Config{
			ID:                nodeID,
			Peers:             peers,
			ElectionTimeout:   100 * time.Millisecond,
			HeartbeatInterval: 50 * time.Millisecond,
			MaxLogEntries:     1000,
		}

		stateMachine := raft.NewKeyValueStateMachine()
		storage := storage.NewMemoryStorage()

		node := raft.NewRaftNode(config, stateMachine, storage, network)
		network.RegisterNode(nodeID, node)

		if err := node.Start(); err != nil {
			t.Fatalf("Failed to start node %d: %v", nodeID, err)
		}

		nodes[i] = node
	}

	// Wait for leader election
	time.Sleep(500 * time.Millisecond)

	// Check that we have a leader
	leaderCount := 0
	var leaderID raft.NodeID
	for i, node := range nodes {
		state, term, _ := node.GetState()
		t.Logf("Node %d: State=%s, Term=%d", i+1, state, term)
		if state == raft.Leader {
			leaderCount++
			leaderID = raft.NodeID(i + 1)
		}
	}

	if leaderCount != 1 {
		t.Fatalf("Expected exactly 1 leader, got %d", leaderCount)
	}

	t.Logf("Leader elected: Node %d", leaderID)

	// Clean up
	for _, node := range nodes {
		node.Stop()
	}
}

func TestCommandSubmission(t *testing.T) {
	// Create a shared network
	network := network.NewLocalNetwork()

	// Create 3 nodes
	nodes := make([]*raft.RaftNode, 3)
	for i := 0; i < 3; i++ {
		nodeID := raft.NodeID(i + 1)
		
		var peers []raft.NodeID
		for j := 1; j <= 3; j++ {
			if j != int(nodeID) {
				peers = append(peers, raft.NodeID(j))
			}
		}

		config := raft.Config{
			ID:                nodeID,
			Peers:             peers,
			ElectionTimeout:   100 * time.Millisecond,
			HeartbeatInterval: 50 * time.Millisecond,
			MaxLogEntries:     1000,
		}

		stateMachine := raft.NewKeyValueStateMachine()
		storage := storage.NewMemoryStorage()

		node := raft.NewRaftNode(config, stateMachine, storage, network)
		network.RegisterNode(nodeID, node)

		if err := node.Start(); err != nil {
			t.Fatalf("Failed to start node %d: %v", nodeID, err)
		}

		nodes[i] = node
	}

	// Wait for leader election
	time.Sleep(500 * time.Millisecond)

	// Find the leader
	var leader *raft.RaftNode
	for _, node := range nodes {
		state, _, _ := node.GetState()
		if state == raft.Leader {
			leader = node
			break
		}
	}

	if leader == nil {
		t.Fatal("No leader elected")
	}

	// Submit a command
	command := raft.Command{
		Type:  raft.SetCommand,
		Key:   "test-key",
		Value: "test-value",
	}

	_, err := leader.SubmitCommand(command)
	if err != nil {
		t.Fatalf("Failed to submit command: %v", err)
	}

	// Wait for replication
	time.Sleep(200 * time.Millisecond)

	// Check that all nodes have the command applied
	for i, node := range nodes {
		stateMachine := node.GetStateMachine().(*raft.KeyValueStateMachine)
		value, exists := stateMachine.Get("test-key")
		if !exists {
			t.Errorf("Node %d doesn't have the key", i+1)
		} else if value != "test-value" {
			t.Errorf("Node %d has wrong value: got %s, want test-value", i+1, value)
		}
	}

	t.Log("All nodes have consistent state")

	// Clean up
	for _, node := range nodes {
		node.Stop()
	}
} 