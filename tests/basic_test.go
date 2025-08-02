package tests

import (
	"testing"
	"time"

	"github.com/yourusername/raft/internal/network"
	"github.com/yourusername/raft/internal/raft"
	"github.com/yourusername/raft/internal/storage"
)

func TestBasicRaftCluster(t *testing.T) {
	// Create a shared network for all nodes
	network := network.NewLocalNetwork()

	// Create 3 nodes
	nodes := make([]*raft.RaftNode, 3)
	for i := 0; i < 3; i++ {
		nodeID := raft.NodeID(i + 1)
		
		// Create peers list (all nodes except self)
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
		defer node.Stop()
	}

	// Wait for leader election
	time.Sleep(500 * time.Millisecond)

	// Check that we have a leader
	var leader *raft.RaftNode
	var leaderID raft.NodeID
	for i, node := range nodes {
		state, _, _ := node.GetState()
		if state == raft.Leader {
			leader = node
			leaderID = raft.NodeID(i + 1)
			break
		}
	}

	if leader == nil {
		t.Fatal("No leader elected")
	}

	t.Logf("Leader elected: Node %d", leaderID)

	// Submit a command to the leader
	command := raft.Command{
		Type:  raft.SetCommand,
		Key:   "test-key",
		Value: "test-value",
	}

	result, err := leader.SubmitCommand(command)
	if err != nil {
		t.Fatalf("Failed to submit command: %v", err)
	}

	t.Logf("Command result: %v", result)

	// Wait for command to be replicated
	time.Sleep(200 * time.Millisecond)

	// Check that all nodes have the same state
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
}

func TestLeaderElection(t *testing.T) {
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
			ElectionTimeout:   200 * time.Millisecond,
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
		defer node.Stop()
	}

	// Wait for initial leader election
	time.Sleep(1 * time.Second)

	// Check that we have exactly one leader
	leaderCount := 0
	var leaderID raft.NodeID
	for i, node := range nodes {
		state, _, _ := node.GetState()
		if state == raft.Leader {
			leaderCount++
			leaderID = raft.NodeID(i + 1)
		}
	}

	if leaderCount != 1 {
		t.Fatalf("Expected exactly 1 leader, got %d", leaderCount)
	}

	t.Logf("Initial leader: Node %d", leaderID)

	// Stop the leader
	leaderIndex := int(leaderID) - 1
	nodes[leaderIndex].Stop()

	// Wait for new leader election
	time.Sleep(1 * time.Second)

	// Check that we have a new leader
	newLeaderCount := 0
	var newLeaderID raft.NodeID
	for i, node := range nodes {
		if i == leaderIndex {
			continue // Skip the stopped node
		}
		state, _, _ := node.GetState()
		if state == raft.Leader {
			newLeaderCount++
			newLeaderID = raft.NodeID(i + 1)
		}
	}

	if newLeaderCount != 1 {
		t.Fatalf("Expected exactly 1 new leader, got %d", newLeaderCount)
	}

	if newLeaderID == leaderID {
		t.Fatal("New leader should be different from the old leader")
	}

	t.Logf("New leader elected: Node %d", newLeaderID)
}

 