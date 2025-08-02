package network

import (
	"fmt"
	"sync"

	"github.com/yourusername/raft/internal/raft"
)

// LocalNetwork implements a local network for testing
type LocalNetwork struct {
	mu    sync.RWMutex
	nodes map[raft.NodeID]*raft.RaftNode
}

// NewLocalNetwork creates a new local network
func NewLocalNetwork() *LocalNetwork {
	return &LocalNetwork{
		nodes: make(map[raft.NodeID]*raft.RaftNode),
	}
}

// RegisterNode registers a node with the network
func (n *LocalNetwork) RegisterNode(nodeID raft.NodeID, node *raft.RaftNode) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[nodeID] = node
}

// UnregisterNode unregisters a node from the network
func (n *LocalNetwork) UnregisterNode(nodeID raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.nodes, nodeID)
}

// RequestVote sends a RequestVote RPC to a peer
func (n *LocalNetwork) RequestVote(peerID raft.NodeID, request raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	n.mu.RLock()
	peer, exists := n.nodes[peerID]
	n.mu.RUnlock()

	if !exists {
		return raft.RequestVoteResponse{}, fmt.Errorf("peer %d not found", peerID)
	}

	return peer.HandleRequestVote(request), nil
}

// AppendEntries sends an AppendEntries RPC to a peer
func (n *LocalNetwork) AppendEntries(peerID raft.NodeID, request raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	n.mu.RLock()
	peer, exists := n.nodes[peerID]
	n.mu.RUnlock()

	if !exists {
		return raft.AppendEntriesResponse{}, fmt.Errorf("peer %d not found", peerID)
	}

	return peer.HandleAppendEntries(request), nil
}

// InstallSnapshot sends an InstallSnapshot RPC to a peer
func (n *LocalNetwork) InstallSnapshot(peerID raft.NodeID, request raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	n.mu.RLock()
	peer, exists := n.nodes[peerID]
	n.mu.RUnlock()

	if !exists {
		return raft.InstallSnapshotResponse{}, fmt.Errorf("peer %d not found", peerID)
	}

	return peer.HandleInstallSnapshot(request), nil
}

// GetNode returns a node by ID
func (n *LocalNetwork) GetNode(nodeID raft.NodeID) (*raft.RaftNode, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	
	node, exists := n.nodes[nodeID]
	return node, exists
}

// GetAllNodes returns all registered nodes
func (n *LocalNetwork) GetAllNodes() map[raft.NodeID]*raft.RaftNode {
	n.mu.RLock()
	defer n.mu.RUnlock()
	
	result := make(map[raft.NodeID]*raft.RaftNode)
	for id, node := range n.nodes {
		result[id] = node
	}
	return result
}

// GetNodeCount returns the number of registered nodes
func (n *LocalNetwork) GetNodeCount() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	
	return len(n.nodes)
} 