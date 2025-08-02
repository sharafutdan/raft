package raft

import (
	"time"
)

// NodeID represents a unique identifier for a Raft node
type NodeID uint64

// Term represents a Raft term number
type Term uint64

// LogIndex represents the index of a log entry
type LogIndex uint64

// RaftState represents the current state of a Raft node
type RaftState int

const (
	Follower RaftState = iota
	Candidate
	Leader
)

// String returns the string representation of RaftState
func (s RaftState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry represents a single entry in the replicated log
type LogEntry struct {
	Term    Term `json:"term"`
	Index   LogIndex `json:"index"`
	Command interface{} `json:"command"`
}

// RequestVoteRequest represents a request for votes during leader election
type RequestVoteRequest struct {
	Term         Term   `json:"term"`
	CandidateID  NodeID `json:"candidate_id"`
	LastLogIndex LogIndex `json:"last_log_index"`
	LastLogTerm  Term   `json:"last_log_term"`
}

// RequestVoteResponse represents a response to a vote request
type RequestVoteResponse struct {
	Term        Term `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

// AppendEntriesRequest represents a request to append entries to the log
type AppendEntriesRequest struct {
	Term         Term      `json:"term"`
	LeaderID     NodeID    `json:"leader_id"`
	PrevLogIndex LogIndex  `json:"prev_log_index"`
	PrevLogTerm  Term      `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit LogIndex  `json:"leader_commit"`
}

// AppendEntriesResponse represents a response to an append entries request
type AppendEntriesResponse struct {
	Term    Term `json:"term"`
	Success bool `json:"success"`
	// If false, provides information about the conflict
	ConflictIndex LogIndex `json:"conflict_index,omitempty"`
	ConflictTerm  Term     `json:"conflict_term,omitempty"`
}

// InstallSnapshotRequest represents a request to install a snapshot
type InstallSnapshotRequest struct {
	Term              Term   `json:"term"`
	LeaderID          NodeID `json:"leader_id"`
	LastIncludedIndex LogIndex `json:"last_included_index"`
	LastIncludedTerm  Term   `json:"last_included_term"`
	Data              []byte `json:"data"`
}

// InstallSnapshotResponse represents a response to an install snapshot request
type InstallSnapshotResponse struct {
	Term Term `json:"term"`
}

// Config represents the configuration for a Raft node
type Config struct {
	ID                NodeID        `json:"id"`
	Peers             []NodeID      `json:"peers"`
	ElectionTimeout   time.Duration `json:"election_timeout"`
	HeartbeatInterval time.Duration `json:"heartbeat_interval"`
	MaxLogEntries     int           `json:"max_log_entries"`
}

// DefaultConfig returns a default configuration
func DefaultConfig() Config {
	return Config{
		ElectionTimeout:   300 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond,
		MaxLogEntries:     1000,
	}
}

// StateMachine represents the interface that applications must implement
type StateMachine interface {
	// Apply applies a command to the state machine
	Apply(command interface{}) (interface{}, error)
	
	// Snapshot creates a snapshot of the current state
	Snapshot() ([]byte, error)
	
	// Restore restores the state machine from a snapshot
	Restore(data []byte) error
}

// Storage represents the interface for persistent storage
type Storage interface {
	// SaveTerm saves the current term
	SaveTerm(term Term) error
	
	// LoadTerm loads the current term
	LoadTerm() (Term, error)
	
	// SaveVotedFor saves the voted for candidate
	SaveVotedFor(candidateID NodeID) error
	
	// LoadVotedFor loads the voted for candidate
	LoadVotedFor() (NodeID, error)
	
	// SaveLog saves log entries
	SaveLog(entries []LogEntry) error
	
	// LoadLog loads log entries
	LoadLog() ([]LogEntry, error)
	
	// SaveSnapshot saves a snapshot
	SaveSnapshot(data []byte, lastIncludedIndex LogIndex, lastIncludedTerm Term) error
	
	// LoadSnapshot loads a snapshot
	LoadSnapshot() ([]byte, LogIndex, Term, error)
}

// Network represents the interface for network communication
type Network interface {
	// RequestVote sends a RequestVote RPC to a peer
	RequestVote(peerID NodeID, request RequestVoteRequest) (RequestVoteResponse, error)
	
	// AppendEntries sends an AppendEntries RPC to a peer
	AppendEntries(peerID NodeID, request AppendEntriesRequest) (AppendEntriesResponse, error)
	
	// InstallSnapshot sends an InstallSnapshot RPC to a peer
	InstallSnapshot(peerID NodeID, request InstallSnapshotRequest) (InstallSnapshotResponse, error)
} 