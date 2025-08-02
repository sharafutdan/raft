package raft

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// RaftNode represents a single Raft node
type RaftNode struct {
	mu sync.RWMutex

	// Configuration
	config Config

	// Persistent state (on all servers)
	currentTerm Term
	votedFor    NodeID
	log         []LogEntry

	// Volatile state (on all servers)
	commitIndex LogIndex
	lastApplied LogIndex

	// Volatile state (on leaders, reinitialized after election)
	nextIndex  map[NodeID]LogIndex
	matchIndex map[NodeID]LogIndex

	// Current state
	state RaftState
	leaderID NodeID

	// Election state
	electionTimer *time.Timer
	votesReceived int
	votesNeeded   int

	// Components
	stateMachine StateMachine
	storage      Storage
	network      Network

	// Channels for communication
	stopCh chan struct{}
	doneCh chan struct{}

	// Context for cancellation
	ctx    context.Context
	cancel context.CancelFunc
}

// NewRaftNode creates a new Raft node
func NewRaftNode(config Config, stateMachine StateMachine, storage Storage, network Network) *RaftNode {
	ctx, cancel := context.WithCancel(context.Background())
	
	node := &RaftNode{
		config:       config,
		stateMachine: stateMachine,
		storage:      storage,
		network:      network,
		nextIndex:    make(map[NodeID]LogIndex),
		matchIndex:   make(map[NodeID]LogIndex),
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
		ctx:          ctx,
		cancel:       cancel,
	}

	// Initialize from storage
	node.loadPersistentState()
	
	// Initialize leader state
	for _, peerID := range config.Peers {
		if peerID != config.ID {
			node.nextIndex[peerID] = node.getLastLogIndex() + 1
			node.matchIndex[peerID] = 0
		}
	}

	return node
}

// Start starts the Raft node
func (n *RaftNode) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Start as follower
	n.becomeFollower(n.currentTerm, 0)
	
	// Start election timer
	n.resetElectionTimer()

	// Start background goroutines
	go n.runElectionTimer()
	go n.runApplyLoop()

	return nil
}

// Stop stops the Raft node
func (n *RaftNode) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}

	select {
	case <-n.stopCh:
		// Already stopped
		return
	default:
		close(n.stopCh)
	}
	
	n.cancel()
	<-n.doneCh
}

// SubmitCommand submits a command to the Raft cluster
func (n *RaftNode) SubmitCommand(command interface{}) (interface{}, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return nil, fmt.Errorf("not leader")
	}

	// Create log entry
	entry := LogEntry{
		Term:    n.currentTerm,
		Index:   n.getLastLogIndex() + 1,
		Command: command,
	}

	// Append to log
	n.log = append(n.log, entry)
	n.saveLog()

	// Replicate to followers
	n.replicateLog()

	return nil, nil
}

// GetState returns the current state of the node
func (n *RaftNode) GetState() (RaftState, Term, NodeID) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state, n.currentTerm, n.leaderID
}

// GetStateMachine returns the state machine
func (n *RaftNode) GetStateMachine() StateMachine {
	return n.stateMachine
}

// becomeFollower transitions the node to follower state
func (n *RaftNode) becomeFollower(term Term, leaderID NodeID) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = 0
		n.saveTerm()
		n.saveVotedFor()
	}

	n.state = Follower
	n.leaderID = leaderID
	n.votesReceived = 0
	n.votesNeeded = 0
}

// becomeCandidate transitions the node to candidate state
func (n *RaftNode) becomeCandidate() {
	n.currentTerm++
	n.state = Candidate
	n.leaderID = 0
	n.votedFor = n.config.ID
	n.votesReceived = 1 // Vote for self
	n.votesNeeded = (len(n.config.Peers) + 1) / 2 // Majority
	n.saveTerm()
	n.saveVotedFor()

	// Request votes from all peers
	n.requestVotes()
}

// becomeLeader transitions the node to leader state
func (n *RaftNode) becomeLeader() {
	n.state = Leader
	n.leaderID = n.config.ID
	n.votesReceived = 0
	n.votesNeeded = 0

	// Initialize leader state
	for _, peerID := range n.config.Peers {
		if peerID != n.config.ID {
			n.nextIndex[peerID] = n.getLastLogIndex() + 1
			n.matchIndex[peerID] = 0
		}
	}

	// Send initial empty AppendEntries RPCs
	n.sendHeartbeats()
}

// runElectionTimer runs the election timer
func (n *RaftNode) runElectionTimer() {
	for {
		select {
		case <-n.electionTimer.C:
			n.mu.Lock()
			if n.state != Leader {
				n.startElection()
			}
			n.mu.Unlock()
		case <-n.stopCh:
			return
		}
	}
}

// runApplyLoop applies committed entries to the state machine
func (n *RaftNode) runApplyLoop() {
	defer close(n.doneCh)

	for {
		select {
		case <-n.ctx.Done():
			return
		default:
			n.mu.Lock()
			for n.lastApplied < n.commitIndex {
				n.lastApplied++
				entry := n.getLogEntry(n.lastApplied)
				if entry != nil {
					// Apply to state machine
					n.stateMachine.Apply(entry.Command)
				}
			}
			n.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// startElection starts a new election
func (n *RaftNode) startElection() {
	n.becomeCandidate()
	n.resetElectionTimer()
}

// resetElectionTimer resets the election timer with a random timeout
func (n *RaftNode) resetElectionTimer() {
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}

	// Random timeout between 150-300ms
	timeout := n.config.ElectionTimeout + time.Duration(rand.Int63n(int64(n.config.ElectionTimeout)))
	n.electionTimer = time.NewTimer(timeout)
}

// requestVotes requests votes from all peers
func (n *RaftNode) requestVotes() {
	lastLogIndex := n.getLastLogIndex()
	lastLogTerm := n.getLastLogTerm()

	request := RequestVoteRequest{
		Term:         n.currentTerm,
		CandidateID:  n.config.ID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	for _, peerID := range n.config.Peers {
		if peerID != n.config.ID {
			go n.sendRequestVote(peerID, request)
		}
	}
}

// sendRequestVote sends a RequestVote RPC to a peer
func (n *RaftNode) sendRequestVote(peerID NodeID, request RequestVoteRequest) {
	response, err := n.network.RequestVote(peerID, request)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if response.Term > n.currentTerm {
		n.becomeFollower(response.Term, 0)
		return
	}

	if n.state == Candidate && response.Term == n.currentTerm && response.VoteGranted {
		n.votesReceived++
		if n.votesReceived >= n.votesNeeded {
			n.becomeLeader()
		}
	}
}

// sendHeartbeats sends heartbeats to all followers
func (n *RaftNode) sendHeartbeats() {
	for _, peerID := range n.config.Peers {
		if peerID != n.config.ID {
			go n.sendAppendEntries(peerID, []LogEntry{}, true)
		}
	}
}

// replicateLog replicates log entries to followers
func (n *RaftNode) replicateLog() {
	for _, peerID := range n.config.Peers {
		if peerID != n.config.ID {
			go n.replicateToPeer(peerID)
		}
	}
}

// replicateToPeer replicates log entries to a specific peer
func (n *RaftNode) replicateToPeer(peerID NodeID) {
	for {
		n.mu.RLock()
		if n.state != Leader {
			n.mu.RUnlock()
			return
		}

		nextIdx := n.nextIndex[peerID]
		entries := n.getLogEntriesFrom(nextIdx)
		prevLogIndex := nextIdx - 1
		prevLogTerm := n.getLogTerm(prevLogIndex)
		n.mu.RUnlock()

		request := AppendEntriesRequest{
			Term:         n.currentTerm,
			LeaderID:     n.config.ID,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: n.commitIndex,
		}

		response, err := n.network.AppendEntries(peerID, request)
		if err != nil {
			return
		}

		n.mu.Lock()
		if response.Term > n.currentTerm {
			n.becomeFollower(response.Term, 0)
			n.mu.Unlock()
			return
		}

		if n.state == Leader && response.Term == n.currentTerm {
			if response.Success {
				n.nextIndex[peerID] = nextIdx + LogIndex(len(entries))
				n.matchIndex[peerID] = n.nextIndex[peerID] - 1
				n.updateCommitIndex()
			} else {
				// Decrement nextIndex and retry
				if n.nextIndex[peerID] > 1 {
					n.nextIndex[peerID]--
				}
			}
		}
		n.mu.Unlock()
	}
}

// sendAppendEntries sends AppendEntries RPC to a peer
func (n *RaftNode) sendAppendEntries(peerID NodeID, entries []LogEntry, isHeartbeat bool) {
	n.mu.RLock()
	nextIdx := n.nextIndex[peerID]
	prevLogIndex := nextIdx - 1
	prevLogTerm := n.getLogTerm(prevLogIndex)
	n.mu.RUnlock()

	request := AppendEntriesRequest{
		Term:         n.currentTerm,
		LeaderID:     n.config.ID,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}

	response, err := n.network.AppendEntries(peerID, request)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if response.Term > n.currentTerm {
		n.becomeFollower(response.Term, 0)
		return
	}

	if n.state == Leader && response.Term == n.currentTerm {
		if response.Success {
			if !isHeartbeat {
				n.nextIndex[peerID] = nextIdx + LogIndex(len(entries))
				n.matchIndex[peerID] = n.nextIndex[peerID] - 1
				n.updateCommitIndex()
			}
		} else {
			// Decrement nextIndex and retry
			if n.nextIndex[peerID] > 1 {
				n.nextIndex[peerID]--
			}
		}
	}
}

// updateCommitIndex updates the commit index based on matchIndex
func (n *RaftNode) updateCommitIndex() {
	for i := n.getLastLogIndex(); i > n.commitIndex; i-- {
		if n.getLogTerm(i) == n.currentTerm {
			count := 1 // Leader always has the entry
			for _, peerID := range n.config.Peers {
				if peerID != n.config.ID && n.matchIndex[peerID] >= i {
					count++
				}
			}
			majority := (len(n.config.Peers) + 1) / 2
			if count >= majority {
				n.commitIndex = i
				break
			}
		}
	}
}

// Helper methods for log operations
func (n *RaftNode) getLastLogIndex() LogIndex {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Index
}

func (n *RaftNode) getLastLogTerm() Term {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Term
}

func (n *RaftNode) getLogEntry(index LogIndex) *LogEntry {
	if index == 0 || index > n.getLastLogIndex() {
		return nil
	}
	return &n.log[index-1]
}

func (n *RaftNode) getLogTerm(index LogIndex) Term {
	if index == 0 {
		return 0
	}
	entry := n.getLogEntry(index)
	if entry == nil {
		return 0
	}
	return entry.Term
}

func (n *RaftNode) getLogEntriesFrom(index LogIndex) []LogEntry {
	if index > n.getLastLogIndex() {
		return []LogEntry{}
	}
	return n.log[index-1:]
}

// Storage operations
func (n *RaftNode) loadPersistentState() {
	if term, err := n.storage.LoadTerm(); err == nil {
		n.currentTerm = term
	}
	if votedFor, err := n.storage.LoadVotedFor(); err == nil {
		n.votedFor = votedFor
	}
	if log, err := n.storage.LoadLog(); err == nil {
		n.log = log
	}
}

func (n *RaftNode) saveTerm() {
	n.storage.SaveTerm(n.currentTerm)
}

func (n *RaftNode) saveVotedFor() {
	n.storage.SaveVotedFor(n.votedFor)
}

func (n *RaftNode) saveLog() {
	n.storage.SaveLog(n.log)
} 