package raft

// HandleRequestVote handles a RequestVote RPC
func (n *RaftNode) HandleRequestVote(request RequestVoteRequest) RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := RequestVoteResponse{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	// Reply false if term < currentTerm (§5.1)
	if request.Term < n.currentTerm {
		return response
	}

	// If RPC request or response contains term T > currentTerm:
	// set currentTerm = T, convert to follower (§5.1)
	if request.Term > n.currentTerm {
		n.becomeFollower(request.Term, 0)
		response.Term = request.Term
	}

	// Grant vote if:
	// 1. votedFor is null or candidateId
	// 2. candidate's log is at least as up-to-date as receiver's log
	if (n.votedFor == 0 || n.votedFor == request.CandidateID) &&
		n.isLogUpToDate(request.LastLogIndex, request.LastLogTerm) {
		
		n.votedFor = request.CandidateID
		n.saveVotedFor()
		response.VoteGranted = true
		
		// Reset election timer
		n.resetElectionTimer()
	}

	return response
}

// HandleAppendEntries handles an AppendEntries RPC
func (n *RaftNode) HandleAppendEntries(request AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := AppendEntriesResponse{
		Term:    n.currentTerm,
		Success: false,
	}

	// Reply false if term < currentTerm (§5.1)
	if request.Term < n.currentTerm {
		return response
	}

	// If RPC request or response contains term T > currentTerm:
	// set currentTerm = T, convert to follower (§5.1)
	if request.Term > n.currentTerm {
		n.becomeFollower(request.Term, request.LeaderID)
		response.Term = request.Term
	}

	// If AppendEntries RPC received from new leader: convert to follower
	if request.Term == n.currentTerm {
		n.becomeFollower(request.Term, request.LeaderID)
	}

	// Reply false if log doesn't contain an entry at prevLogIndex
	// whose term matches prevLogTerm (§5.3)
	if !n.checkLogConsistency(request.PrevLogIndex, request.PrevLogTerm) {
		// Return conflict information for optimization
		response.ConflictIndex = n.getConflictIndex(request.PrevLogIndex)
		response.ConflictTerm = n.getConflictTerm(request.PrevLogIndex)
		return response
	}

	// If an existing entry conflicts with a new one (same index
	// but different terms), delete the existing entry and all that
	// follow it (§5.3)
	n.truncateConflictingEntries(request.PrevLogIndex, request.Entries)

	// Append any new entries not already in the log
	if len(request.Entries) > 0 {
		n.appendNewEntries(request.PrevLogIndex, request.Entries)
	}

	// If leaderCommit > commitIndex, set commitIndex =
	// min(leaderCommit, index of last new entry)
	if request.LeaderCommit > n.commitIndex {
		lastNewEntryIndex := n.getLastLogIndex()
		if request.LeaderCommit < lastNewEntryIndex {
			n.commitIndex = request.LeaderCommit
		} else {
			n.commitIndex = lastNewEntryIndex
		}
	}

	response.Success = true
	return response
}

// HandleInstallSnapshot handles an InstallSnapshot RPC
func (n *RaftNode) HandleInstallSnapshot(request InstallSnapshotRequest) InstallSnapshotResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := InstallSnapshotResponse{
		Term: n.currentTerm,
	}

	// Reply immediately if term < currentTerm
	if request.Term < n.currentTerm {
		return response
	}

	// If RPC request or response contains term T > currentTerm:
	// set currentTerm = T, convert to follower
	if request.Term > n.currentTerm {
		n.becomeFollower(request.Term, request.LeaderID)
		response.Term = request.Term
	}

	// If InstallSnapshot RPC received from new leader: convert to follower
	if request.Term == n.currentTerm {
		n.becomeFollower(request.Term, request.LeaderID)
	}

	// Install snapshot
	n.installSnapshot(request.Data, request.LastIncludedIndex, request.LastIncludedTerm)

	return response
}

// Helper methods for RPC handling

// isLogUpToDate checks if the candidate's log is at least as up-to-date as receiver's log
func (n *RaftNode) isLogUpToDate(candidateLastIndex LogIndex, candidateLastTerm Term) bool {
	lastIndex := n.getLastLogIndex()
	lastTerm := n.getLastLogTerm()

	// Raft determines which of two logs is more up-to-date by comparing the index and term of the last entries in the logs.
	// If the logs have last entries with different terms, then the log with the later term is more up-to-date.
	// If the logs end with the same term, then whichever log is longer is more up-to-date.
	if candidateLastTerm != lastTerm {
		return candidateLastTerm > lastTerm
	}
	return candidateLastIndex >= lastIndex
}

// checkLogConsistency checks if the log contains an entry at prevLogIndex whose term matches prevLogTerm
func (n *RaftNode) checkLogConsistency(prevLogIndex LogIndex, prevLogTerm Term) bool {
	if prevLogIndex == 0 {
		return true // No previous entry
	}

	if prevLogIndex > n.getLastLogIndex() {
		return false // Log doesn't contain an entry at prevLogIndex
	}

	entry := n.getLogEntry(prevLogIndex)
	if entry == nil {
		return false
	}

	return entry.Term == prevLogTerm
}

// getConflictIndex returns the index of the first entry in the conflicting term
func (n *RaftNode) getConflictIndex(prevLogIndex LogIndex) LogIndex {
	if prevLogIndex > n.getLastLogIndex() {
		return n.getLastLogIndex() + 1
	}

	entry := n.getLogEntry(prevLogIndex)
	if entry == nil {
		return 1
	}

	// Find the first entry in the conflicting term
	for idx := prevLogIndex; idx > 0; idx-- {
		e := n.getLogEntry(idx)
		if e == nil || e.Term != entry.Term {
			return idx + 1
		}
	}

	return 1
}

// getConflictTerm returns the term of the conflicting entry
func (n *RaftNode) getConflictTerm(prevLogIndex LogIndex) Term {
	if prevLogIndex > n.getLastLogIndex() {
		return 0
	}

	entry := n.getLogEntry(prevLogIndex)
	if entry == nil {
		return 0
	}

	return entry.Term
}

// truncateConflictingEntries truncates conflicting entries and all that follow
func (n *RaftNode) truncateConflictingEntries(prevLogIndex LogIndex, entries []LogEntry) {
	if len(entries) == 0 {
		return
	}

	// Find the first conflicting entry
	conflictIndex := prevLogIndex + 1
	for _, entry := range entries {
		if conflictIndex > n.getLastLogIndex() {
			break
		}

		logEntry := n.getLogEntry(conflictIndex)
		if logEntry == nil || logEntry.Term != entry.Term {
			// Truncate from this point
			if conflictIndex <= LogIndex(len(n.log)) {
				n.log = n.log[:conflictIndex-1]
			}
			break
		}

		conflictIndex++
	}
}

// appendNewEntries appends new entries to the log
func (n *RaftNode) appendNewEntries(prevLogIndex LogIndex, entries []LogEntry) {
	if len(entries) == 0 {
		return
	}

	// Start appending from the position after prevLogIndex
	startIndex := prevLogIndex + 1

	for i, entry := range entries {
		entry.Index = startIndex + LogIndex(i)
		entry.Term = n.currentTerm

		// If this entry would be beyond the current log, append it
		if entry.Index > n.getLastLogIndex() {
			n.log = append(n.log, entry)
		} else {
			// Replace existing entry
			logIndex := entry.Index - 1
			if int(logIndex) < len(n.log) {
				n.log[logIndex] = entry
			}
		}
	}

	// Save the updated log
	n.saveLog()
}

// installSnapshot installs a snapshot
func (n *RaftNode) installSnapshot(data []byte, lastIncludedIndex LogIndex, lastIncludedTerm Term) {
	// Save snapshot
	n.storage.SaveSnapshot(data, lastIncludedIndex, lastIncludedTerm)

	// Truncate log up to lastIncludedIndex
	if lastIncludedIndex > 0 && lastIncludedIndex <= n.getLastLogIndex() {
		n.log = n.log[lastIncludedIndex:]
	}

	// Update commit index and last applied
	if lastIncludedIndex > n.commitIndex {
		n.commitIndex = lastIncludedIndex
	}
	if lastIncludedIndex > n.lastApplied {
		n.lastApplied = lastIncludedIndex
	}

	// Restore state machine from snapshot
	n.stateMachine.Restore(data)
} 