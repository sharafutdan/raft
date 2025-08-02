package storage

import (
	"encoding/json"
	"sync"

	"github.com/yourusername/raft/internal/raft"
)

// MemoryStorage implements the Storage interface using in-memory storage
type MemoryStorage struct {
	mu sync.RWMutex

	// Persistent state
	currentTerm raft.Term
	votedFor    raft.NodeID
	log         []raft.LogEntry

	// Snapshot data
	snapshotData           []byte
	lastIncludedIndex      raft.LogIndex
	lastIncludedTerm       raft.Term
}

// NewMemoryStorage creates a new in-memory storage
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		log: make([]raft.LogEntry, 0),
	}
}

// SaveTerm saves the current term
func (s *MemoryStorage) SaveTerm(term raft.Term) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.currentTerm = term
	return nil
}

// LoadTerm loads the current term
func (s *MemoryStorage) LoadTerm() (raft.Term, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentTerm, nil
}

// SaveVotedFor saves the voted for candidate
func (s *MemoryStorage) SaveVotedFor(candidateID raft.NodeID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.votedFor = candidateID
	return nil
}

// LoadVotedFor loads the voted for candidate
func (s *MemoryStorage) LoadVotedFor() (raft.NodeID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.votedFor, nil
}

// SaveLog saves log entries
func (s *MemoryStorage) SaveLog(entries []raft.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = make([]raft.LogEntry, len(entries))
	copy(s.log, entries)
	return nil
}

// LoadLog loads log entries
func (s *MemoryStorage) LoadLog() ([]raft.LogEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	if len(s.log) == 0 {
		return []raft.LogEntry{}, nil
	}
	
	result := make([]raft.LogEntry, len(s.log))
	copy(result, s.log)
	return result, nil
}

// SaveSnapshot saves a snapshot
func (s *MemoryStorage) SaveSnapshot(data []byte, lastIncludedIndex raft.LogIndex, lastIncludedTerm raft.Term) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.snapshotData = make([]byte, len(data))
	copy(s.snapshotData, data)
	s.lastIncludedIndex = lastIncludedIndex
	s.lastIncludedTerm = lastIncludedTerm
	
	// Truncate log entries that are included in the snapshot
	if lastIncludedIndex > 0 && lastIncludedIndex <= raft.LogIndex(len(s.log)) {
		s.log = s.log[lastIncludedIndex:]
	}
	
	return nil
}

// LoadSnapshot loads a snapshot
func (s *MemoryStorage) LoadSnapshot() ([]byte, raft.LogIndex, raft.Term, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	if len(s.snapshotData) == 0 {
		return nil, 0, 0, nil
	}
	
	data := make([]byte, len(s.snapshotData))
	copy(data, s.snapshotData)
	
	return data, s.lastIncludedIndex, s.lastIncludedTerm, nil
}

// GetLogEntry returns a specific log entry by index
func (s *MemoryStorage) GetLogEntry(index raft.LogIndex) *raft.LogEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	if index == 0 || index > raft.LogIndex(len(s.log)) {
		return nil
	}
	
	return &s.log[index-1]
}

// GetLastLogIndex returns the index of the last log entry
func (s *MemoryStorage) GetLastLogIndex() raft.LogIndex {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	if len(s.log) == 0 {
		return 0
	}
	return s.log[len(s.log)-1].Index
}

// GetLastLogTerm returns the term of the last log entry
func (s *MemoryStorage) GetLastLogTerm() raft.Term {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	if len(s.log) == 0 {
		return 0
	}
	return s.log[len(s.log)-1].Term
}

// AppendLogEntry appends a new log entry
func (s *MemoryStorage) AppendLogEntry(entry raft.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.log = append(s.log, entry)
	return nil
}

// TruncateLog truncates the log from the given index
func (s *MemoryStorage) TruncateLog(fromIndex raft.LogIndex) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	if fromIndex > 0 && fromIndex <= raft.LogIndex(len(s.log)) {
		s.log = s.log[:fromIndex-1]
	}
	return nil
}

// Clear clears all stored data
func (s *MemoryStorage) Clear() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.currentTerm = 0
	s.votedFor = 0
	s.log = make([]raft.LogEntry, 0)
	s.snapshotData = nil
	s.lastIncludedIndex = 0
	s.lastIncludedTerm = 0
	
	return nil
}

// Export exports the storage state as JSON (for debugging)
func (s *MemoryStorage) Export() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	data := struct {
		CurrentTerm        raft.Term        `json:"current_term"`
		VotedFor          raft.NodeID      `json:"voted_for"`
		Log               []raft.LogEntry   `json:"log"`
		SnapshotData      []byte           `json:"snapshot_data"`
		LastIncludedIndex raft.LogIndex    `json:"last_included_index"`
		LastIncludedTerm  raft.Term        `json:"last_included_term"`
	}{
		CurrentTerm:        s.currentTerm,
		VotedFor:          s.votedFor,
		Log:               s.log,
		SnapshotData:      s.snapshotData,
		LastIncludedIndex: s.lastIncludedIndex,
		LastIncludedTerm:  s.lastIncludedTerm,
	}
	
	return json.Marshal(data)
} 