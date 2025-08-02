package raft

import (
	"encoding/json"
	"fmt"
	"sync"
)

// CommandType represents the type of command
type CommandType string

const (
	SetCommand CommandType = "SET"
	GetCommand CommandType = "GET"
	DelCommand CommandType = "DEL"
)

// Command represents a command to be applied to the state machine
type Command struct {
	Type  CommandType `json:"type"`
	Key   string      `json:"key,omitempty"`
	Value string      `json:"value,omitempty"`
}

// KeyValueStateMachine implements a simple key-value store state machine
type KeyValueStateMachine struct {
	mu    sync.RWMutex
	store map[string]string
}

// NewKeyValueStateMachine creates a new key-value state machine
func NewKeyValueStateMachine() *KeyValueStateMachine {
	return &KeyValueStateMachine{
		store: make(map[string]string),
	}
}

// Apply applies a command to the state machine
func (sm *KeyValueStateMachine) Apply(command interface{}) (interface{}, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Try to unmarshal as Command
	var cmd Command
	switch c := command.(type) {
	case Command:
		cmd = c
	case map[string]interface{}:
		// Convert map to Command
		if cmdType, ok := c["type"].(string); ok {
			cmd.Type = CommandType(cmdType)
		}
		if key, ok := c["key"].(string); ok {
			cmd.Key = key
		}
		if value, ok := c["value"].(string); ok {
			cmd.Value = value
		}
	default:
		return nil, fmt.Errorf("unknown command type: %T", command)
	}

	switch cmd.Type {
	case SetCommand:
		sm.store[cmd.Key] = cmd.Value
		return fmt.Sprintf("SET %s = %s", cmd.Key, cmd.Value), nil
		
	case GetCommand:
		value, exists := sm.store[cmd.Key]
		if !exists {
			return nil, fmt.Errorf("key not found: %s", cmd.Key)
		}
		return value, nil
		
	case DelCommand:
		value, exists := sm.store[cmd.Key]
		if !exists {
			return nil, fmt.Errorf("key not found: %s", cmd.Key)
		}
		delete(sm.store, cmd.Key)
		return fmt.Sprintf("DEL %s = %s", cmd.Key, value), nil
		
	default:
		return nil, fmt.Errorf("unknown command type: %s", cmd.Type)
	}
}

// Snapshot creates a snapshot of the current state
func (sm *KeyValueStateMachine) Snapshot() ([]byte, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	
	return json.Marshal(sm.store)
}

// Restore restores the state machine from a snapshot
func (sm *KeyValueStateMachine) Restore(data []byte) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	
	return json.Unmarshal(data, &sm.store)
}

// Get retrieves a value by key
func (sm *KeyValueStateMachine) Get(key string) (string, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	
	value, exists := sm.store[key]
	return value, exists
}

// Set sets a key-value pair
func (sm *KeyValueStateMachine) Set(key, value string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	
	sm.store[key] = value
}

// Delete removes a key
func (sm *KeyValueStateMachine) Delete(key string) bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	
	_, exists := sm.store[key]
	if exists {
		delete(sm.store, key)
	}
	return exists
}

// GetAll returns all key-value pairs
func (sm *KeyValueStateMachine) GetAll() map[string]string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	
	result := make(map[string]string)
	for k, v := range sm.store {
		result[k] = v
	}
	return result
}

// Size returns the number of key-value pairs
func (sm *KeyValueStateMachine) Size() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	
	return len(sm.store)
}

// Clear removes all key-value pairs
func (sm *KeyValueStateMachine) Clear() {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	
	sm.store = make(map[string]string)
} 