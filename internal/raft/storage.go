package raft

import "sync"

// PersistedState holds the durable Raft metadata and log required to survive
// node crashes and restarts without violating consensus safety.
type PersistedState struct {
	CurrentTerm       uint64
	VotedFor          int
	Log               []LogEntry
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
}

// Storage persists Raft consensus state and snapshots across restarts.
type Storage interface {
	SaveState(state PersistedState)
	SaveStateAndSnapshot(state PersistedState, snapshot []byte)
	LoadState() (PersistedState, bool)
	LoadSnapshot() []byte
}

// MemoryStorage is a thread-safe in-memory durable storage simulator that
// deep-copies all saved state and survives Raft node crash/restart cycles.
type MemoryStorage struct {
	mu       sync.RWMutex
	hasState bool
	state    PersistedState
	snapshot []byte
}

// NewMemoryStorage creates a fresh MemoryStorage instance.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{}
}

// SaveState atomically persists Raft metadata and log entries.
func (m *MemoryStorage) SaveState(state PersistedState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clonePersistedState(state)
	m.hasState = true
}

// SaveStateAndSnapshot atomically persists Raft metadata, compacted log, and snapshot bytes.
func (m *MemoryStorage) SaveStateAndSnapshot(state PersistedState, snapshot []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clonePersistedState(state)
	m.snapshot = cloneBytes(snapshot)
	m.hasState = true
}

// LoadState returns a deep copy of the persisted Raft state.
func (m *MemoryStorage) LoadState() (PersistedState, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.hasState {
		return PersistedState{}, false
	}
	return clonePersistedState(m.state), true
}

// LoadSnapshot returns a deep copy of the latest persisted snapshot.
func (m *MemoryStorage) LoadSnapshot() []byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneBytes(m.snapshot)
}

func clonePersistedState(s PersistedState) PersistedState {
	cp := PersistedState{
		CurrentTerm:       s.CurrentTerm,
		VotedFor:          s.VotedFor,
		LastIncludedIndex: s.LastIncludedIndex,
		LastIncludedTerm:  s.LastIncludedTerm,
	}
	if len(s.Log) > 0 {
		cp.Log = make([]LogEntry, len(s.Log))
		for i, e := range s.Log {
			cp.Log[i] = e.Clone()
		}
	}
	return cp
}
