package raft

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrNotLeader is returned when a leader-only operation is invoked on a non-leader.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrQuorumLost is returned when the leader cannot confirm quorum leadership.
	ErrQuorumLost = errors.New("raft: quorum confirmation failed")
	// ErrStopped is returned when an operation targets a stopped or crashed node.
	ErrStopped = errors.New("raft: node stopped")
)

const (
	RPCRequestVote     = "Raft.RequestVote"
	RPCAppendEntries   = "Raft.AppendEntries"
	RPCInstallSnapshot = "Raft.InstallSnapshot"
)

// Role is a Raft server's consensus role.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

// String returns the human-readable role name.
func (r Role) String() string {
	switch r {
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

// LogEntry is a single entry in the replicated Raft log.
// A nil Command denotes a Raft-internal no-op entry (used on leader election).
type LogEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// Clone returns a deep copy of the LogEntry.
func (e LogEntry) Clone() LogEntry {
	return LogEntry{
		Index:   e.Index,
		Term:    e.Term,
		Command: cloneBytes(e.Command),
	}
}

// ApplyMsg delivers a committed log entry or an installed snapshot to the state machine.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex uint64
	CommandTerm  uint64

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  uint64
	SnapshotIndex uint64
}

// RequestVoteArgs carries the arguments for the RequestVote RPC.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply carries the result of a RequestVote RPC.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs carries the arguments for the AppendEntries RPC.
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply carries the result of an AppendEntries RPC, including
// fast conflict backtracking fields (ConflictTerm and ConflictIndex).
type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictTerm  uint64
	ConflictIndex uint64
}

// InstallSnapshotArgs carries a full state-machine snapshot from leader to follower.
type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          int
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

// InstallSnapshotReply carries the response to an InstallSnapshot RPC.
type InstallSnapshotReply struct {
	Term uint64
}

// Transport abstracts RPC communication between Raft peers.
type Transport interface {
	Call(ctx context.Context, from, to int, method string, req any) (any, error)
}

// Config configures a Raft node.
type Config struct {
	ID                 int
	Peers              []int // All cluster node IDs, including ID.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration
	Seed               uint64
	OnBecomeLeader     func(term uint64, nodeID int)
}

func (c *Config) applyDefaults() {
	if c.ElectionTimeoutMin <= 0 {
		c.ElectionTimeoutMin = 90 * time.Millisecond
	}
	if c.ElectionTimeoutMax <= c.ElectionTimeoutMin {
		c.ElectionTimeoutMax = c.ElectionTimeoutMin * 2
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 25 * time.Millisecond
	}
	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 60 * time.Millisecond
	}
}

// NodeStatus exposes a race-free snapshot of a Raft node's internal state for
// diagnostics and invariant verification.
type NodeStatus struct {
	ID                 int
	Term               uint64
	Role               Role
	LeaderID           int
	CommitIndex        uint64
	LastApplied        uint64
	BaseIndex          uint64
	BaseTerm           uint64
	LastLogIndex       uint64
	LastLogTerm        uint64
	LogLength          int
	SnapshotsSent      uint64
	SnapshotsInstalled uint64
	ReadIndexConfirmed uint64
	ReadIndexRejected  uint64
	Stopped            bool
}

// CopyRPC deep-copies Raft RPC request and response structs so simulated
// in-process transports never alias slices across node boundaries.
func CopyRPC(v any) any {
	switch m := v.(type) {
	case *RequestVoteArgs:
		cp := *m
		return &cp
	case *RequestVoteReply:
		cp := *m
		return &cp
	case *AppendEntriesArgs:
		cp := *m
		if len(m.Entries) > 0 {
			cp.Entries = make([]LogEntry, len(m.Entries))
			for i, e := range m.Entries {
				cp.Entries[i] = e.Clone()
			}
		} else {
			cp.Entries = nil
		}
		return &cp
	case *AppendEntriesReply:
		cp := *m
		return &cp
	case *InstallSnapshotArgs:
		cp := *m
		cp.Data = cloneBytes(m.Data)
		return &cp
	case *InstallSnapshotReply:
		cp := *m
		return &cp
	default:
		return v
	}
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}
