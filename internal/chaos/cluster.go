package chaos

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naufalandya/raft-kv-jepsen/internal/kv"
	"github.com/naufalandya/raft-kv-jepsen/internal/linearizability"
	"github.com/naufalandya/raft-kv-jepsen/internal/network"
	"github.com/naufalandya/raft-kv-jepsen/internal/raft"
)

// ClusterConfig configures a simulated Raft-KV cluster.
type ClusterConfig struct {
	NumNodes           int
	Seed               uint64
	SnapshotThreshold  int
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration
}

// InvariantReport captures the results of Raft safety invariant checks.
type InvariantReport struct {
	ElectionSafetyOK      bool   `json:"election_safety_ok"`
	LogMatchingOK         bool   `json:"log_matching_ok"`
	StateConvergenceOK    bool   `json:"state_convergence_ok"`
	ObservedTerms         int    `json:"observed_terms"`
	ObservedLeaderChanges int    `json:"observed_leader_changes"`
	Violation             string `json:"violation,omitempty"`
}

// Cluster manages a multi-node Raft-KV cluster running over SimNetwork with
// durable storage per node and continuous Election Safety auditing.
type Cluster struct {
	mu      sync.Mutex
	cfg     ClusterConfig
	net     *network.SimNetwork
	peers   []int
	storage []*raft.MemoryStorage
	servers []*kv.Server
	crashed []bool
	clerks  []*kv.Clerk

	leaderMu      sync.Mutex
	leadersByTerm map[uint64][]int
	leaderChanges int
}

// NewCluster initializes and starts a simulated Raft-KV cluster.
func NewCluster(cfg ClusterConfig) *Cluster {
	if cfg.NumNodes <= 0 {
		cfg.NumNodes = 5
	}
	if cfg.Seed == 0 {
		cfg.Seed = 42
	}
	if cfg.ElectionTimeoutMin <= 0 {
		cfg.ElectionTimeoutMin = 70 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = 140 * time.Millisecond
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 20 * time.Millisecond
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = 55 * time.Millisecond
	}

	net := network.NewSimNetwork(cfg.Seed)
	net.SetCopier(raft.CopyRPC)

	peers := make([]int, cfg.NumNodes)
	for i := 0; i < cfg.NumNodes; i++ {
		peers[i] = i
	}

	c := &Cluster{
		cfg:           cfg,
		net:           net,
		peers:         peers,
		storage:       make([]*raft.MemoryStorage, cfg.NumNodes),
		servers:       make([]*kv.Server, cfg.NumNodes),
		crashed:       make([]bool, cfg.NumNodes),
		leadersByTerm: make(map[uint64][]int),
	}

	for i := 0; i < cfg.NumNodes; i++ {
		c.storage[i] = raft.NewMemoryStorage()
		c.startNodeLocked(i, 0)
	}

	return c
}

func (c *Cluster) startNodeLocked(id int, restartGen uint64) {
	applyCh := make(chan raft.ApplyMsg, 256)
	rcfg := raft.Config{
		ID:                 id,
		Peers:              c.peers,
		ElectionTimeoutMin: c.cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: c.cfg.ElectionTimeoutMax,
		HeartbeatInterval:  c.cfg.HeartbeatInterval,
		RPCTimeout:         c.cfg.RPCTimeout,
		Seed:               c.cfg.Seed + uint64(id+1)*1009 + restartGen*7919,
		OnBecomeLeader: func(term uint64, nodeID int) {
			c.leaderMu.Lock()
			defer c.leaderMu.Unlock()
			existing := c.leadersByTerm[term]
			if !slices.Contains(existing, nodeID) {
				c.leadersByTerm[term] = append(existing, nodeID)
				c.leaderChanges++
			}
		},
	}

	node := raft.NewNode(rcfg, c.storage[id], c.net, applyCh)
	srv := kv.NewServer(id, node, applyCh, c.cfg.SnapshotThreshold)
	c.servers[id] = srv
	c.crashed[id] = false
	c.net.SetNodeCrashed(id, false)
	c.net.Register(id, node.HandleRPC)
	srv.Start()
}

// Stop shuts down all servers in the cluster cleanly.
func (c *Cluster) Stop() {
	c.mu.Lock()
	servers := slices.Clone(c.servers)
	c.mu.Unlock()

	for i, srv := range servers {
		c.net.Unregister(i)
		if srv != nil {
			srv.Stop()
		}
	}
}

// Network returns the underlying chaos network simulator.
func (c *Cluster) Network() *network.SimNetwork {
	return c.net
}

// Server returns the current KV server instance for nodeID.
func (c *Cluster) Server(nodeID int) *kv.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	if nodeID < 0 || nodeID >= len(c.servers) {
		return nil
	}
	return c.servers[nodeID]
}

// Servers returns a slice copy of all current KV servers.
func (c *Cluster) Servers() []*kv.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.servers)
}

// NewClerk registers and returns a retrying KV clerk bound to this cluster.
func (c *Cluster) NewClerk(clientID int64) *kv.Clerk {
	c.mu.Lock()
	defer c.mu.Unlock()
	ck := kv.NewClerk(clientID, slices.Clone(c.servers))
	c.clerks = append(c.clerks, ck)
	return ck
}

// CrashNode hard-stops nodeID while preserving its durable Storage.
func (c *Cluster) CrashNode(nodeID int) {
	c.mu.Lock()
	srv := c.servers[nodeID]
	c.crashed[nodeID] = true
	c.net.SetNodeCrashed(nodeID, true)
	c.net.Unregister(nodeID)
	c.mu.Unlock()

	if srv != nil {
		srv.Stop()
	}
}

// RestartNode restarts a previously crashed node from its durable Storage.
func (c *Cluster) RestartNode(nodeID int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.startNodeLocked(nodeID, uint64(time.Now().UnixNano()))
	srvs := slices.Clone(c.servers)
	for _, ck := range c.clerks {
		ck.SetServers(srvs)
	}
}

// WaitForLeader waits until at least one non-crashed node in `subset` (or all
// nodes if subset is nil) is Leader, returning its ID and term.
// When multiple leaders exist (e.g., an isolated old leader plus a new majority
// leader), WaitForLeader returns the leader with the highest term.
func (c *Cluster) WaitForLeader(ctx context.Context, subset ...int) (int, uint64, error) {
	allowed := make(map[int]bool)
	if len(subset) > 0 {
		for _, id := range subset {
			allowed[id] = true
		}
	}

	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()

	for {
		c.mu.Lock()
		bestID := -1
		var bestTerm uint64
		for i, srv := range c.servers {
			if srv == nil || c.crashed[i] {
				continue
			}
			if len(allowed) > 0 && !allowed[i] {
				continue
			}
			term, isLeader := srv.Raft().IsLeader()
			if isLeader && (bestID == -1 || term > bestTerm) {
				bestID = i
				bestTerm = term
			}
		}
		c.mu.Unlock()

		if bestID != -1 {
			return bestID, bestTerm, nil
		}

		select {
		case <-ctx.Done():
			return -1, 0, fmt.Errorf("timed out waiting for leader: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// WaitForConvergence waits until all non-crashed nodes have identical KV maps
// and lastApplied >= minApplied.
func (c *Cluster) WaitForConvergence(ctx context.Context, minApplied uint64) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for {
		if c.isConverged(minApplied) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster did not converge before deadline: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (c *Cluster) isConverged(minApplied uint64) bool {
	c.mu.Lock()
	servers := slices.Clone(c.servers)
	crashed := slices.Clone(c.crashed)
	c.mu.Unlock()

	var ref map[string]string
	for i, srv := range servers {
		if srv == nil || crashed[i] {
			continue
		}
		st := srv.Stats()
		if st.LastApplied < minApplied {
			return false
		}
		snap := srv.SnapshotCopy()
		if ref == nil {
			ref = snap
			continue
		}
		if !maps.Equal(ref, snap) {
			return false
		}
	}
	return ref != nil
}

// CheckInvariants audits Raft Election Safety, Log Matching, and optional state
// convergence across all live nodes.
func (c *Cluster) CheckInvariants(requireConvergence bool) InvariantReport {
	rep := InvariantReport{
		ElectionSafetyOK:   true,
		LogMatchingOK:      true,
		StateConvergenceOK: true,
	}

	// 1. Election Safety: at most one leader elected per term across the entire run.
	c.leaderMu.Lock()
	rep.ObservedTerms = len(c.leadersByTerm)
	rep.ObservedLeaderChanges = c.leaderChanges
	for term, ids := range c.leadersByTerm {
		if len(ids) > 1 {
			rep.ElectionSafetyOK = false
			rep.Violation = fmt.Sprintf("Election Safety violated: term %d had multiple leaders %v", term, ids)
			break
		}
	}
	c.leaderMu.Unlock()

	c.mu.Lock()
	servers := slices.Clone(c.servers)
	crashed := slices.Clone(c.crashed)
	c.mu.Unlock()

	type nodeLog struct {
		id      int
		commit  uint64
		entries map[uint64]raft.LogEntry
	}
	var logs []nodeLog
	var refState map[string]string

	for i, srv := range servers {
		if srv == nil || crashed[i] {
			continue
		}
		st := srv.Raft().Status()
		_, _, entries := srv.Raft().LogCopy()
		m := make(map[uint64]raft.LogEntry, len(entries))
		for _, e := range entries {
			m[e.Index] = e
		}
		logs = append(logs, nodeLog{id: i, commit: st.CommitIndex, entries: m})

		if requireConvergence {
			kvSnap := srv.SnapshotCopy()
			if refState == nil {
				refState = kvSnap
			} else if !maps.Equal(refState, kvSnap) {
				rep.StateConvergenceOK = false
				if rep.Violation == "" {
					rep.Violation = fmt.Sprintf("State divergence detected on node %d", i)
				}
			}
		}
	}

	// 2. Log Matching & Committed Prefix Agreement:
	//    - If two logs contain an entry with the same index and term, the command must match.
	//    - For committed entries present on two nodes at the same index, both term and command must match.
	for i := 0; i < len(logs); i++ {
		for j := i + 1; j < len(logs); j++ {
			a, b := logs[i], logs[j]
			minCommit := min(a.commit, b.commit)
			for idx, ea := range a.entries {
				eb, ok := b.entries[idx]
				if !ok {
					continue
				}
				if ea.Term == eb.Term && !bytes.Equal(ea.Command, eb.Command) {
					rep.LogMatchingOK = false
					if rep.Violation == "" {
						rep.Violation = fmt.Sprintf("Log Matching violated at index %d term %d between nodes %d and %d", idx, ea.Term, a.id, b.id)
					}
					return rep
				}
				if idx <= minCommit && (ea.Term != eb.Term || !bytes.Equal(ea.Command, eb.Command)) {
					rep.LogMatchingOK = false
					if rep.Violation == "" {
						rep.Violation = fmt.Sprintf("Committed log mismatch at index %d between nodes %d (term %d) and %d (term %d)", idx, a.id, ea.Term, b.id, eb.Term)
					}
					return rep
				}
			}
		}
	}

	return rep
}

// AggregateMetrics sums Raft & KV operational counters across all servers.
type AggregateMetrics struct {
	DedupHits          uint64 `json:"dedup_hits"`
	SnapshotsTaken     uint64 `json:"snapshots_taken"`
	SnapshotsSent      uint64 `json:"snapshots_sent"`
	SnapshotsInstalled uint64 `json:"snapshots_installed"`
	ReadIndexConfirmed uint64 `json:"read_index_confirmed"`
	ReadIndexRejected  uint64 `json:"read_index_rejected"`
	MaxTerm            uint64 `json:"max_term"`
	MaxCommitIndex     uint64 `json:"max_commit_index"`
}

// Metrics aggregates Raft and KV counters across all servers.
func (c *Cluster) Metrics() AggregateMetrics {
	c.mu.Lock()
	servers := slices.Clone(c.servers)
	c.mu.Unlock()

	var m AggregateMetrics
	for _, srv := range servers {
		if srv == nil {
			continue
		}
		ks := srv.Stats()
		rs := srv.Raft().Status()
		m.DedupHits += ks.DedupHits
		m.SnapshotsTaken += ks.SnapshotsTaken
		m.SnapshotsSent += rs.SnapshotsSent
		m.SnapshotsInstalled += rs.SnapshotsInstalled
		m.ReadIndexConfirmed += rs.ReadIndexConfirmed
		m.ReadIndexRejected += rs.ReadIndexRejected
		if rs.Term > m.MaxTerm {
			m.MaxTerm = rs.Term
		}
		if rs.CommitIndex > m.MaxCommitIndex {
			m.MaxCommitIndex = rs.CommitIndex
		}
	}
	return m
}

// HistoryRecorder records client operations with strictly monotonic timestamps
// for exact linearizability checking.
type HistoryRecorder struct {
	mu    sync.Mutex
	start time.Time
	seq   atomic.Int64
	ops   []linearizability.Operation
}

// NewHistoryRecorder creates a new history recorder.
func NewHistoryRecorder() *HistoryRecorder {
	return &HistoryRecorder{start: time.Now()}
}

// Now returns a monotonic timestamp relative to recorder creation.
func (h *HistoryRecorder) Now() int64 {
	return time.Since(h.start).Nanoseconds()
}

// Add appends a completed or indeterminate operation to the history.
func (h *HistoryRecorder) Add(op linearizability.Operation) {
	op.ID = int(h.seq.Add(1))
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

// Operations returns a copy of all recorded operations.
func (h *HistoryRecorder) Operations() []linearizability.Operation {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.ops)
}
