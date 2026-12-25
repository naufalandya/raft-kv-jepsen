package kv

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naufalandya/raft-kv-jepsen/internal/raft"
)

var (
	// ErrTimeout indicates a client operation did not complete before its deadline.
	ErrTimeout = errors.New("kv: operation timed out")
	// ErrStaleCommand indicates a command was superseded by a newer sequence number.
	ErrStaleCommand = errors.New("kv: stale duplicate command")
)

// OpKind identifies a replicated state machine write command.
type OpKind string

const (
	OpPut OpKind = "PUT"
	OpCAS OpKind = "CAS"
)

// Command is the deterministic payload replicated through the Raft log.
type Command struct {
	Op       OpKind `json:"op"`
	Key      string `json:"key"`
	Value    string `json:"value"`
	Expected string `json:"expected,omitempty"`
	ClientID int64  `json:"client_id"`
	SeqNum   uint64 `json:"seq_num"`
}

// OpResult holds the deterministic outcome of an applied state machine operation.
type OpResult struct {
	Value     string `json:"value,omitempty"`
	Found     bool   `json:"found,omitempty"`
	Swapped   bool   `json:"swapped,omitempty"`
	PrevValue string `json:"prev_value,omitempty"`
}

type dedupEntry struct {
	SeqNum uint64   `json:"seq_num"`
	Result OpResult `json:"result"`
}

type snapshotPayload struct {
	Store map[string]string    `json:"store"`
	Dedup map[int64]dedupEntry `json:"dedup"`
}

type applyWaiter struct {
	term uint64
	ch   chan applyOutcome
}

type applyOutcome struct {
	result OpResult
	err    error
}

// ServerStats exposes KV state machine metrics.
type ServerStats struct {
	NodeID            int
	LastApplied       uint64
	LastSnapshotIndex uint64
	KeyCount          int
	DedupHits         uint64
	SnapshotsTaken    uint64
	SnapshotsLoaded   uint64
}

// Server wraps a Raft consensus node with a linearizable replicated KV state
// machine, client idempotency deduplication table, ReadIndex linearizable reads,
// and automatic log compaction via snapshots.
type Server struct {
	mu                sync.Mutex
	id                int
	raft              *raft.Node
	applyCh           chan raft.ApplyMsg
	store             map[string]string
	dedup             map[int64]dedupEntry
	lastApplied       uint64
	lastSnapshotIndex uint64
	snapshotThreshold uint64

	waiters     map[uint64][]applyWaiter
	appliedCond *sync.Cond

	stopOnce sync.Once
	stopCh   chan struct{}
	stopped  bool
	wg       sync.WaitGroup

	dedupHits       atomic.Uint64
	snapshotsTaken  atomic.Uint64
	snapshotsLoaded atomic.Uint64
}

// NewServer creates a KV server backed by a Raft node.
// If snapshotThreshold > 0, the server automatically snapshots and compacts the
// Raft log every snapshotThreshold applied entries.
func NewServer(id int, node *raft.Node, applyCh chan raft.ApplyMsg, snapshotThreshold int) *Server {
	if snapshotThreshold < 0 {
		snapshotThreshold = 0
	}
	s := &Server{
		id:                id,
		raft:              node,
		applyCh:           applyCh,
		store:             make(map[string]string),
		dedup:             make(map[int64]dedupEntry),
		snapshotThreshold: uint64(snapshotThreshold),
		waiters:           make(map[uint64][]applyWaiter),
		stopCh:            make(chan struct{}),
	}
	s.appliedCond = sync.NewCond(&s.mu)
	return s
}

// Start activates the underlying Raft node and the state machine apply loop.
func (s *Server) Start() {
	s.raft.Start()
	s.wg.Add(1)
	go s.applyLoop()
}

// Stop halts both the KV apply loop and the underlying Raft node cleanly.
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopped = true
		close(s.stopCh)
		for idx, ws := range s.waiters {
			for _, w := range ws {
				select {
				case w.ch <- applyOutcome{err: raft.ErrStopped}:
				default:
				}
			}
			delete(s.waiters, idx)
		}
		s.appliedCond.Broadcast()
		s.mu.Unlock()
	})
	s.raft.Stop()
	s.wg.Wait()
}

// ID returns the server's node ID.
func (s *Server) ID() int {
	return s.id
}

// Raft returns the underlying Raft consensus node.
func (s *Server) Raft() *raft.Node {
	return s.raft
}

// Stats returns a snapshot of KV server metrics.
func (s *Server) Stats() ServerStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return ServerStats{
		NodeID:            s.id,
		LastApplied:       s.lastApplied,
		LastSnapshotIndex: s.lastSnapshotIndex,
		KeyCount:          len(s.store),
		DedupHits:         s.dedupHits.Load(),
		SnapshotsTaken:    s.snapshotsTaken.Load(),
		SnapshotsLoaded:   s.snapshotsLoaded.Load(),
	}
}

// Put executes a replicated, idempotent Put(key, value) via Raft consensus.
func (s *Server) Put(ctx context.Context, clientID int64, seqNum uint64, key, value string) error {
	_, err := s.proposeAndWait(ctx, Command{
		Op:       OpPut,
		Key:      key,
		Value:    value,
		ClientID: clientID,
		SeqNum:   seqNum,
	})
	return err
}

// CompareAndSwap executes an atomic, linearizable, idempotent CAS via Raft.
// An unset key compares equal to expected == "".
func (s *Server) CompareAndSwap(ctx context.Context, clientID int64, seqNum uint64, key, expected, newValue string) (bool, string, error) {
	res, err := s.proposeAndWait(ctx, Command{
		Op:       OpCAS,
		Key:      key,
		Value:    newValue,
		Expected: expected,
		ClientID: clientID,
		SeqNum:   seqNum,
	})
	if err != nil {
		return false, "", err
	}
	return res.Swapped, res.PrevValue, nil
}

// Get executes a linearizable read using the Raft ReadIndex protocol:
//  1. Leader confirms quorum leadership via heartbeat round (`raft.ReadIndex`).
//  2. Server waits until state machine has applied through `readIndex`.
//  3. Server reads the key from the local state machine.
func (s *Server) Get(ctx context.Context, key string) (string, bool, error) {
	readIdx, err := s.raft.ReadIndex(ctx)
	if err != nil {
		return "", false, err
	}
	if err := s.waitApplied(ctx, readIdx); err != nil {
		return "", false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return "", false, raft.ErrStopped
	}
	val, ok := s.store[key]
	return val, ok, nil
}

// GetUnsafeLocal serves a read directly from the leader's local state machine
// WITHOUT ReadIndex quorum confirmation.
//
// WARNING: This is intentionally unsafe under network partitions (a partitioned
// deposed leader still believes it is Leader and serves stale pre-partition
// values). It exists exclusively to demonstrate and verify stale-read detection
// in the Jepsen chaos linearizability suite.
func (s *Server) GetUnsafeLocal(_ context.Context, key string) (string, bool, error) {
	_, isLeader := s.raft.IsLeader()
	if !isLeader {
		return "", false, raft.ErrNotLeader
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return "", false, raft.ErrStopped
	}
	val, ok := s.store[key]
	return val, ok, nil
}

// SnapshotCopy returns a deep copy of the current local KV map for inspection.
func (s *Server) SnapshotCopy() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.store)
}

func (s *Server) proposeAndWait(ctx context.Context, cmd Command) (OpResult, error) {
	payload, err := json.Marshal(cmd)
	if err != nil {
		return OpResult{}, err
	}

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return OpResult{}, raft.ErrStopped
	}
	// Fast path: if this exact (clientID, seqNum) was already applied AND we can
	// still confirm leadership via Propose (or ReadIndex), wait via Raft so we
	// never serve cached write results from a deposed leader.
	s.mu.Unlock()

	index, term, isLeader := s.raft.Propose(payload)
	if !isLeader {
		return OpResult{}, raft.ErrNotLeader
	}

	ch := make(chan applyOutcome, 1)
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return OpResult{}, raft.ErrStopped
	}
	// Guard against the apply loop having already applied this index before we
	// registered the waiter.
	if s.lastApplied >= index {
		if prev, ok := s.dedup[cmd.ClientID]; ok && prev.SeqNum == cmd.SeqNum {
			res := prev.Result
			s.mu.Unlock()
			return res, nil
		}
		s.mu.Unlock()
		return OpResult{}, raft.ErrNotLeader
	}
	s.waiters[index] = append(s.waiters[index], applyWaiter{term: term, ch: ch})
	s.mu.Unlock()

	defer s.removeWaiter(index, ch)

	// Periodically verify this node hasn't lost leadership in `term` so callers
	// fail over promptly during partitions/elections.
	checkTicker := time.NewTicker(20 * time.Millisecond)
	defer checkTicker.Stop()

	for {
		select {
		case out := <-ch:
			return out.result, out.err
		case <-checkTicker.C:
			curTerm, stillLeader := s.raft.IsLeader()
			if !stillLeader || curTerm != term {
				return OpResult{}, raft.ErrNotLeader
			}
		case <-ctx.Done():
			return OpResult{}, ErrTimeout
		case <-s.stopCh:
			return OpResult{}, raft.ErrStopped
		}
	}
}

func (s *Server) removeWaiter(index uint64, ch chan applyOutcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ws := s.waiters[index]
	for i, w := range ws {
		if w.ch == ch {
			ws = append(ws[:i], ws[i+1:]...)
			break
		}
	}
	if len(ws) == 0 {
		delete(s.waiters, index)
	} else {
		s.waiters[index] = ws
	}
}

func (s *Server) waitApplied(ctx context.Context, target uint64) error {
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.appliedCond.Broadcast()
			s.mu.Unlock()
		case <-s.stopCh:
			s.mu.Lock()
			s.appliedCond.Broadcast()
			s.mu.Unlock()
		case <-done:
		}
	}()
	defer close(done)

	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.stopped && s.lastApplied < target {
		if ctx.Err() != nil {
			return ErrTimeout
		}
		s.appliedCond.Wait()
	}
	if s.stopped {
		return raft.ErrStopped
	}
	return nil
}

func (s *Server) applyLoop() {
	defer s.wg.Done()

	for {
		select {
		case <-s.stopCh:
			return
		case msg, ok := <-s.applyCh:
			if !ok {
				return
			}
			if msg.SnapshotValid {
				s.applySnapshot(msg)
			} else if msg.CommandValid {
				s.applyCommand(msg)
			}
		}
	}
}

func (s *Server) applySnapshot(msg raft.ApplyMsg) {
	var snap snapshotPayload
	if len(msg.Snapshot) > 0 {
		if err := json.Unmarshal(msg.Snapshot, &snap); err != nil {
			return
		}
	}
	if snap.Store == nil {
		snap.Store = make(map[string]string)
	}
	if snap.Dedup == nil {
		snap.Dedup = make(map[int64]dedupEntry)
	}

	s.mu.Lock()
	if msg.SnapshotIndex <= s.lastApplied {
		s.mu.Unlock()
		return
	}
	s.store = snap.Store
	s.dedup = snap.Dedup
	s.lastApplied = msg.SnapshotIndex
	s.lastSnapshotIndex = msg.SnapshotIndex
	s.snapshotsLoaded.Add(1)

	// Any waiters below or at SnapshotIndex can no longer be satisfied by individual commands.
	for idx, ws := range s.waiters {
		if idx <= msg.SnapshotIndex {
			for _, w := range ws {
				select {
				case w.ch <- applyOutcome{err: raft.ErrNotLeader}:
				default:
				}
			}
			delete(s.waiters, idx)
		}
	}
	s.appliedCond.Broadcast()
	s.mu.Unlock()
}

func (s *Server) applyCommand(msg raft.ApplyMsg) {
	var cmd Command
	isNoop := len(msg.Command) == 0
	if !isNoop {
		if err := json.Unmarshal(msg.Command, &cmd); err != nil {
			return
		}
	}

	s.mu.Lock()
	if msg.CommandIndex <= s.lastApplied {
		s.mu.Unlock()
		return
	}

	var outcome applyOutcome
	if !isNoop {
		if prev, ok := s.dedup[cmd.ClientID]; ok && cmd.SeqNum <= prev.SeqNum {
			s.dedupHits.Add(1)
			if cmd.SeqNum == prev.SeqNum {
				outcome = applyOutcome{result: prev.Result}
			} else {
				outcome = applyOutcome{err: ErrStaleCommand}
			}
		} else {
			res := s.executeLocked(cmd)
			s.dedup[cmd.ClientID] = dedupEntry{
				SeqNum: cmd.SeqNum,
				Result: res,
			}
			outcome = applyOutcome{result: res}
		}
	}

	s.lastApplied = msg.CommandIndex

	if ws, ok := s.waiters[msg.CommandIndex]; ok {
		for _, w := range ws {
			out := outcome
			if w.term != msg.CommandTerm {
				out = applyOutcome{err: raft.ErrNotLeader}
			}
			select {
			case w.ch <- out:
			default:
			}
		}
		delete(s.waiters, msg.CommandIndex)
	}

	shouldSnap := s.snapshotThreshold > 0 && (s.lastApplied-s.lastSnapshotIndex) >= s.snapshotThreshold
	var snapBytes []byte
	snapIdx := s.lastApplied
	if shouldSnap {
		payload := snapshotPayload{
			Store: s.store,
			Dedup: s.dedup,
		}
		if b, err := json.Marshal(payload); err == nil {
			snapBytes = b
			s.lastSnapshotIndex = snapIdx
		} else {
			shouldSnap = false
		}
	}

	s.appliedCond.Broadcast()
	s.mu.Unlock()

	if shouldSnap {
		if err := s.raft.Snapshot(snapIdx, snapBytes); err == nil {
			s.snapshotsTaken.Add(1)
		}
	}
}

func (s *Server) executeLocked(cmd Command) OpResult {
	switch cmd.Op {
	case OpPut:
		s.store[cmd.Key] = cmd.Value
		return OpResult{Value: cmd.Value, Found: true}
	case OpCAS:
		cur, exists := s.store[cmd.Key]
		matches := (!exists && cmd.Expected == "") || (exists && cur == cmd.Expected)
		if matches {
			s.store[cmd.Key] = cmd.Value
			return OpResult{
				Swapped:   true,
				PrevValue: cur,
				Value:     cmd.Value,
				Found:     true,
			}
		}
		return OpResult{
			Swapped:   false,
			PrevValue: cur,
			Value:     cur,
			Found:     exists,
		}
	default:
		return OpResult{}
	}
}

// Clerk is an idempotent, leader-discovering KV client that automatically
// retries across leader failovers and transient network faults using a unique
// (ClientID, SeqNum) pair per write/CAS operation.
type Clerk struct {
	clientID    int64
	seqNum      atomic.Uint64
	mu          sync.Mutex
	servers     []*Server
	leaderHint  int
	attemptWait time.Duration
	isReachable func(nodeID int) bool
}

// NewClerk constructs a retrying client bound to a set of KV servers.
func NewClerk(clientID int64, servers []*Server) *Clerk {
	return &Clerk{
		clientID:    clientID,
		servers:     servers,
		attemptWait: 180 * time.Millisecond,
	}
}

// SetServers updates the server slice (e.g., after a node restart creates a new Server instance).
func (c *Clerk) SetServers(servers []*Server) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.servers = servers
}

// SetReachabilityFilter restricts which nodes the client is allowed to contact
// (useful for simulating a client situated on one side of a network partition).
func (c *Clerk) SetReachabilityFilter(fn func(nodeID int) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.isReachable = fn
}

// SetAttemptTimeout sets the per-attempt timeout before failing over to the next peer.
func (c *Clerk) SetAttemptTimeout(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > 0 {
		c.attemptWait = d
	}
}

// ClientID returns this clerk's unique identifier.
func (c *Clerk) ClientID() int64 {
	return c.clientID
}

// Put writes key=value with automatic failover and idempotent retries.
func (c *Clerk) Put(ctx context.Context, key, value string) error {
	seq := c.seqNum.Add(1)
	return c.retryLoop(ctx, func(attemptCtx context.Context, srv *Server) error {
		return srv.Put(attemptCtx, c.clientID, seq, key, value)
	})
}

// CompareAndSwap atomically updates key from expected to newValue with
// automatic failover and idempotent retries.
func (c *Clerk) CompareAndSwap(ctx context.Context, key, expected, newValue string) (bool, string, error) {
	seq := c.seqNum.Add(1)
	var swapped bool
	var prev string
	err := c.retryLoop(ctx, func(attemptCtx context.Context, srv *Server) error {
		var err error
		swapped, prev, err = srv.CompareAndSwap(attemptCtx, c.clientID, seq, key, expected, newValue)
		return err
	})
	return swapped, prev, err
}

// Get performs a linearizable read using Raft ReadIndex with automatic leader failover.
func (c *Clerk) Get(ctx context.Context, key string) (string, bool, error) {
	var val string
	var found bool
	err := c.retryLoop(ctx, func(attemptCtx context.Context, srv *Server) error {
		var err error
		val, found, err = srv.Get(attemptCtx, key)
		return err
	})
	return val, found, err
}

func (c *Clerk) retryLoop(ctx context.Context, call func(attemptCtx context.Context, srv *Server) error) error {
	for {
		c.mu.Lock()
		servers := append([]*Server(nil), c.servers...)
		hint := c.leaderHint
		attemptWait := c.attemptWait
		filter := c.isReachable
		c.mu.Unlock()

		if len(servers) == 0 {
			return raft.ErrNotLeader
		}
		if hint < 0 || hint >= len(servers) {
			hint = 0
		}

		// Try hinted leader first, then scan peers.
		tried := false
		for i := 0; i < len(servers); i++ {
			if ctx.Err() != nil {
				return ErrTimeout
			}
			idx := (hint + i) % len(servers)
			srv := servers[idx]
			if srv == nil {
				continue
			}
			if filter != nil && !filter(srv.ID()) {
				continue
			}
			tried = true

			attemptCtx, cancel := context.WithTimeout(ctx, attemptWait)
			err := call(attemptCtx, srv)
			cancel()

			if err == nil {
				c.mu.Lock()
				c.leaderHint = idx
				c.mu.Unlock()
				return nil
			}

			// If this server knows a leader ID, steer hint toward it on next iteration.
			if lid := srv.Raft().LeaderID(); lid >= 0 {
				for j, cand := range servers {
					if cand != nil && cand.ID() == lid {
						c.mu.Lock()
						c.leaderHint = j
						c.mu.Unlock()
						break
					}
				}
			}
		}

		backoff := 15 * time.Millisecond
		if !tried {
			backoff = 25 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return ErrTimeout
		case <-time.After(backoff):
		}
	}
}
