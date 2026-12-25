package raft

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Node implements a single Raft consensus server with RequestVote,
// AppendEntries (fast conflict backtracking), ReadIndex linearizable reads,
// and InstallSnapshot log compaction.
type Node struct {
	mu sync.Mutex

	cfg       Config
	transport Transport
	storage   Storage
	applyCh   chan ApplyMsg

	// Persistent state on all servers.
	currentTerm uint64
	votedFor    int
	log         []LogEntry // log[0] is sentinel {Index: baseIndex, Term: baseTerm}
	snapshot    []byte

	// Volatile state on all servers.
	commitIndex uint64
	lastApplied uint64
	role        Role
	leaderID    int

	// Volatile state on leaders.
	nextIndex  map[int]uint64
	matchIndex map[int]uint64

	// Pending snapshot queued for ordered delivery on applyCh.
	pendingSnapshot *ApplyMsg

	// Election timing.
	lastContact     time.Time
	electionTimeout time.Duration
	rng             *rand.Rand

	// Coordination primitives.
	applyCond   *sync.Cond
	commitCond  *sync.Cond
	replicateCh chan struct{}
	stopOnce    sync.Once
	stopCh      chan struct{}
	stopCtx     context.Context
	cancelStop  context.CancelFunc
	stopped     bool
	started     bool
	wg          sync.WaitGroup

	// Metrics.
	snapshotsSent      atomic.Uint64
	snapshotsInstalled atomic.Uint64
	readIndexConfirmed atomic.Uint64
	readIndexRejected  atomic.Uint64
}

// NewNode constructs a Raft node backed by the given storage and transport.
// Call Start() to activate election, replication, and apply loops.
func NewNode(cfg Config, storage Storage, transport Transport, applyCh chan ApplyMsg) *Node {
	cfg.applyDefaults()
	peers := slices.Clone(cfg.Peers)
	cfg.Peers = peers

	if storage == nil {
		storage = NewMemoryStorage()
	}

	seed := cfg.Seed
	if seed == 0 {
		seed = uint64(cfg.ID+1) * 0x9e3779b97f4a7c15
	}

	stopCtx, cancelStop := context.WithCancel(context.Background())

	n := &Node{
		cfg:         cfg,
		transport:   transport,
		storage:     storage,
		applyCh:     applyCh,
		votedFor:    -1,
		leaderID:    -1,
		role:        Follower,
		log:         []LogEntry{{Index: 0, Term: 0}},
		nextIndex:   make(map[int]uint64, len(peers)),
		matchIndex:  make(map[int]uint64, len(peers)),
		rng:         rand.New(rand.NewPCG(seed, seed^0xbf58476d1ce4e5b9)),
		replicateCh: make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		stopCtx:     stopCtx,
		cancelStop:  cancelStop,
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.commitCond = sync.NewCond(&n.mu)

	// Restore persisted state if restarting from durable storage.
	if st, ok := storage.LoadState(); ok {
		n.currentTerm = st.CurrentTerm
		n.votedFor = st.VotedFor
		if len(st.Log) > 0 {
			n.log = st.Log
		} else {
			n.log = []LogEntry{{Index: st.LastIncludedIndex, Term: st.LastIncludedTerm}}
		}
		n.snapshot = storage.LoadSnapshot()
		if st.LastIncludedIndex > 0 {
			n.commitIndex = st.LastIncludedIndex
			n.lastApplied = st.LastIncludedIndex
			if len(n.snapshot) > 0 {
				n.pendingSnapshot = &ApplyMsg{
					SnapshotValid: true,
					Snapshot:      cloneBytes(n.snapshot),
					SnapshotTerm:  st.LastIncludedTerm,
					SnapshotIndex: st.LastIncludedIndex,
				}
			}
		}
	}

	n.lastContact = time.Now()
	n.electionTimeout = n.randomElectionTimeoutLocked()
	return n
}

// Start launches the Raft background loops.
func (n *Node) Start() {
	n.mu.Lock()
	if n.started || n.stopped {
		n.mu.Unlock()
		return
	}
	n.started = true
	n.lastContact = time.Now()
	n.electionTimeout = n.randomElectionTimeoutLocked()
	n.mu.Unlock()

	n.wg.Add(3)
	go n.electionLoop()
	go n.leaderLoop()
	go n.applyLoop()
}

// Stop halts all background loops and waits for goroutines to exit cleanly.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.stopped = true
		n.cancelStop()
		close(n.stopCh)
		n.applyCond.Broadcast()
		n.commitCond.Broadcast()
		n.mu.Unlock()
	})
	n.wg.Wait()
}

// HandleRPC dispatches an incoming simulated RPC to the corresponding handler.
func (n *Node) HandleRPC(ctx context.Context, _ int, method string, req any) (any, error) {
	n.mu.Lock()
	stopped := n.stopped
	n.mu.Unlock()
	if stopped {
		return nil, ErrStopped
	}

	switch method {
	case RPCRequestVote:
		args := req.(*RequestVoteArgs)
		return n.handleRequestVote(args), nil
	case RPCAppendEntries:
		args := req.(*AppendEntriesArgs)
		return n.handleAppendEntries(args), nil
	case RPCInstallSnapshot:
		args := req.(*InstallSnapshotArgs)
		return n.handleInstallSnapshot(args), nil
	default:
		return nil, ErrStopped
	}
}

// Propose appends a command to the leader's log and triggers replication.
// Returns (index, term, isLeader).
func (n *Node) Propose(command []byte) (uint64, uint64, bool) {
	n.mu.Lock()
	if n.stopped || n.role != Leader {
		term := n.currentTerm
		n.mu.Unlock()
		return 0, term, false
	}

	entry := LogEntry{
		Index:   n.lastIndexLocked() + 1,
		Term:    n.currentTerm,
		Command: cloneBytes(command),
	}
	n.log = append(n.log, entry)
	n.persistLocked()

	// Single-node cluster can commit immediately.
	if len(n.cfg.Peers) == 1 {
		n.advanceCommitIndexLocked()
	}

	idx, term := entry.Index, entry.Term
	n.mu.Unlock()

	n.signalReplicate()
	return idx, term, true
}

// ReadIndex implements the Raft ReadIndex linearizable read protocol (Raft §8):
//  1. Verify this node is Leader and has committed an entry in its current term.
//  2. Capture readIndex = commitIndex.
//  3. Confirm quorum leadership via a fresh AppendEntries heartbeat round.
//  4. Return readIndex so the state machine can wait until lastApplied >= readIndex.
//
// If this leader has been partitioned into a minority or deposed, quorum
// confirmation fails and ErrQuorumLost or ErrNotLeader is returned.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	term := n.currentTerm

	// Step 1: Ensure at least one entry from currentTerm is committed.
	// Our leader appends a no-op entry immediately upon election, so this
	// normally succeeds on the first heartbeat round.
	for !n.stopped && n.role == Leader && n.currentTerm == term && !n.hasCommittedInTermLocked(term) {
		n.mu.Unlock()
		n.signalReplicate()

		if err := n.waitCommitInTerm(ctx, term); err != nil {
			n.readIndexRejected.Add(1)
			return 0, ErrQuorumLost
		}
		n.mu.Lock()
	}

	if n.stopped {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role != Leader || n.currentTerm != term {
		n.readIndexRejected.Add(1)
		n.mu.Unlock()
		return 0, ErrNotLeader
	}

	// Step 2: Capture readIndex after confirming current-term commit.
	readIdx := n.commitIndex
	peers := make([]int, 0, len(n.cfg.Peers)-1)
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			peers = append(peers, p)
		}
	}
	n.mu.Unlock()

	quorum := len(n.cfg.Peers)/2 + 1
	if quorum <= 1 {
		n.readIndexConfirmed.Add(1)
		return readIdx, nil
	}

	// Step 3: Confirm leadership with a fresh quorum heartbeat round.
	// Retry rounds within ctx deadline to tolerate transient packet drops while
	// still rejecting partitioned minority leaders when ctx expires.
	for {
		ok, steppedDown := n.confirmLeadershipRound(ctx, term, peers, quorum)
		if steppedDown {
			n.readIndexRejected.Add(1)
			return 0, ErrNotLeader
		}
		if ok {
			n.mu.Lock()
			stillLeader := !n.stopped && n.role == Leader && n.currentTerm == term
			n.mu.Unlock()
			if !stillLeader {
				n.readIndexRejected.Add(1)
				return 0, ErrNotLeader
			}
			n.readIndexConfirmed.Add(1)
			return readIdx, nil
		}

		// Retry briefly until ctx expires (covers transient packet loss).
		select {
		case <-ctx.Done():
			n.readIndexRejected.Add(1)
			return 0, ErrQuorumLost
		case <-n.stopCh:
			return 0, ErrStopped
		case <-time.After(min(n.cfg.HeartbeatInterval, 15*time.Millisecond)):
			n.mu.Lock()
			stillLeader := !n.stopped && n.role == Leader && n.currentTerm == term
			n.mu.Unlock()
			if !stillLeader {
				n.readIndexRejected.Add(1)
				return 0, ErrNotLeader
			}
		}
	}
}

func (n *Node) confirmLeadershipRound(ctx context.Context, term uint64, peers []int, quorum int) (confirmed bool, steppedDown bool) {
	type probeResult struct {
		acked    bool
		higher   bool
		peerTerm uint64
	}

	roundTimeout := n.cfg.RPCTimeout
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem < roundTimeout {
			roundTimeout = rem
		}
	}
	if roundTimeout <= 0 {
		return false, false
	}

	roundCtx, cancel := context.WithTimeout(ctx, roundTimeout)
	defer cancel()

	resCh := make(chan probeResult, len(peers))

	for _, peer := range peers {
		go func(peerID int) {
			n.mu.Lock()
			if n.stopped || n.role != Leader || n.currentTerm != term {
				n.mu.Unlock()
				resCh <- probeResult{higher: true}
				return
			}
			prevIdx := n.lastIndexLocked()
			prevTerm := n.lastTermLocked()
			leaderCommit := n.commitIndex
			n.mu.Unlock()

			args := &AppendEntriesArgs{
				Term:         term,
				LeaderID:     n.cfg.ID,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  prevTerm,
				Entries:      nil,
				LeaderCommit: leaderCommit,
			}

			raw, err := n.transport.Call(roundCtx, n.cfg.ID, peerID, RPCAppendEntries, args)
			if err != nil {
				resCh <- probeResult{}
				return
			}
			reply := raw.(*AppendEntriesReply)
			if reply.Term > term {
				resCh <- probeResult{higher: true, peerTerm: reply.Term}
				return
			}
			// Any reply at our term confirms this peer has not moved to a higher term.
			resCh <- probeResult{acked: reply.Term == term}
		}(peer)
	}

	acks := 1 // self
	failures := 0
	maxFailures := len(n.cfg.Peers) - quorum

	for i := 0; i < len(peers); i++ {
		select {
		case r := <-resCh:
			if r.higher {
				if r.peerTerm > term {
					n.mu.Lock()
					if r.peerTerm > n.currentTerm {
						n.becomeFollowerLocked(r.peerTerm, -1)
						n.persistLocked()
					}
					n.mu.Unlock()
				}
				return false, true
			}
			if r.acked {
				acks++
				if acks >= quorum {
					return true, false
				}
			} else {
				failures++
				if failures > maxFailures {
					return false, false
				}
			}
		case <-roundCtx.Done():
			return false, false
		case <-n.stopCh:
			return false, true
		}
	}
	return acks >= quorum, false
}

// Snapshot compacts the Raft log up through `index` and persists the state
// machine snapshot. Entries <= index are discarded from memory.
func (n *Node) Snapshot(index uint64, data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return ErrStopped
	}
	baseIdx := n.baseIndexLocked()
	if index <= baseIdx || index > n.lastIndexLocked() || index > n.commitIndex {
		return nil
	}

	offset := index - baseIdx
	snapTerm := n.log[offset].Term

	// Build compacted log with sentinel at index 0.
	remaining := len(n.log) - int(offset)
	newLog := make([]LogEntry, remaining)
	newLog[0] = LogEntry{Index: index, Term: snapTerm}
	for i := 1; i < remaining; i++ {
		newLog[i] = n.log[int(offset)+i]
	}

	n.log = newLog
	n.snapshot = cloneBytes(data)
	n.persistWithSnapshotLocked()
	return nil
}

// IsLeader returns the current term and whether this node believes it is Leader.
func (n *Node) IsLeader() (uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, !n.stopped && n.role == Leader
}

// LeaderID returns this node's last known leader ID (-1 if unknown).
func (n *Node) LeaderID() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Status returns a snapshot of the node's Raft state for inspection and tests.
func (n *Node) Status() NodeStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	return NodeStatus{
		ID:                 n.cfg.ID,
		Term:               n.currentTerm,
		Role:               n.role,
		LeaderID:           n.leaderID,
		CommitIndex:        n.commitIndex,
		LastApplied:        n.lastApplied,
		BaseIndex:          n.baseIndexLocked(),
		BaseTerm:           n.baseTermLocked(),
		LastLogIndex:       n.lastIndexLocked(),
		LastLogTerm:        n.lastTermLocked(),
		LogLength:          len(n.log) - 1,
		SnapshotsSent:      n.snapshotsSent.Load(),
		SnapshotsInstalled: n.snapshotsInstalled.Load(),
		ReadIndexConfirmed: n.readIndexConfirmed.Load(),
		ReadIndexRejected:  n.readIndexRejected.Load(),
		Stopped:            n.stopped,
	}
}

// LogCopy returns a deep copy of the node's current uncompacted log entries
// (excluding the sentinel entry at index 0) for safety invariant checks.
func (n *Node) LogCopy() (baseIndex uint64, baseTerm uint64, entries []LogEntry) {
	n.mu.Lock()
	defer n.mu.Unlock()
	baseIndex = n.log[0].Index
	baseTerm = n.log[0].Term
	if len(n.log) > 1 {
		entries = make([]LogEntry, len(n.log)-1)
		for i := 1; i < len(n.log); i++ {
			entries[i-1] = n.log[i].Clone()
		}
	}
	return baseIndex, baseTerm, entries
}

// --- RPC Handlers ---

func (n *Node) handleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &RequestVoteReply{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	if args.Term < n.currentTerm {
		return reply
	}

	dirty := false
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term, -1)
		dirty = true
	}

	reply.Term = n.currentTerm

	myLastIdx := n.lastIndexLocked()
	myLastTerm := n.lastTermLocked()
	upToDate := args.LastLogTerm > myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIdx)

	if (n.votedFor == -1 || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.lastContact = time.Now()
		n.electionTimeout = n.randomElectionTimeoutLocked()
		reply.VoteGranted = true
		dirty = true
	}

	if dirty {
		n.persistLocked()
	}
	return reply
}

func (n *Node) handleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &AppendEntriesReply{
		Term:    n.currentTerm,
		Success: false,
	}

	if args.Term < n.currentTerm {
		return reply
	}

	dirty := false
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term, args.LeaderID)
		dirty = true
	} else {
		if n.role != Follower {
			n.role = Follower
		}
		n.leaderID = args.LeaderID
	}

	n.lastContact = time.Now()
	n.electionTimeout = n.randomElectionTimeoutLocked()
	reply.Term = n.currentTerm

	baseIdx := n.baseIndexLocked()
	prevIdx := args.PrevLogIndex
	prevTerm := args.PrevLogTerm
	entries := args.Entries

	// Handle delayed/reordered AppendEntries whose PrevLogIndex falls behind our snapshot.
	if prevIdx < baseIdx {
		overlap := baseIdx - prevIdx
		if uint64(len(entries)) <= overlap {
			if args.LeaderCommit > n.commitIndex {
				lastNew := min(args.LeaderCommit, baseIdx)
				if lastNew > n.commitIndex {
					n.commitIndex = lastNew
					n.applyCond.Signal()
					n.commitCond.Broadcast()
				}
			}
			if dirty {
				n.persistLocked()
			}
			reply.Success = true
			return reply
		}
		// Verify the boundary entry matches our snapshot's last included term.
		if entries[overlap-1].Term != n.baseTermLocked() {
			if dirty {
				n.persistLocked()
			}
			reply.ConflictIndex = baseIdx + 1
			return reply
		}
		prevIdx = baseIdx
		prevTerm = n.baseTermLocked()
		entries = entries[overlap:]
	}

	// Fast conflict backtracking: follower log is shorter than PrevLogIndex.
	if prevIdx > n.lastIndexLocked() {
		if dirty {
			n.persistLocked()
		}
		reply.ConflictIndex = n.lastIndexLocked() + 1
		return reply
	}

	// Fast conflict backtracking: term mismatch at PrevLogIndex.
	localPrevTerm := n.log[prevIdx-baseIdx].Term
	if localPrevTerm != prevTerm {
		conflictTerm := localPrevTerm
		firstIdx := prevIdx
		for firstIdx > baseIdx && n.log[firstIdx-1-baseIdx].Term == conflictTerm {
			firstIdx--
		}
		if firstIdx == baseIdx {
			firstIdx = baseIdx + 1
		}
		if dirty {
			n.persistLocked()
		}
		reply.ConflictTerm = conflictTerm
		reply.ConflictIndex = firstIdx
		return reply
	}

	// Log matches at prevIdx. Append any new entries, truncating only on conflict.
	for i, e := range entries {
		idx := e.Index
		if idx <= n.lastIndexLocked() {
			if n.log[idx-baseIdx].Term != e.Term {
				n.log = n.log[:idx-baseIdx]
				for _, rem := range entries[i:] {
					n.log = append(n.log, rem.Clone())
				}
				dirty = true
				break
			}
		} else {
			for _, rem := range entries[i:] {
				n.log = append(n.log, rem.Clone())
			}
			dirty = true
			break
		}
	}

	if dirty {
		n.persistLocked()
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := prevIdx + uint64(len(entries))
		if lastNew > n.lastIndexLocked() {
			lastNew = n.lastIndexLocked()
		}
		newCommit := min(args.LeaderCommit, lastNew)
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCond.Signal()
			n.commitCond.Broadcast()
		}
	}

	reply.Success = true
	return reply
}

func (n *Node) handleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &InstallSnapshotReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply
	}

	dirty := false
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term, args.LeaderID)
		dirty = true
	} else {
		if n.role != Follower {
			n.role = Follower
		}
		n.leaderID = args.LeaderID
	}

	n.lastContact = time.Now()
	n.electionTimeout = n.randomElectionTimeoutLocked()
	reply.Term = n.currentTerm

	// Ignore stale or already-committed snapshots.
	if args.LastIncludedIndex <= n.baseIndexLocked() || args.LastIncludedIndex <= n.commitIndex {
		if dirty {
			n.persistLocked()
		}
		return reply
	}

	baseIdx := n.baseIndexLocked()
	var newLog []LogEntry
	if args.LastIncludedIndex <= n.lastIndexLocked() &&
		n.log[args.LastIncludedIndex-baseIdx].Term == args.LastIncludedTerm {
		// Retain log entries strictly after LastIncludedIndex.
		offset := int(args.LastIncludedIndex - baseIdx)
		newLog = make([]LogEntry, len(n.log)-offset)
		newLog[0] = LogEntry{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}
		copy(newLog[1:], n.log[offset+1:])
	} else {
		newLog = []LogEntry{{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}}
	}

	n.log = newLog
	n.snapshot = cloneBytes(args.Data)
	n.commitIndex = args.LastIncludedIndex
	n.lastApplied = args.LastIncludedIndex
	n.persistWithSnapshotLocked()

	n.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      cloneBytes(args.Data),
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	n.snapshotsInstalled.Add(1)
	n.applyCond.Signal()
	n.commitCond.Broadcast()

	return reply
}

// --- Background Loops ---

func (n *Node) electionLoop() {
	defer n.wg.Done()

	tick := min(n.cfg.ElectionTimeoutMin/4, 15*time.Millisecond)
	if tick < 5*time.Millisecond {
		tick = 5 * time.Millisecond
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return
			}
			if n.role != Leader && time.Since(n.lastContact) >= n.electionTimeout {
				n.startElectionLocked()
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) startElectionLocked() {
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.cfg.ID
	n.leaderID = -1
	n.lastContact = time.Now()
	n.electionTimeout = n.randomElectionTimeoutLocked()
	n.persistLocked()

	term := n.currentTerm
	lastIdx := n.lastIndexLocked()
	lastTerm := n.lastTermLocked()
	peers := slices.Clone(n.cfg.Peers)
	quorum := len(peers)/2 + 1

	if quorum <= 1 {
		n.becomeLeaderLocked()
		return
	}

	var votes atomic.Int32
	votes.Store(1) // vote for self

	for _, peer := range peers {
		if peer == n.cfg.ID {
			continue
		}
		go func(peerID int) {
			ctx, cancel := context.WithTimeout(n.stopCtx, n.cfg.RPCTimeout)
			defer cancel()

			args := &RequestVoteArgs{
				Term:         term,
				CandidateID:  n.cfg.ID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}

			raw, err := n.transport.Call(ctx, n.cfg.ID, peerID, RPCRequestVote, args)
			if err != nil {
				return
			}
			reply := raw.(*RequestVoteReply)

			n.mu.Lock()
			defer n.mu.Unlock()

			if n.stopped {
				return
			}
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term, -1)
				n.persistLocked()
				return
			}
			if n.role != Candidate || n.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				if int(votes.Add(1)) == quorum {
					n.becomeLeaderLocked()
				}
			}
		}(peer)
	}
}

func (n *Node) becomeFollowerLocked(term uint64, leaderID int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = -1
	}
	n.role = Follower
	n.leaderID = leaderID
	n.commitCond.Broadcast()
}

func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.cfg.ID

	// Raft §8: append a no-op entry in the new term so the leader immediately
	// establishes a current-term commit for linearizable ReadIndex reads.
	noopIdx := n.lastIndexLocked() + 1
	n.log = append(n.log, LogEntry{
		Index:   noopIdx,
		Term:    n.currentTerm,
		Command: nil,
	})
	n.persistLocked()

	for _, p := range n.cfg.Peers {
		if p == n.cfg.ID {
			continue
		}
		n.nextIndex[p] = noopIdx
		n.matchIndex[p] = 0
	}

	if len(n.cfg.Peers) == 1 {
		n.advanceCommitIndexLocked()
	}

	term := n.currentTerm
	cb := n.cfg.OnBecomeLeader
	if cb != nil {
		// Invoke callback asynchronously so it cannot deadlock on n.mu.
		go cb(term, n.cfg.ID)
	}

	n.signalReplicate()
}

func (n *Node) leaderLoop() {
	defer n.wg.Done()

	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.broadcastReplication()
		case <-n.replicateCh:
			n.broadcastReplication()
		}
	}
}

func (n *Node) broadcastReplication() {
	n.mu.Lock()
	if n.stopped || n.role != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	peers := slices.Clone(n.cfg.Peers)
	n.mu.Unlock()

	for _, p := range peers {
		if p == n.cfg.ID {
			continue
		}
		go n.replicateToPeer(p, term)
	}
}

func (n *Node) replicateToPeer(peerID int, term uint64) {
	n.mu.Lock()
	if n.stopped || n.role != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}

	baseIdx := n.baseIndexLocked()
	nextIdx := n.nextIndex[peerID]
	if nextIdx == 0 {
		nextIdx = n.lastIndexLocked() + 1
		n.nextIndex[peerID] = nextIdx
	}

	// If peer needs entries that have been compacted away, send InstallSnapshot.
	if nextIdx <= baseIdx {
		snapArgs := &InstallSnapshotArgs{
			Term:              term,
			LeaderID:          n.cfg.ID,
			LastIncludedIndex: baseIdx,
			LastIncludedTerm:  n.baseTermLocked(),
			Data:              cloneBytes(n.snapshot),
		}
		n.mu.Unlock()

		ctx, cancel := context.WithTimeout(n.stopCtx, n.cfg.RPCTimeout*2)
		defer cancel()

		raw, err := n.transport.Call(ctx, n.cfg.ID, peerID, RPCInstallSnapshot, snapArgs)
		if err != nil {
			return
		}
		reply := raw.(*InstallSnapshotReply)

		n.mu.Lock()
		defer n.mu.Unlock()
		if n.stopped {
			return
		}
		if reply.Term > n.currentTerm {
			n.becomeFollowerLocked(reply.Term, -1)
			n.persistLocked()
			return
		}
		if n.role != Leader || n.currentTerm != term {
			return
		}
		n.snapshotsSent.Add(1)
		if snapArgs.LastIncludedIndex > n.matchIndex[peerID] {
			n.matchIndex[peerID] = snapArgs.LastIncludedIndex
		}
		if snapArgs.LastIncludedIndex+1 > n.nextIndex[peerID] {
			n.nextIndex[peerID] = snapArgs.LastIncludedIndex + 1
		}
		n.advanceCommitIndexLocked()
		return
	}

	prevIdx := nextIdx - 1
	prevTerm := n.log[prevIdx-baseIdx].Term

	var entries []LogEntry
	if nextIdx <= n.lastIndexLocked() {
		src := n.log[nextIdx-baseIdx:]
		// Cap per-RPC batch size to keep messages bounded during catch-up.
		if len(src) > 128 {
			src = src[:128]
		}
		entries = make([]LogEntry, len(src))
		for i, e := range src {
			entries[i] = e.Clone()
		}
	}

	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(n.stopCtx, n.cfg.RPCTimeout)
	defer cancel()

	raw, err := n.transport.Call(ctx, n.cfg.ID, peerID, RPCAppendEntries, args)
	if err != nil {
		return
	}
	reply := raw.(*AppendEntriesReply)

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term, -1)
		n.persistLocked()
		return
	}
	if n.role != Leader || n.currentTerm != term {
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + uint64(len(args.Entries))
		if newMatch > n.matchIndex[peerID] {
			n.matchIndex[peerID] = newMatch
		}
		if newMatch+1 > n.nextIndex[peerID] {
			n.nextIndex[peerID] = newMatch + 1
		}
		n.advanceCommitIndexLocked()
	} else {
		// Fast conflict backtracking using ConflictTerm / ConflictIndex.
		if reply.ConflictTerm != 0 {
			found := uint64(0)
			base := n.baseIndexLocked()
			for i := len(n.log) - 1; i >= 1; i-- {
				if n.log[i].Term == reply.ConflictTerm {
					found = base + uint64(i)
					break
				}
			}
			if found > 0 {
				n.nextIndex[peerID] = found + 1
			} else if reply.ConflictIndex > 0 {
				n.nextIndex[peerID] = reply.ConflictIndex
			}
		} else if reply.ConflictIndex > 0 {
			n.nextIndex[peerID] = reply.ConflictIndex
		} else if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
		}
		if n.nextIndex[peerID] < 1 {
			n.nextIndex[peerID] = 1
		}
	}
}

func (n *Node) advanceCommitIndexLocked() {
	if n.role != Leader {
		return
	}
	baseIdx := n.baseIndexLocked()
	lastIdx := n.lastIndexLocked()
	quorum := len(n.cfg.Peers)/2 + 1

	for idx := lastIdx; idx > n.commitIndex; idx-- {
		if idx <= baseIdx {
			break
		}
		// Raft §5.4.2: Leader only commits entries from its own currentTerm by counting replicas.
		if n.log[idx-baseIdx].Term != n.currentTerm {
			continue
		}
		count := 1 // leader itself
		for _, p := range n.cfg.Peers {
			if p != n.cfg.ID && n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= quorum {
			n.commitIndex = idx
			n.applyCond.Signal()
			n.commitCond.Broadcast()
			break
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()

	for {
		n.mu.Lock()
		for !n.stopped && n.pendingSnapshot == nil && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}

		if n.pendingSnapshot != nil {
			msg := *n.pendingSnapshot
			n.pendingSnapshot = nil
			n.mu.Unlock()

			select {
			case n.applyCh <- msg:
			case <-n.stopCh:
				return
			}
			continue
		}

		// Batch contiguous committed entries for delivery.
		baseIdx := n.baseIndexLocked()
		if n.lastApplied < baseIdx {
			n.lastApplied = baseIdx
		}
		var batch []ApplyMsg
		for n.lastApplied < n.commitIndex {
			n.lastApplied++
			offset := n.lastApplied - baseIdx
			if int(offset) >= len(n.log) {
				break
			}
			e := n.log[offset]
			batch = append(batch, ApplyMsg{
				CommandValid: true,
				Command:      cloneBytes(e.Command),
				CommandIndex: e.Index,
				CommandTerm:  e.Term,
			})
		}
		n.mu.Unlock()

		for _, msg := range batch {
			select {
			case n.applyCh <- msg:
			case <-n.stopCh:
				return
			}
		}
	}
}

// --- Helpers ---

func (n *Node) waitCommitInTerm(ctx context.Context, term uint64) error {
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			n.mu.Lock()
			n.commitCond.Broadcast()
			n.mu.Unlock()
		case <-n.stopCh:
			n.mu.Lock()
			n.commitCond.Broadcast()
			n.mu.Unlock()
		case <-done:
		}
	}()
	defer close(done)

	n.mu.Lock()
	defer n.mu.Unlock()

	for !n.stopped && n.role == Leader && n.currentTerm == term && !n.hasCommittedInTermLocked(term) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n.commitCond.Wait()
	}
	if ctx.Err() != nil && !n.hasCommittedInTermLocked(term) {
		return ctx.Err()
	}
	if n.stopped {
		return ErrStopped
	}
	return nil
}

func (n *Node) hasCommittedInTermLocked(term uint64) bool {
	if n.commitIndex == 0 {
		return false
	}
	baseIdx := n.baseIndexLocked()
	if n.commitIndex < baseIdx {
		return false
	}
	if n.commitIndex == baseIdx {
		return n.baseTermLocked() == term
	}
	offset := n.commitIndex - baseIdx
	if int(offset) >= len(n.log) {
		return false
	}
	return n.log[offset].Term == term
}

func (n *Node) baseIndexLocked() uint64 {
	return n.log[0].Index
}

func (n *Node) baseTermLocked() uint64 {
	return n.log[0].Term
}

func (n *Node) lastIndexLocked() uint64 {
	return n.log[len(n.log)-1].Index
}

func (n *Node) lastTermLocked() uint64 {
	return n.log[len(n.log)-1].Term
}

func (n *Node) randomElectionTimeoutLocked() time.Duration {
	span := int64(n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin)
	if span <= 0 {
		return n.cfg.ElectionTimeoutMin
	}
	return n.cfg.ElectionTimeoutMin + time.Duration(n.rng.Int64N(span+1))
}

func (n *Node) signalReplicate() {
	select {
	case n.replicateCh <- struct{}{}:
	default:
	}
}

func (n *Node) persistLocked() {
	n.storage.SaveState(PersistedState{
		CurrentTerm:       n.currentTerm,
		VotedFor:          n.votedFor,
		Log:               n.log,
		LastIncludedIndex: n.baseIndexLocked(),
		LastIncludedTerm:  n.baseTermLocked(),
	})
}

func (n *Node) persistWithSnapshotLocked() {
	n.storage.SaveStateAndSnapshot(PersistedState{
		CurrentTerm:       n.currentTerm,
		VotedFor:          n.votedFor,
		Log:               n.log,
		LastIncludedIndex: n.baseIndexLocked(),
		LastIncludedTerm:  n.baseTermLocked(),
	}, n.snapshot)
}
