package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/naufalandya/raft-kv-jepsen/internal/network"
)

type testCluster struct {
	net           *network.SimNetwork
	nodes         []*Node
	storage       []*MemoryStorage
	applyChs      []chan ApplyMsg
	applied       []map[uint64][]byte
	mu            sync.Mutex
	leadersByTerm map[uint64][]int
	stopDrain     chan struct{}
	wg            sync.WaitGroup
}

func newTestCluster(t *testing.T, n int, seed uint64) *testCluster {
	t.Helper()
	net := network.NewSimNetwork(seed)
	net.SetCopier(CopyRPC)

	peers := make([]int, n)
	for i := 0; i < n; i++ {
		peers[i] = i
	}

	tc := &testCluster{
		net:           net,
		nodes:         make([]*Node, n),
		storage:       make([]*MemoryStorage, n),
		applyChs:      make([]chan ApplyMsg, n),
		applied:       make([]map[uint64][]byte, n),
		leadersByTerm: make(map[uint64][]int),
		stopDrain:     make(chan struct{}),
	}

	for i := 0; i < n; i++ {
		tc.storage[i] = NewMemoryStorage()
		tc.applied[i] = make(map[uint64][]byte)
		tc.startNode(i, peers, seed+uint64(i+1)*97)
	}
	return tc
}

func (tc *testCluster) startNode(id int, peers []int, seed uint64) {
	ch := make(chan ApplyMsg, 256)
	tc.applyChs[id] = ch

	node := NewNode(Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 60 * time.Millisecond,
		ElectionTimeoutMax: 120 * time.Millisecond,
		HeartbeatInterval:  18 * time.Millisecond,
		RPCTimeout:         50 * time.Millisecond,
		Seed:               seed,
		OnBecomeLeader: func(term uint64, nodeID int) {
			tc.mu.Lock()
			defer tc.mu.Unlock()
			if !slices.Contains(tc.leadersByTerm[term], nodeID) {
				tc.leadersByTerm[term] = append(tc.leadersByTerm[term], nodeID)
			}
		},
	}, tc.storage[id], tc.net, ch)

	tc.nodes[id] = node
	tc.net.SetNodeCrashed(id, false)
	tc.net.Register(id, node.HandleRPC)
	node.Start()

	tc.wg.Add(1)
	go func(nodeID int, applyCh chan ApplyMsg) {
		defer tc.wg.Done()
		for {
			select {
			case <-tc.stopDrain:
				return
			case msg, ok := <-applyCh:
				if !ok {
					return
				}
				if msg.CommandValid && len(msg.Command) > 0 {
					tc.mu.Lock()
					tc.applied[nodeID][msg.CommandIndex] = cloneBytes(msg.Command)
					tc.mu.Unlock()
				}
			}
		}
	}(id, ch)
}

func (tc *testCluster) stop() {
	close(tc.stopDrain)
	for i, n := range tc.nodes {
		tc.net.Unregister(i)
		if n != nil {
			n.Stop()
		}
	}
	tc.wg.Wait()
}

func (tc *testCluster) waitLeader(t *testing.T, subset ...int) (int, uint64) {
	t.Helper()
	allowed := make(map[int]bool)
	for _, id := range subset {
		allowed[id] = true
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		best := -1
		var bestTerm uint64
		for i, n := range tc.nodes {
			if n == nil || tc.net.IsNodeCrashed(i) {
				continue
			}
			if len(allowed) > 0 && !allowed[i] {
				continue
			}
			term, ok := n.IsLeader()
			if ok && (best == -1 || term > bestTerm) {
				best = i
				bestTerm = term
			}
		}
		if best != -1 {
			return best, bestTerm
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for leader among subset=%v", subset)
	return -1, 0
}

func (tc *testCluster) waitCommitted(t *testing.T, index uint64, expectedNodes int) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		count := 0
		for i, n := range tc.nodes {
			if n == nil || tc.net.IsNodeCrashed(i) {
				continue
			}
			if n.Status().CommitIndex >= index {
				count++
			}
		}
		if count >= expectedNodes {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d nodes to commit index %d", expectedNodes, index)
}

func (tc *testCluster) assertElectionSafetyAndLogMatching(t *testing.T) {
	t.Helper()
	tc.mu.Lock()
	for term, leaders := range tc.leadersByTerm {
		if len(leaders) > 1 {
			tc.mu.Unlock()
			t.Fatalf("Election Safety violated: term %d had multiple leaders %v", term, leaders)
		}
	}
	tc.mu.Unlock()

	type logMap map[uint64]LogEntry
	logs := make([]logMap, len(tc.nodes))
	for i, n := range tc.nodes {
		if n == nil {
			continue
		}
		_, _, entries := n.LogCopy()
		m := make(logMap, len(entries))
		for _, e := range entries {
			m[e.Index] = e
		}
		logs[i] = m
	}

	for i := 0; i < len(logs); i++ {
		for j := i + 1; j < len(logs); j++ {
			for idx, ea := range logs[i] {
				eb, ok := logs[j][idx]
				if !ok {
					continue
				}
				if ea.Term == eb.Term && !bytes.Equal(ea.Command, eb.Command) {
					t.Fatalf("Log Matching violated at index %d term %d between nodes %d and %d", idx, ea.Term, i, j)
				}
			}
		}
	}
}

func TestElectionSafetyAndLeaderCompleteness(t *testing.T) {
	tc := newTestCluster(t, 5, 1001)
	defer tc.stop()

	leader1, term1 := tc.waitLeader(t)

	// Commit 5 entries on leader1.
	var lastIdx uint64
	for i := 0; i < 5; i++ {
		idx, _, ok := tc.nodes[leader1].Propose([]byte(fmt.Sprintf("cmd-%d", i)))
		if !ok {
			t.Fatalf("propose failed on leader %d", leader1)
		}
		lastIdx = idx
	}
	tc.waitCommitted(t, lastIdx, 5)

	// Isolate leader1 and verify a new leader is elected in a strictly higher term
	// with ALL previously committed entries intact (Leader Completeness).
	tc.net.Isolate(leader1)
	others := make([]int, 0, 4)
	for i := 0; i < 5; i++ {
		if i != leader1 {
			others = append(others, i)
		}
	}
	leader2, term2 := tc.waitLeader(t, others...)
	if leader2 == leader1 || term2 <= term1 {
		t.Fatalf("expected new leader in higher term; old=(%d,%d) new=(%d,%d)", leader1, term1, leader2, term2)
	}

	// Verify Leader Completeness: leader2's log has every committed entry up to lastIdx.
	_, _, l1Entries := tc.nodes[leader1].LogCopy()
	_, _, l2Entries := tc.nodes[leader2].LogCopy()
	l2ByIdx := make(map[uint64]LogEntry, len(l2Entries))
	for _, e := range l2Entries {
		l2ByIdx[e.Index] = e
	}
	for _, e := range l1Entries {
		if e.Index > lastIdx {
			continue
		}
		got, ok := l2ByIdx[e.Index]
		if !ok || got.Term != e.Term || !bytes.Equal(got.Command, e.Command) {
			t.Fatalf("Leader Completeness violated at index %d: leader1=%+v leader2=%+v", e.Index, e, got)
		}
	}

	tc.net.HealAll()
	time.Sleep(150 * time.Millisecond)
	tc.assertElectionSafetyAndLogMatching(t)
}

func TestRequestVoteRejectsStaleCandidateLog(t *testing.T) {
	// Unit-test Raft §5.4.1 log up-to-date restriction directly.
	st := NewMemoryStorage()
	st.SaveState(PersistedState{
		CurrentTerm: 3,
		VotedFor:    -1,
		Log: []LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("a")},
			{Index: 2, Term: 2, Command: []byte("b")},
			{Index: 3, Term: 3, Command: []byte("c")},
		},
	})

	net := network.NewSimNetwork(1)
	node := NewNode(Config{ID: 0, Peers: []int{0, 1, 2}}, st, net, make(chan ApplyMsg, 16))

	// Candidate with higher term (4) but shorter/older log (LastLogTerm=2, LastLogIndex=5) MUST be rejected.
	reply := node.handleRequestVote(&RequestVoteArgs{
		Term:         4,
		CandidateID:  1,
		LastLogIndex: 5,
		LastLogTerm:  2,
	})
	if reply.VoteGranted {
		t.Fatalf("expected RequestVote to reject candidate with older LastLogTerm")
	}

	// Candidate with same LastLogTerm (3) but shorter LastLogIndex (2 < 3) MUST be rejected.
	reply2 := node.handleRequestVote(&RequestVoteArgs{
		Term:         5,
		CandidateID:  2,
		LastLogIndex: 2,
		LastLogTerm:  3,
	})
	if reply2.VoteGranted {
		t.Fatalf("expected RequestVote to reject candidate with shorter log in same term")
	}

	// Candidate with up-to-date log (LastLogTerm=3, LastLogIndex=3) MUST be granted.
	reply3 := node.handleRequestVote(&RequestVoteArgs{
		Term:         6,
		CandidateID:  2,
		LastLogIndex: 3,
		LastLogTerm:  3,
	})
	if !reply3.VoteGranted {
		t.Fatalf("expected RequestVote to grant vote to up-to-date candidate")
	}
}

func TestReadIndexRejectsPartitionedLeader(t *testing.T) {
	tc := newTestCluster(t, 5, 2002)
	defer tc.stop()

	leader, _ := tc.waitLeader(t)

	// Healthy ReadIndex succeeds.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	readIdx, err := tc.nodes[leader].ReadIndex(ctx)
	cancel()
	if err != nil || readIdx == 0 {
		t.Fatalf("expected healthy ReadIndex to succeed, got idx=%d err=%v", readIdx, err)
	}

	// Isolate leader from the 4 peers -> ReadIndex MUST fail with ErrQuorumLost / ErrNotLeader.
	tc.net.Isolate(leader)
	pCtx, pCancel := context.WithTimeout(context.Background(), 220*time.Millisecond)
	_, err = tc.nodes[leader].ReadIndex(pCtx)
	pCancel()
	if err == nil {
		t.Fatalf("expected ReadIndex on partitioned minority leader to fail, but it succeeded")
	}
	if !errors.Is(err, ErrQuorumLost) && !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrQuorumLost or ErrNotLeader, got %v", err)
	}

	tc.assertElectionSafetyAndLogMatching(t)
}

func TestInstallSnapshotAndLogCompaction(t *testing.T) {
	tc := newTestCluster(t, 5, 3003)
	defer tc.stop()

	leader, _ := tc.waitLeader(t)
	lagging := (leader + 1) % 5
	tc.net.Isolate(lagging)

	// Commit 20 entries on the 4-node majority.
	var lastIdx uint64
	for i := 0; i < 20; i++ {
		idx, _, ok := tc.nodes[leader].Propose([]byte(fmt.Sprintf("entry-%d", i)))
		if !ok {
			t.Fatalf("propose failed on leader %d", leader)
		}
		lastIdx = idx
	}
	tc.waitCommitted(t, lastIdx, 4)

	// Compact leader's log up to lastIdx - 2.
	snapIdx := lastIdx - 2
	if err := tc.nodes[leader].Snapshot(snapIdx, []byte("snapshot-payload")); err != nil {
		t.Fatalf("leader snapshot failed: %v", err)
	}
	if got := tc.nodes[leader].Status().BaseIndex; got != snapIdx {
		t.Fatalf("expected leader BaseIndex=%d after compaction, got %d", snapIdx, got)
	}

	// Reconnect lagging follower; leader must transmit InstallSnapshot RPC.
	tc.net.HealAll()
	tc.waitCommitted(t, lastIdx, 5)

	st := tc.nodes[lagging].Status()
	if st.SnapshotsInstalled == 0 || st.BaseIndex < snapIdx {
		t.Fatalf("expected lagging follower to install snapshot >= %d, got status=%+v", snapIdx, st)
	}

	tc.assertElectionSafetyAndLogMatching(t)
}

func TestFastConflictBacktrackingRepairsDivergedLog(t *testing.T) {
	// Directly verify AppendEntries returns ConflictTerm and first ConflictIndex
	// so a leader skips an entire conflicting term in one RTT instead of decrementing by 1.
	st := NewMemoryStorage()
	st.SaveState(PersistedState{
		CurrentTerm: 4,
		VotedFor:    -1,
		Log: []LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("shared")},
			{Index: 2, Term: 2, Command: []byte("old-a")},
			{Index: 3, Term: 2, Command: []byte("old-b")},
			{Index: 4, Term: 2, Command: []byte("old-c")},
		},
	})

	net := network.NewSimNetwork(9)
	node := NewNode(Config{ID: 1, Peers: []int{0, 1, 2}}, st, net, make(chan ApplyMsg, 16))

	// Leader in term 5 sends AppendEntries expecting PrevLogIndex=4, PrevLogTerm=4.
	reply := node.handleAppendEntries(&AppendEntriesArgs{
		Term:         5,
		LeaderID:     0,
		PrevLogIndex: 4,
		PrevLogTerm:  4,
		LeaderCommit: 1,
	})
	if reply.Success {
		t.Fatalf("expected AppendEntries mismatch to fail")
	}
	if reply.ConflictTerm != 2 || reply.ConflictIndex != 2 {
		t.Fatalf("expected ConflictTerm=2 ConflictIndex=2, got ConflictTerm=%d ConflictIndex=%d",
			reply.ConflictTerm, reply.ConflictIndex)
	}

	// Leader jumps directly to PrevLogIndex=1 (Term=1) and sends authoritative entries.
	reply2 := node.handleAppendEntries(&AppendEntriesArgs{
		Term:         5,
		LeaderID:     0,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []LogEntry{
			{Index: 2, Term: 5, Command: []byte("new-a")},
			{Index: 3, Term: 5, Command: []byte("new-b")},
		},
		LeaderCommit: 3,
	})
	if !reply2.Success {
		t.Fatalf("expected AppendEntries after backtrack to succeed")
	}

	_, _, entries := node.LogCopy()
	if len(entries) != 3 || string(entries[1].Command) != "new-a" || string(entries[2].Command) != "new-b" {
		t.Fatalf("unexpected repaired log entries: %+v", entries)
	}
}
