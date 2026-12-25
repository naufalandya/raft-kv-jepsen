package kv

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/naufalandya/raft-kv-jepsen/internal/network"
	"github.com/naufalandya/raft-kv-jepsen/internal/raft"
)

type kvTestHarness struct {
	net     *network.SimNetwork
	servers []*Server
	storage []*raft.MemoryStorage
	peers   []int
}

func newKVTestHarness(tb testing.TB, n int, seed uint64, snapThreshold int) *kvTestHarness {
	tb.Helper()
	net := network.NewSimNetwork(seed)
	net.SetCopier(raft.CopyRPC)

	peers := make([]int, n)
	for i := 0; i < n; i++ {
		peers[i] = i
	}

	h := &kvTestHarness{
		net:     net,
		servers: make([]*Server, n),
		storage: make([]*raft.MemoryStorage, n),
		peers:   peers,
	}

	for i := 0; i < n; i++ {
		h.storage[i] = raft.NewMemoryStorage()
		applyCh := make(chan raft.ApplyMsg, 256)
		node := raft.NewNode(raft.Config{
			ID:                 i,
			Peers:              peers,
			ElectionTimeoutMin: 60 * time.Millisecond,
			ElectionTimeoutMax: 120 * time.Millisecond,
			HeartbeatInterval:  15 * time.Millisecond,
			RPCTimeout:         50 * time.Millisecond,
			Seed:               seed + uint64(i+1)*131,
		}, h.storage[i], net, applyCh)
		srv := NewServer(i, node, applyCh, snapThreshold)
		h.servers[i] = srv
		net.Register(i, node.HandleRPC)
		srv.Start()
	}
	return h
}

func (h *kvTestHarness) stop() {
	for i, s := range h.servers {
		h.net.Unregister(i)
		if s != nil {
			s.Stop()
		}
	}
}

func (h *kvTestHarness) waitLeader(tb testing.TB) int {
	tb.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		for i, s := range h.servers {
			if s == nil || h.net.IsNodeCrashed(i) {
				continue
			}
			if _, ok := s.Raft().IsLeader(); ok {
				return i
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	tb.Fatalf("timed out waiting for KV cluster leader")
	return -1
}

func TestClientIdempotencyDedupAcrossFailover(t *testing.T) {
	h := newKVTestHarness(t, 5, 404, 0)
	defer h.stop()

	leader := h.waitLeader(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Seed key = "open".
	if err := h.servers[leader].Put(ctx, 1, 1, "gate", "open"); err != nil {
		t.Fatalf("seed put failed: %v", err)
	}

	// Execute CAS(clientID=77, seq=1): "open" -> "claimed". Must succeed once.
	swapped1, prev1, err := h.servers[leader].CompareAndSwap(ctx, 77, 1, "gate", "open", "claimed")
	if err != nil || !swapped1 || prev1 != "open" {
		t.Fatalf("first CAS failed: swapped=%v prev=%q err=%v", swapped1, prev1, err)
	}

	// Crash leader to force failover to a new leader.
	h.net.SetNodeCrashed(leader, true)
	h.net.Unregister(leader)
	h.servers[leader].Stop()

	newLeader := h.waitLeader(t)
	if newLeader == leader {
		t.Fatalf("expected failover to a different leader")
	}

	// Simulate client retry of the EXACT same (clientID=77, seq=1) after failover.
	// Even though the state is now "claimed" (not "open"), the deduplication table
	// MUST return the cached original result (swapped=true, prev="open") without
	// mutating the store again!
	swapped2, prev2, err := h.servers[newLeader].CompareAndSwap(ctx, 77, 1, "gate", "open", "claimed")
	if err != nil || !swapped2 || prev2 != "open" {
		t.Fatalf("dedup retry across failover failed: swapped=%v prev=%q err=%v", swapped2, prev2, err)
	}

	if h.servers[newLeader].Stats().DedupHits == 0 {
		t.Fatalf("expected DedupHits > 0 on new leader after duplicate retry")
	}

	// A brand new sequence number (seq=2) expecting "open" MUST now fail with swapped=false!
	swapped3, prev3, err := h.servers[newLeader].CompareAndSwap(ctx, 77, 2, "gate", "open", "double-claim")
	if err != nil || swapped3 || prev3 != "claimed" {
		t.Fatalf("expected new seq CAS to observe claimed and not swap; got swapped=%v prev=%q err=%v", swapped3, prev3, err)
	}
}

func TestSnapshotPreservesDedupTable(t *testing.T) {
	h := newKVTestHarness(t, 3, 505, 4)
	defer h.stop()

	h.waitLeader(t)
	ck := NewClerk(88, h.servers)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Write enough entries to trigger snapshots.
	for i := 0; i < 12; i++ {
		if err := ck.Put(ctx, fmt.Sprintf("k%d", i%3), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d failed: %v", i, err)
		}
	}

	leader := h.waitLeader(t)
	if h.servers[leader].Stats().SnapshotsTaken == 0 {
		t.Fatalf("expected snapshots to be taken with threshold=4")
	}

	// Execute a CAS with explicit clientID/seq, trigger more snapshots, then retry
	// the exact same (clientID, seq) to ensure dedup survived snapshot compaction.
	sw1, _, err := h.servers[leader].CompareAndSwap(ctx, 999, 1, "k0", "v9", "snap-cas")
	if err != nil || !sw1 {
		t.Fatalf("cas failed: sw=%v err=%v", sw1, err)
	}
	for i := 0; i < 6; i++ {
		_ = ck.Put(ctx, "pad", fmt.Sprintf("p%d", i))
	}
	sw2, prev2, err := h.servers[leader].CompareAndSwap(ctx, 999, 1, "k0", "v9", "snap-cas")
	if err != nil || !sw2 || prev2 != "v9" {
		t.Fatalf("expected dedup to survive snapshot compaction; got sw=%v prev=%q err=%v", sw2, prev2, err)
	}
}

func TestConcurrentCASMutualExclusion(t *testing.T) {
	h := newKVTestHarness(t, 5, 606, 32)
	defer h.stop()

	h.waitLeader(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()

	// 8 concurrent clients race to claim an unset lock via CAS("", "client-i").
	// Linearizability guarantees EXACTLY ONE client wins the swap.
	const numClients = 8
	wins := make(chan int, numClients)
	errs := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		ck := NewClerk(int64(700+i), h.servers)
		go func(id int, clerk *Clerk) {
			swapped, _, err := clerk.CompareAndSwap(ctx, "distributed-lock", "", fmt.Sprintf("owner-%d", id))
			if err != nil {
				errs <- err
				return
			}
			if swapped {
				wins <- id
			} else {
				wins <- -1
			}
		}(i, ck)
	}

	winnerCount := 0
	winnerID := -1
	for i := 0; i < numClients; i++ {
		select {
		case err := <-errs:
			t.Fatalf("CAS error: %v", err)
		case w := <-wins:
			if w >= 0 {
				winnerCount++
				winnerID = w
			}
		}
	}

	if winnerCount != 1 {
		t.Fatalf("expected exactly 1 CAS winner, got %d", winnerCount)
	}

	verifyClerk := NewClerk(999, h.servers)
	val, found, err := verifyClerk.Get(ctx, "distributed-lock")
	if err != nil || !found || val != fmt.Sprintf("owner-%d", winnerID) {
		t.Fatalf("expected ReadIndex Get to observe owner-%d, got (%q, %v, %v)", winnerID, val, found, err)
	}
}

func BenchmarkRaftKVPut(b *testing.B) {
	h := newKVTestHarness(b, 3, 9001, 256)
	defer h.stop()
	h.waitLeader(b)

	ck := NewClerk(1, h.servers)
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := ck.Put(ctx, "bench-key", "bench-val"); err != nil {
			b.Fatalf("Put failed: %v", err)
		}
	}
}

func BenchmarkRaftKVGetReadIndex(b *testing.B) {
	h := newKVTestHarness(b, 3, 9002, 256)
	defer h.stop()
	h.waitLeader(b)

	ck := NewClerk(1, h.servers)
	ctx := context.Background()
	if err := ck.Put(ctx, "bench-key", "bench-val"); err != nil {
		b.Fatalf("seed Put failed: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		val, ok, err := ck.Get(ctx, "bench-key")
		if err != nil || !ok || val != "bench-val" {
			b.Fatalf("Get failed: val=%q ok=%v err=%v", val, ok, err)
		}
	}
}

func BenchmarkRaftKVCAS(b *testing.B) {
	h := newKVTestHarness(b, 3, 9003, 256)
	defer h.stop()
	h.waitLeader(b)

	ck := NewClerk(1, h.servers)
	ctx := context.Background()
	cur := "v0"
	if err := ck.Put(ctx, "cas-key", cur); err != nil {
		b.Fatalf("seed Put failed: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		next := "v1"
		if cur == "v1" {
			next = "v0"
		}
		swapped, _, err := ck.CompareAndSwap(ctx, "cas-key", cur, next)
		if err != nil || !swapped {
			b.Fatalf("CAS failed: swapped=%v err=%v", swapped, err)
		}
		cur = next
	}
}
