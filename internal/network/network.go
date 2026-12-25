package network

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

var (
	// ErrPartitioned indicates a directed network edge is blocked by a partition.
	ErrPartitioned = errors.New("network: edge partitioned")
	// ErrPacketDropped indicates a message was dropped by simulated packet loss.
	ErrPacketDropped = errors.New("network: packet dropped")
	// ErrNodeCrashed indicates either the sender or target node is crashed.
	ErrNodeCrashed = errors.New("network: node crashed")
	// ErrNodeNotFound indicates the target node is not registered.
	ErrNodeNotFound = errors.New("network: target node not registered")
)

// Handler processes an inbound RPC addressed to a node.
type Handler func(ctx context.Context, from int, method string, req any) (any, error)

// Copier clones RPC payloads so sender and receiver never share mutable memory.
type Copier func(v any) any

// Edge represents a directed network link from -> to.
type Edge struct {
	From int
	To   int
}

// Stats captures aggregate traffic and fault metrics for the simulated network.
type Stats struct {
	Sent             uint64 `json:"sent"`
	Delivered        uint64 `json:"delivered"`
	DroppedPartition uint64 `json:"dropped_partition"`
	DroppedLoss      uint64 `json:"dropped_loss"`
	DroppedCrash     uint64 `json:"dropped_crash"`
	Delayed          uint64 `json:"delayed"`
}

// SimNetwork is a deterministic, in-process chaos network simulator supporting
// symmetric and asymmetric partitions, packet loss, message delay/reordering,
// and hard node crashes.
type SimNetwork struct {
	mu       sync.RWMutex
	handlers map[int]Handler
	blocked  map[Edge]bool
	crashed  map[int]bool
	dropRate float64
	minDelay time.Duration
	maxDelay time.Duration
	copier   Copier

	rngMu sync.Mutex
	rng   *rand.Rand

	stats Stats
}

// NewSimNetwork creates a deterministic simulated network with the given seed.
func NewSimNetwork(seed uint64) *SimNetwork {
	return &SimNetwork{
		handlers: make(map[int]Handler),
		blocked:  make(map[Edge]bool),
		crashed:  make(map[int]bool),
		rng:      rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
	}
}

// SetCopier installs a deep-copy function used on RPC requests and responses to
// emulate wire serialization and prevent shared-memory aliasing across nodes.
func (n *SimNetwork) SetCopier(c Copier) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.copier = c
}

// Register attaches a node's RPC handler to the network.
func (n *SimNetwork) Register(nodeID int, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[nodeID] = h
}

// Unregister detaches a node's RPC handler from the network.
func (n *SimNetwork) Unregister(nodeID int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, nodeID)
}

// Disconnect blocks traffic on the directed edge from -> to (asymmetric).
func (n *SimNetwork) Disconnect(from, to int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[Edge{From: from, To: to}] = true
}

// DisconnectBidirectional blocks traffic in both directions between a and b.
func (n *SimNetwork) DisconnectBidirectional(a, b int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[Edge{From: a, To: b}] = true
	n.blocked[Edge{From: b, To: a}] = true
}

// Connect allows traffic on the directed edge from -> to.
func (n *SimNetwork) Connect(from, to int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blocked, Edge{From: from, To: to})
}

// ConnectBidirectional allows traffic in both directions between a and b.
func (n *SimNetwork) ConnectBidirectional(a, b int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blocked, Edge{From: a, To: b})
	delete(n.blocked, Edge{From: b, To: a})
}

// Partition splits the cluster into isolated groups. Nodes within the same
// group can communicate; all cross-group edges are blocked.
func (n *SimNetwork) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	clear(n.blocked)
	groupOf := make(map[int]int)
	var all []int
	for gi, g := range groups {
		for _, id := range g {
			groupOf[id] = gi
			all = append(all, id)
		}
	}
	for _, a := range all {
		for _, b := range all {
			if a == b {
				continue
			}
			if groupOf[a] != groupOf[b] {
				n.blocked[Edge{From: a, To: b}] = true
			}
		}
	}
}

// Isolate disconnects a single node from all other registered nodes in both directions.
func (n *SimNetwork) Isolate(nodeID int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id := range n.handlers {
		if id == nodeID {
			continue
		}
		n.blocked[Edge{From: nodeID, To: id}] = true
		n.blocked[Edge{From: id, To: nodeID}] = true
	}
}

// HealAll removes all network partitions.
func (n *SimNetwork) HealAll() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.blocked)
}

// SetDropRate configures the random packet drop probability in [0.0, 1.0].
// Packet loss applies independently to both request delivery and reply delivery.
func (n *SimNetwork) SetDropRate(rate float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if rate < 0 {
		rate = 0
	}
	if rate > 1 {
		rate = 1
	}
	n.dropRate = rate
}

// SetDelay configures the random one-way message latency window [minDelay, maxDelay].
// Varying delays naturally induce packet reordering across concurrent RPCs.
func (n *SimNetwork) SetDelay(minDelay, maxDelay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if minDelay < 0 {
		minDelay = 0
	}
	if maxDelay < minDelay {
		maxDelay = minDelay
	}
	n.minDelay = minDelay
	n.maxDelay = maxDelay
}

// SetNodeCrashed marks a node as crashed (true) or recovered (false).
func (n *SimNetwork) SetNodeCrashed(nodeID int, crashed bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if crashed {
		n.crashed[nodeID] = true
	} else {
		delete(n.crashed, nodeID)
	}
}

// IsNodeCrashed reports whether nodeID is currently marked crashed.
func (n *SimNetwork) IsNodeCrashed(nodeID int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.crashed[nodeID]
}

// IsConnected reports whether the directed edge from -> to is currently open
// and neither endpoint is crashed.
func (n *SimNetwork) IsConnected(from, to int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.crashed[from] || n.crashed[to] {
		return false
	}
	return !n.blocked[Edge{From: from, To: to}]
}

// Stats returns a snapshot of network delivery and fault counters.
func (n *SimNetwork) Stats() Stats {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.stats
}

// ResetStats zeroes the network counters.
func (n *SimNetwork) ResetStats() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stats = Stats{}
}

func (n *SimNetwork) randFloat64() float64 {
	n.rngMu.Lock()
	defer n.rngMu.Unlock()
	return n.rng.Float64()
}

func (n *SimNetwork) randDelay(minD, maxD time.Duration) time.Duration {
	if maxD <= 0 {
		return 0
	}
	if maxD <= minD {
		return minD
	}
	n.rngMu.Lock()
	defer n.rngMu.Unlock()
	span := int64(maxD - minD)
	return minD + time.Duration(n.rng.Int64N(span+1))
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Call sends an RPC from `from` to `to` through the fault-injecting simulator.
func (n *SimNetwork) Call(ctx context.Context, from, to int, method string, req any) (any, error) {
	n.mu.Lock()
	n.stats.Sent++
	if n.crashed[from] || n.crashed[to] {
		n.stats.DroppedCrash++
		n.mu.Unlock()
		return nil, ErrNodeCrashed
	}
	if n.blocked[Edge{From: from, To: to}] {
		n.stats.DroppedPartition++
		n.mu.Unlock()
		return nil, ErrPartitioned
	}
	handler, ok := n.handlers[to]
	if !ok {
		n.mu.Unlock()
		return nil, ErrNodeNotFound
	}
	dropRate := n.dropRate
	minD, maxD := n.minDelay, n.maxDelay
	copier := n.copier
	n.mu.Unlock()

	// Request-direction packet loss.
	if dropRate > 0 && n.randFloat64() < dropRate {
		n.mu.Lock()
		n.stats.DroppedLoss++
		n.mu.Unlock()
		return nil, ErrPacketDropped
	}

	// Request-direction simulated delay / reordering.
	if d := n.randDelay(minD, maxD); d > 0 {
		n.mu.Lock()
		n.stats.Delayed++
		n.mu.Unlock()
		if err := sleepCtx(ctx, d); err != nil {
			return nil, err
		}
	}

	// Re-check crash/partition after delay before delivering to receiver.
	n.mu.Lock()
	if n.crashed[from] || n.crashed[to] {
		n.stats.DroppedCrash++
		n.mu.Unlock()
		return nil, ErrNodeCrashed
	}
	if n.blocked[Edge{From: from, To: to}] {
		n.stats.DroppedPartition++
		n.mu.Unlock()
		return nil, ErrPartitioned
	}
	handler, ok = n.handlers[to]
	if !ok {
		n.mu.Unlock()
		return nil, ErrNodeNotFound
	}
	n.mu.Unlock()

	reqCopy := req
	if copier != nil {
		reqCopy = copier(req)
	}

	resp, err := handler(ctx, from, method, reqCopy)
	if err != nil {
		return nil, err
	}

	// Reply-direction checks: note asymmetric partitions can allow request from->to
	// while blocking reply to->from!
	n.mu.Lock()
	if n.crashed[from] || n.crashed[to] {
		n.stats.DroppedCrash++
		n.mu.Unlock()
		return nil, ErrNodeCrashed
	}
	if n.blocked[Edge{From: to, To: from}] {
		n.stats.DroppedPartition++
		n.mu.Unlock()
		return nil, ErrPartitioned
	}
	dropRate = n.dropRate
	minD, maxD = n.minDelay, n.maxDelay
	n.mu.Unlock()

	// Reply-direction packet loss (half rate on return so configured dropRate
	// roughly matches total RPC drop rate while still exercising dropped replies!).
	if dropRate > 0 && n.randFloat64() < dropRate*0.5 {
		n.mu.Lock()
		n.stats.DroppedLoss++
		n.mu.Unlock()
		return nil, ErrPacketDropped
	}

	// Reply-direction simulated delay.
	if d := n.randDelay(minD, maxD); d > 0 {
		if err := sleepCtx(ctx, d); err != nil {
			return nil, err
		}
	}

	n.mu.Lock()
	if n.crashed[from] || n.crashed[to] {
		n.stats.DroppedCrash++
		n.mu.Unlock()
		return nil, ErrNodeCrashed
	}
	if n.blocked[Edge{From: to, To: from}] {
		n.stats.DroppedPartition++
		n.mu.Unlock()
		return nil, ErrPartitioned
	}
	n.stats.Delivered++
	n.mu.Unlock()

	respCopy := resp
	if copier != nil {
		respCopy = copier(resp)
	}
	return respCopy, nil
}
