package network

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSimNetworkPartitionsAndAsymmetry(t *testing.T) {
	net := NewSimNetwork(123)
	for id := 0; id < 3; id++ {
		nodeID := id
		net.Register(nodeID, func(_ context.Context, from int, method string, req any) (any, error) {
			return req, nil
		})
	}

	ctx := context.Background()
	resp, err := net.Call(ctx, 0, 1, "Ping", "hello")
	if err != nil || resp != "hello" {
		t.Fatalf("expected healthy delivery, got resp=%v err=%v", resp, err)
	}

	// Asymmetric disconnect: 0 -> 1 stays open, 1 -> 0 is blocked so reply drops.
	net.Disconnect(1, 0)
	if !net.IsConnected(0, 1) || net.IsConnected(1, 0) {
		t.Fatalf("asymmetric link state mismatch")
	}
	if _, err := net.Call(ctx, 0, 1, "Ping", "asym"); !errors.Is(err, ErrPartitioned) {
		t.Fatalf("expected ErrPartitioned on blocked reply path, got %v", err)
	}

	// Heal and verify symmetric partition.
	net.HealAll()
	net.Partition([]int{0}, []int{1, 2})
	if _, err := net.Call(ctx, 0, 2, "Ping", "split"); !errors.Is(err, ErrPartitioned) {
		t.Fatalf("expected ErrPartitioned across groups, got %v", err)
	}
	if _, err := net.Call(ctx, 1, 2, "Ping", "intra"); err != nil {
		t.Fatalf("expected intra-group call to succeed, got %v", err)
	}

	// Crash node 2.
	net.SetNodeCrashed(2, true)
	if _, err := net.Call(ctx, 1, 2, "Ping", "crashed"); !errors.Is(err, ErrNodeCrashed) {
		t.Fatalf("expected ErrNodeCrashed, got %v", err)
	}

	stats := net.Stats()
	if stats.DroppedPartition < 2 || stats.DroppedCrash < 1 || stats.Delivered < 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestSimNetworkDropRateAndDelay(t *testing.T) {
	net := NewSimNetwork(77)
	net.Register(0, func(_ context.Context, _ int, _ string, req any) (any, error) { return req, nil })
	net.Register(1, func(_ context.Context, _ int, _ string, req any) (any, error) { return req, nil })

	net.SetDropRate(0.35)
	net.SetDelay(1*time.Millisecond, 3*time.Millisecond)

	ctx := context.Background()
	delivered, dropped := 0, 0
	for i := 0; i < 60; i++ {
		_, err := net.Call(ctx, 0, 1, "Echo", i)
		if err == nil {
			delivered++
		} else if errors.Is(err, ErrPacketDropped) {
			dropped++
		} else {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if delivered == 0 || dropped == 0 {
		t.Fatalf("expected mix of delivered and dropped packets, got delivered=%d dropped=%d", delivered, dropped)
	}
}
