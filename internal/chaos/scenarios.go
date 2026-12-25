package chaos

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naufalandya/raft-kv-jepsen/internal/kv"
	"github.com/naufalandya/raft-kv-jepsen/internal/linearizability"
	"github.com/naufalandya/raft-kv-jepsen/internal/network"
)

// ScenarioResult holds the full measured verification result of one chaos scenario.
type ScenarioResult struct {
	Name                   string                  `json:"name"`
	Description            string                  `json:"description"`
	Passed                 bool                    `json:"passed"`
	DurationMs             int64                   `json:"duration_ms"`
	OpsAttempted           int                     `json:"ops_attempted"`
	OpsSucceeded           int                     `json:"ops_succeeded"`
	OpsRejectedOrTimedOut  int                     `json:"ops_rejected_or_timed_out"`
	Linearizable           bool                    `json:"linearizable"`
	LinearizabilityStates  int                     `json:"linearizability_checked_states"`
	LinearizabilitySummary string                  `json:"linearizability_summary"`
	Invariants             InvariantReport         `json:"invariants"`
	Network                network.Stats           `json:"network"`
	Metrics                AggregateMetrics        `json:"metrics"`
	ContrastProof          *StaleReadContrastProof `json:"stale_read_contrast_proof,omitempty"`
	Notes                  string                  `json:"notes,omitempty"`
	Error                  string                  `json:"error,omitempty"`
}

// StaleReadContrastProof records the direct side-by-side comparison proving
// that ReadIndex blocks stale reads from a partitioned leader whereas local
// leader reads without ReadIndex produce a detected linearizability violation.
type StaleReadContrastProof struct {
	OldLeaderID               int    `json:"old_leader_id"`
	NewLeaderID               int    `json:"new_leader_id"`
	CommittedValueOnMajority  string `json:"committed_value_on_majority"`
	ReadIndexRejectedOldRead  bool   `json:"readindex_rejected_old_leader_read"`
	ReadIndexError            string `json:"readindex_error"`
	UnsafeLocalReadReturned   string `json:"unsafe_local_read_returned"`
	UnsafeHistoryLinearizable bool   `json:"unsafe_history_linearizable"`
	DetectedViolation         string `json:"detected_violation"`
}

// SuiteReport aggregates all chaos scenarios into a single verifiable report.
type SuiteReport struct {
	GeneratedAt   string           `json:"generated_at"`
	Seed          uint64           `json:"seed"`
	TotalDuration int64            `json:"total_duration_ms"`
	AllPassed     bool             `json:"all_passed"`
	Scenarios     []ScenarioResult `json:"scenarios"`
}

// RunAllScenarios executes all 6 Jepsen-style fault-injection scenarios deterministically.
func RunAllScenarios(baseSeed uint64) SuiteReport {
	start := time.Now()
	if baseSeed == 0 {
		baseSeed = 42
	}

	runners := []func(uint64) ScenarioResult{
		RunNormalQuorumCommit,
		RunLeaderCrashFailover,
		RunMinorityPartitionReadIndex,
		RunAsymmetricPartitionHeal,
		RunPacketLossStorm,
		RunSnapshotCompactionCatchup,
	}

	report := SuiteReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Seed:        baseSeed,
		AllPassed:   true,
		Scenarios:   make([]ScenarioResult, 0, len(runners)),
	}

	for i, fn := range runners {
		res := fn(baseSeed + uint64(i)*1000)
		if !res.Passed {
			report.AllPassed = false
		}
		report.Scenarios = append(report.Scenarios, res)
	}

	report.TotalDuration = time.Since(start).Milliseconds()
	return report
}

// Scenario 1: Healthy 5-node quorum commit with concurrent Put/Get/CAS.
func RunNormalQuorumCommit(seed uint64) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		Name:        "normal-quorum-commit",
		Description: "5-node healthy quorum under concurrent Put/Get/CAS workload across 4 clients",
	}

	cl := NewCluster(ClusterConfig{NumNodes: 5, Seed: seed})
	defer cl.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, _, err := cl.WaitForLeader(ctx); err != nil {
		res.Error = err.Error()
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	rec := NewHistoryRecorder()
	keys := []string{"acct-0", "acct-1", "acct-2", "acct-3"}

	var attempted, succeeded, failed atomic.Int32
	var wg sync.WaitGroup
	for clientIdx := 0; clientIdx < 4; clientIdx++ {
		ck := cl.NewClerk(int64(100 + clientIdx))
		wg.Add(1)
		go func(cid int, clerk *kv.Clerk) {
			defer wg.Done()
			for step := 0; step < 15; step++ {
				key := keys[(cid+step)%len(keys)]
				attempted.Add(1)
				opCtx, opCancel := context.WithTimeout(ctx, 2*time.Second)
				callT := rec.Now()

				switch step % 3 {
				case 0:
					val := fmt.Sprintf("c%d-s%d", cid, step)
					err := clerk.Put(opCtx, key, val)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpPut,
							Key: key, Value: val, CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
					}
				case 1:
					val, found, err := clerk.Get(opCtx, key)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpGet,
							Key: key, ResultValue: val, ResultFound: found, CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
					}
				case 2:
					expected := fmt.Sprintf("c%d-s%d", cid, step-2)
					newVal := fmt.Sprintf("cas-%d-%d", cid, step)
					swapped, prev, err := clerk.CompareAndSwap(opCtx, key, expected, newVal)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpCAS,
							Key: key, Expected: expected, Value: newVal,
							ResultSwapped: swapped, ResultValue: prev,
							CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
					}
				}
				opCancel()
			}
		}(clientIdx, ck)
	}
	wg.Wait()

	metrics := cl.Metrics()
	_ = cl.WaitForConvergence(ctx, metrics.MaxCommitIndex)

	finalizeScenario(&res, start, cl, rec, int(attempted.Load()), int(succeeded.Load()), int(failed.Load()), true)
	res.Passed = res.Passed && res.OpsRejectedOrTimedOut == 0
	res.Notes = "Baseline quorum replication, ReadIndex reads, and atomic CAS under zero injected faults."
	return res
}

// Scenario 2: Hard leader crash mid-replication + automatic failover + restart catch-up.
func RunLeaderCrashFailover(seed uint64) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		Name:        "leader-crash-failover",
		Description: "Hard-crash active leader mid-workload, verify automatic failover, client dedup, and restart catch-up",
	}

	cl := NewCluster(ClusterConfig{NumNodes: 5, Seed: seed})
	defer cl.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	oldLeader, oldTerm, err := cl.WaitForLeader(ctx)
	if err != nil {
		res.Error = err.Error()
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	rec := NewHistoryRecorder()
	var attempted, succeeded, failed atomic.Int32
	keys := []string{"order-a", "order-b"}

	// Seed initial values before crash.
	seedClerk := cl.NewClerk(200)
	for _, k := range keys {
		attempted.Add(1)
		callT := rec.Now()
		if err := seedClerk.Put(ctx, k, "init"); err != nil {
			res.Error = fmt.Sprintf("seed put failed: %v", err)
			res.DurationMs = time.Since(start).Milliseconds()
			return res
		}
		succeeded.Add(1)
		rec.Add(linearizability.Operation{
			ClientID: seedClerk.ClientID(), Type: linearizability.OpPut,
			Key: k, Value: "init", CallTime: callT, ReturnTime: rec.Now(),
		})
	}

	// Launch concurrent clients and crash the leader mid-stream.
	var wg sync.WaitGroup
	crashTrigger := make(chan struct{})
	var triggerOnce sync.Once

	for cidx := 0; cidx < 3; cidx++ {
		ck := cl.NewClerk(int64(201 + cidx))
		wg.Add(1)
		go func(id int, clerk *kv.Clerk) {
			defer wg.Done()
			for step := 0; step < 12; step++ {
				if step == 4 {
					triggerOnce.Do(func() { close(crashTrigger) })
				}
				key := keys[(id+step)%len(keys)]
				attempted.Add(1)
				opCtx, opCancel := context.WithTimeout(ctx, 4*time.Second)
				callT := rec.Now()

				if step%2 == 0 {
					val := fmt.Sprintf("w-%d-%d", id, step)
					err := clerk.Put(opCtx, key, val)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpPut,
							Key: key, Value: val, CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpPut,
							Key: key, Value: val, CallTime: callT, ReturnTime: retT, Indeterminate: true,
						})
					}
				} else {
					val, found, err := clerk.Get(opCtx, key)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpGet,
							Key: key, ResultValue: val, ResultFound: found, CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
					}
				}
				opCancel()
			}
		}(cidx, ck)
	}

	<-crashTrigger
	cl.CrashNode(oldLeader)

	// Wait for a new leader among the 4 surviving nodes.
	survivors := make([]int, 0, 4)
	for i := 0; i < 5; i++ {
		if i != oldLeader {
			survivors = append(survivors, i)
		}
	}
	newLeader, newTerm, err := cl.WaitForLeader(ctx, survivors...)
	if err != nil {
		res.Error = fmt.Sprintf("failover election failed: %v", err)
		wg.Wait()
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	wg.Wait()

	// Restart crashed leader from durable storage and verify full state catch-up.
	cl.RestartNode(oldLeader)
	metrics := cl.Metrics()
	if err := cl.WaitForConvergence(ctx, metrics.MaxCommitIndex); err != nil {
		res.Error = err.Error()
	}

	finalizeScenario(&res, start, cl, rec, int(attempted.Load()), int(succeeded.Load()), int(failed.Load()), true)
	res.Passed = res.Passed && newLeader != oldLeader && newTerm > oldTerm && res.Error == ""
	res.Notes = fmt.Sprintf("Leader %d (term %d) crashed mid-replication; node %d elected in term %d; crashed node restarted and converged.",
		oldLeader, oldTerm, newLeader, newTerm)
	return res
}

// Scenario 3: Minority partition stale-leader rejection via ReadIndex vs vulnerable local read contrast.
func RunMinorityPartitionReadIndex(seed uint64) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		Name:        "minority-partition-readindex",
		Description: "Isolate leader (1 vs 4), prove ReadIndex rejects stale reads while unsafe local reads violate linearizability",
	}

	cl := NewCluster(ClusterConfig{NumNodes: 5, Seed: seed})
	defer cl.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	oldLeader, _, err := cl.WaitForLeader(ctx)
	if err != nil {
		res.Error = err.Error()
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	rec := NewHistoryRecorder()
	majority := make([]int, 0, 4)
	for i := 0; i < 5; i++ {
		if i != oldLeader {
			majority = append(majority, i)
		}
	}

	ck := cl.NewClerk(300)
	key := "config:version"
	attempted, succeeded, rejected := 0, 0, 0

	// Step 1: Commit initial value "v1" across all 5 nodes.
	attempted++
	t0 := rec.Now()
	if err := ck.Put(ctx, key, "v1"); err != nil {
		res.Error = fmt.Sprintf("initial Put failed: %v", err)
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}
	succeeded++
	rec.Add(linearizability.Operation{
		ClientID: ck.ClientID(), Type: linearizability.OpPut,
		Key: key, Value: "v1", CallTime: t0, ReturnTime: rec.Now(),
	})

	// Step 2: Partition old leader into minority [oldLeader] vs majority [4 nodes].
	cl.Network().Partition([]int{oldLeader}, majority)

	// Wait for majority to elect a new leader.
	newLeader, _, err := cl.WaitForLeader(ctx, majority...)
	if err != nil {
		res.Error = fmt.Sprintf("majority election failed: %v", err)
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	// Step 3: Commit new values "v2" (Put) and "v3" (CAS) on the majority partition.
	ck.SetReachabilityFilter(func(id int) bool { return slices.Contains(majority, id) })

	attempted++
	t1 := rec.Now()
	if err := ck.Put(ctx, key, "v2"); err != nil {
		res.Error = fmt.Sprintf("majority Put v2 failed: %v", err)
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}
	succeeded++
	rec.Add(linearizability.Operation{
		ClientID: ck.ClientID(), Type: linearizability.OpPut,
		Key: key, Value: "v2", CallTime: t1, ReturnTime: rec.Now(),
	})

	attempted++
	t2 := rec.Now()
	swapped, prev, err := ck.CompareAndSwap(ctx, key, "v2", "v3")
	if err != nil || !swapped {
		res.Error = fmt.Sprintf("majority CAS v2->v3 failed: swapped=%v err=%v", swapped, err)
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}
	succeeded++
	rec.Add(linearizability.Operation{
		ClientID: ck.ClientID(), Type: linearizability.OpCAS,
		Key: key, Expected: "v2", Value: "v3", ResultSwapped: swapped, ResultValue: prev,
		CallTime: t2, ReturnTime: rec.Now(),
	})

	// Step 4: Attempt a linearizable ReadIndex Get directly on the isolated old leader.
	// It MUST be rejected because the deposed leader cannot confirm quorum leadership.
	attempted++
	readCtx, readCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	_, _, readIndexErr := cl.Server(oldLeader).Get(readCtx, key)
	readCancel()

	readIndexRejected := readIndexErr != nil
	if readIndexRejected {
		rejected++
	}

	// Step 5: Contrast control — perform an UNSAFE local read (bypassing ReadIndex)
	// on the partitioned old leader, then run the linearizability checker on the
	// augmented history to prove our verifier catches the stale-read anomaly!
	tUnsafeCall := rec.Now()
	unsafeVal, unsafeFound, unsafeErr := cl.Server(oldLeader).GetUnsafeLocal(ctx, key)
	tUnsafeRet := rec.Now()

	unsafeHistory := rec.Operations()
	if unsafeErr == nil {
		unsafeHistory = append(unsafeHistory, linearizability.Operation{
			ID:          len(unsafeHistory) + 1,
			ClientID:    999,
			Type:        linearizability.OpGet,
			Key:         key,
			ResultValue: unsafeVal,
			ResultFound: unsafeFound,
			CallTime:    tUnsafeCall,
			ReturnTime:  tUnsafeRet,
		})
	}
	unsafeCheck := linearizability.Check(unsafeHistory, linearizability.CheckOptions{})

	// Step 6: Verify majority linearizable read returns "v3".
	attempted++
	t3 := rec.Now()
	majVal, majFound, err := ck.Get(ctx, key)
	if err != nil || !majFound || majVal != "v3" {
		res.Error = fmt.Sprintf("majority linearizable Get expected v3, got (%q, %v, %v)", majVal, majFound, err)
	} else {
		succeeded++
		rec.Add(linearizability.Operation{
			ClientID: ck.ClientID(), Type: linearizability.OpGet,
			Key: key, ResultValue: majVal, ResultFound: majFound, CallTime: t3, ReturnTime: rec.Now(),
		})
	}

	// Step 7: Heal partition and confirm deposed leader steps down and catches up.
	cl.Network().HealAll()
	ck.SetReachabilityFilter(nil)
	metrics := cl.Metrics()
	if err := cl.WaitForConvergence(ctx, metrics.MaxCommitIndex); err != nil {
		res.Error = err.Error()
	}

	proof := &StaleReadContrastProof{
		OldLeaderID:               oldLeader,
		NewLeaderID:               newLeader,
		CommittedValueOnMajority:  "v3",
		ReadIndexRejectedOldRead:  readIndexRejected,
		ReadIndexError:            fmt.Sprintf("%v", readIndexErr),
		UnsafeLocalReadReturned:   unsafeVal,
		UnsafeHistoryLinearizable: unsafeCheck.Linearizable,
		DetectedViolation:         unsafeCheck.Violation,
	}
	res.ContrastProof = proof

	finalizeScenario(&res, start, cl, rec, attempted, succeeded, rejected, true)
	res.Passed = res.Passed &&
		readIndexRejected &&
		unsafeErr == nil &&
		unsafeVal == "v1" &&
		!unsafeCheck.Linearizable &&
		res.Error == ""
	res.Notes = fmt.Sprintf("Deposed leader %d rejected ReadIndex read (%v); unsafe local read returned stale %q and was flagged non-linearizable.",
		oldLeader, readIndexErr, unsafeVal)
	return res
}

// Scenario 4: Asymmetric 2-vs-3 partition with uncommitted log divergence, then heal and repair.
func RunAsymmetricPartitionHeal(seed uint64) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		Name:        "asymmetric-partition-heal",
		Description: "Split 2-vs-3 + asymmetric edges causing uncommitted log divergence on minority leader, then heal & repair",
	}

	cl := NewCluster(ClusterConfig{NumNodes: 5, Seed: seed})
	defer cl.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	oldLeader, _, err := cl.WaitForLeader(ctx)
	if err != nil {
		res.Error = err.Error()
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	rec := NewHistoryRecorder()
	ck := cl.NewClerk(400)
	attempted, succeeded, rejected := 0, 0, 0

	// Seed baseline entries before split.
	for i := 0; i < 4; i++ {
		attempted++
		k := fmt.Sprintf("k-%d", i)
		t0 := rec.Now()
		if err := ck.Put(ctx, k, "base"); err != nil {
			res.Error = err.Error()
			res.DurationMs = time.Since(start).Milliseconds()
			return res
		}
		succeeded++
		rec.Add(linearizability.Operation{
			ClientID: ck.ClientID(), Type: linearizability.OpPut,
			Key: k, Value: "base", CallTime: t0, ReturnTime: rec.Now(),
		})
	}

	// Build 2-vs-3 split with oldLeader in the minority [oldLeader, buddy].
	others := make([]int, 0, 4)
	for i := 0; i < 5; i++ {
		if i != oldLeader {
			others = append(others, i)
		}
	}
	minority := []int{oldLeader, others[0]}
	majority := others[1:] // 3 nodes

	// Start with a clean 2-vs-3 partition, plus an asymmetric one-way block from
	// buddy -> oldLeader so even minority replication is asymmetric.
	cl.Network().Partition(minority, majority)
	cl.Network().Disconnect(others[0], oldLeader)

	// Push uncommitted divergent proposals directly into the old minority leader.
	// They will append to oldLeader's log in the old term, fail to commit, and
	// later be truncated by fast conflict backtracking when healed!
	for i := 0; i < 4; i++ {
		attempted++
		pCtx, pCancel := context.WithTimeout(ctx, 120*time.Millisecond)
		t0 := rec.Now()
		err := cl.Server(oldLeader).Put(pCtx, 499, uint64(i+1), "divergent", fmt.Sprintf("uncommitted-%d", i))
		pCancel()
		if err != nil {
			rejected++
			rec.Add(linearizability.Operation{
				ClientID: 499, Type: linearizability.OpPut,
				Key: "divergent", Value: fmt.Sprintf("uncommitted-%d", i),
				CallTime: t0, ReturnTime: rec.Now(), Indeterminate: true,
			})
		} else {
			succeeded++
		}
	}

	// Majority elects a new leader and commits conflicting entries at those log indices.
	newLeader, _, err := cl.WaitForLeader(ctx, majority...)
	if err != nil {
		res.Error = fmt.Sprintf("majority leader election failed: %v", err)
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	ck.SetReachabilityFilter(func(id int) bool { return slices.Contains(majority, id) })
	for i := 0; i < 8; i++ {
		attempted++
		k := fmt.Sprintf("k-%d", i%4)
		v := fmt.Sprintf("maj-%d", i)
		t0 := rec.Now()
		if err := ck.Put(ctx, k, v); err != nil {
			res.Error = fmt.Sprintf("majority write %d failed: %v", i, err)
			break
		}
		succeeded++
		rec.Add(linearizability.Operation{
			ClientID: ck.ClientID(), Type: linearizability.OpPut,
			Key: k, Value: v, CallTime: t0, ReturnTime: rec.Now(),
		})
	}

	// Heal asymmetric partition and wait for all 5 nodes to reconcile divergent logs.
	cl.Network().HealAll()
	ck.SetReachabilityFilter(nil)

	// Verify reads across keys after heal.
	for i := 0; i < 4; i++ {
		attempted++
		k := fmt.Sprintf("k-%d", i)
		t0 := rec.Now()
		val, found, err := ck.Get(ctx, k)
		if err == nil {
			succeeded++
			rec.Add(linearizability.Operation{
				ClientID: ck.ClientID(), Type: linearizability.OpGet,
				Key: k, ResultValue: val, ResultFound: found, CallTime: t0, ReturnTime: rec.Now(),
			})
		} else {
			rejected++
		}
	}

	// Verify uncommitted "divergent" key was rolled back everywhere.
	attempted++
	t0 := rec.Now()
	dVal, dFound, dErr := ck.Get(ctx, "divergent")
	if dErr == nil {
		succeeded++
		rec.Add(linearizability.Operation{
			ClientID: ck.ClientID(), Type: linearizability.OpGet,
			Key: "divergent", ResultValue: dVal, ResultFound: dFound, CallTime: t0, ReturnTime: rec.Now(),
		})
	} else {
		rejected++
	}

	metrics := cl.Metrics()
	if err := cl.WaitForConvergence(ctx, metrics.MaxCommitIndex); err != nil {
		res.Error = err.Error()
	}

	finalizeScenario(&res, start, cl, rec, attempted, succeeded, rejected, true)
	res.Passed = res.Passed && !dFound && newLeader != oldLeader && res.Error == ""
	res.Notes = fmt.Sprintf("Asymmetric split isolated %v from majority %v; uncommitted entries on node %d were truncated on heal.",
		minority, majority, oldLeader)
	return res
}

// Scenario 5: 20% random packet loss + jitter/reordering storm under concurrent traffic.
func RunPacketLossStorm(seed uint64) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		Name:        "packet-loss-storm",
		Description: "20% packet loss + 3-15ms jitter/reordering under concurrent Put/Get/CAS load",
	}

	cl := NewCluster(ClusterConfig{
		NumNodes:           5,
		Seed:               seed,
		ElectionTimeoutMin: 110 * time.Millisecond,
		ElectionTimeoutMax: 220 * time.Millisecond,
		HeartbeatInterval:  25 * time.Millisecond,
		RPCTimeout:         75 * time.Millisecond,
	})
	defer cl.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 16*time.Second)
	defer cancel()

	if _, _, err := cl.WaitForLeader(ctx); err != nil {
		res.Error = err.Error()
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	// Inject 20% packet drop rate and message delay/reordering.
	cl.Network().SetDropRate(0.20)
	cl.Network().SetDelay(3*time.Millisecond, 15*time.Millisecond)

	rec := NewHistoryRecorder()
	keys := []string{"storm-0", "storm-1", "storm-2"}

	var attempted, succeeded, failed atomic.Int32
	var wg sync.WaitGroup
	for clientIdx := 0; clientIdx < 4; clientIdx++ {
		ck := cl.NewClerk(int64(500 + clientIdx))
		ck.SetAttemptTimeout(250 * time.Millisecond)
		wg.Add(1)
		go func(cid int, clerk *kv.Clerk) {
			defer wg.Done()
			for step := 0; step < 10; step++ {
				key := keys[(cid+step)%len(keys)]
				attempted.Add(1)
				opCtx, opCancel := context.WithTimeout(ctx, 3500*time.Millisecond)
				callT := rec.Now()

				switch step % 3 {
				case 0:
					val := fmt.Sprintf("s%d-%d", cid, step)
					err := clerk.Put(opCtx, key, val)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpPut,
							Key: key, Value: val, CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpPut,
							Key: key, Value: val, CallTime: callT, ReturnTime: retT, Indeterminate: true,
						})
					}
				case 1:
					val, found, err := clerk.Get(opCtx, key)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpGet,
							Key: key, ResultValue: val, ResultFound: found, CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
					}
				case 2:
					expected := fmt.Sprintf("s%d-%d", cid, step-2)
					newVal := fmt.Sprintf("cas-%d-%d", cid, step)
					swapped, prev, err := clerk.CompareAndSwap(opCtx, key, expected, newVal)
					retT := rec.Now()
					if err == nil {
						succeeded.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpCAS,
							Key: key, Expected: expected, Value: newVal,
							ResultSwapped: swapped, ResultValue: prev,
							CallTime: callT, ReturnTime: retT,
						})
					} else {
						failed.Add(1)
						rec.Add(linearizability.Operation{
							ClientID: clerk.ClientID(), Type: linearizability.OpCAS,
							Key: key, Expected: expected, Value: newVal,
							CallTime: callT, ReturnTime: retT, Indeterminate: true,
						})
					}
				}
				opCancel()
			}
		}(clientIdx, ck)
	}
	wg.Wait()

	// Restore clean network briefly so all followers finish applying tail entries.
	cl.Network().SetDropRate(0)
	cl.Network().SetDelay(0, 0)
	metrics := cl.Metrics()
	_ = cl.WaitForConvergence(ctx, metrics.MaxCommitIndex)

	finalizeScenario(&res, start, cl, rec, int(attempted.Load()), int(succeeded.Load()), int(failed.Load()), true)
	res.Passed = res.Passed && res.Network.DroppedLoss > 0 && res.OpsSucceeded >= int(float64(res.OpsAttempted)*0.85)
	res.Notes = fmt.Sprintf("Survived 20%% packet loss (%d packets dropped, %d delayed) with %d/%d ops succeeding linearly.",
		res.Network.DroppedLoss, res.Network.Delayed, res.OpsSucceeded, res.OpsAttempted)
	return res
}

// Scenario 6: Log compaction via Snapshots + InstallSnapshot catch-up of a lagging follower.
func RunSnapshotCompactionCatchup(seed uint64) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		Name:        "snapshot-compaction-catchup",
		Description: "Compact leader log while follower is partitioned, then heal and catch up via InstallSnapshot RPC",
	}

	cl := NewCluster(ClusterConfig{
		NumNodes:          5,
		Seed:              seed,
		SnapshotThreshold: 8,
	})
	defer cl.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	leader, _, err := cl.WaitForLeader(ctx)
	if err != nil {
		res.Error = err.Error()
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}

	// Pick a follower to isolate while the remaining 4 nodes advance and compact.
	laggingFollower := (leader + 1) % 5
	activeGroup := make([]int, 0, 4)
	for i := 0; i < 5; i++ {
		if i != laggingFollower {
			activeGroup = append(activeGroup, i)
		}
	}

	cl.Network().Partition([]int{laggingFollower}, activeGroup)

	rec := NewHistoryRecorder()
	ck := cl.NewClerk(600)
	ck.SetReachabilityFilter(func(id int) bool { return id != laggingFollower })
	attempted, succeeded, failed := 0, 0, 0

	// Write 32 entries across 4 keys so the leader takes multiple snapshots and
	// truncates its log well beyond laggingFollower's index 0/1.
	for i := 0; i < 32; i++ {
		attempted++
		key := fmt.Sprintf("snap-key-%d", i%4)
		val := "val-" + strconv.Itoa(i)
		t0 := rec.Now()
		if err := ck.Put(ctx, key, val); err != nil {
			failed++
			res.Error = fmt.Sprintf("put %d failed: %v", i, err)
			break
		}
		succeeded++
		rec.Add(linearizability.Operation{
			ClientID: ck.ClientID(), Type: linearizability.OpPut,
			Key: key, Value: val, CallTime: t0, ReturnTime: rec.Now(),
		})
	}

	// Heal partition so leader detects nextIndex[laggingFollower] <= baseIndex
	// and streams InstallSnapshot RPC to catch the follower up!
	cl.Network().HealAll()
	ck.SetReachabilityFilter(nil)

	// Write one more entry and read all keys after heal.
	attempted++
	tPost := rec.Now()
	if err := ck.Put(ctx, "snap-key-0", "post-heal"); err == nil {
		succeeded++
		rec.Add(linearizability.Operation{
			ClientID: ck.ClientID(), Type: linearizability.OpPut,
			Key: "snap-key-0", Value: "post-heal", CallTime: tPost, ReturnTime: rec.Now(),
		})
	} else {
		failed++
	}

	for i := 0; i < 4; i++ {
		attempted++
		key := fmt.Sprintf("snap-key-%d", i)
		t0 := rec.Now()
		val, found, err := ck.Get(ctx, key)
		if err == nil {
			succeeded++
			rec.Add(linearizability.Operation{
				ClientID: ck.ClientID(), Type: linearizability.OpGet,
				Key: key, ResultValue: val, ResultFound: found, CallTime: t0, ReturnTime: rec.Now(),
			})
		} else {
			failed++
		}
	}

	metrics := cl.Metrics()
	if err := cl.WaitForConvergence(ctx, metrics.MaxCommitIndex); err != nil {
		res.Error = err.Error()
	}

	followerStatus := cl.Server(laggingFollower).Raft().Status()
	finalizeScenario(&res, start, cl, rec, attempted, succeeded, failed, true)
	res.Passed = res.Passed &&
		res.Metrics.SnapshotsTaken > 0 &&
		followerStatus.SnapshotsInstalled > 0 &&
		res.Error == ""
	res.Notes = fmt.Sprintf("Follower %d installed %d snapshot(s) (baseIndex=%d) and converged identically after log compaction.",
		laggingFollower, followerStatus.SnapshotsInstalled, followerStatus.BaseIndex)
	return res
}

func finalizeScenario(
	res *ScenarioResult,
	start time.Time,
	cl *Cluster,
	rec *HistoryRecorder,
	attempted, succeeded, rejected int,
	requireConvergence bool,
) {
	res.DurationMs = time.Since(start).Milliseconds()
	res.OpsAttempted = attempted
	res.OpsSucceeded = succeeded
	res.OpsRejectedOrTimedOut = rejected
	res.Network = cl.Network().Stats()
	res.Metrics = cl.Metrics()
	res.Invariants = cl.CheckInvariants(requireConvergence)

	check := linearizability.Check(rec.Operations(), linearizability.CheckOptions{})
	res.Linearizable = check.Linearizable
	res.LinearizabilityStates = check.CheckedStates
	if check.Linearizable {
		res.LinearizabilitySummary = fmt.Sprintf("LINEARIZABLE (%d ops across %d keys, %d states explored)",
			check.NumOps, check.NumKeys, check.CheckedStates)
	} else {
		res.LinearizabilitySummary = check.Violation
	}

	res.Passed = res.Linearizable &&
		res.Invariants.ElectionSafetyOK &&
		res.Invariants.LogMatchingOK &&
		(!requireConvergence || res.Invariants.StateConvergenceOK) &&
		res.Error == ""
}
