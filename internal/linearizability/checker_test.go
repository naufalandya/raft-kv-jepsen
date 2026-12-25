package linearizability

import (
	"fmt"
	"testing"
)

func TestCheckValidConcurrentHistory(t *testing.T) {
	// Client 1 writes "v1" [0, 10], Client 2 writes "v2" [15, 30],
	// Client 3 reads concurrently with Put("v2") [20, 25] and observes "v1" (valid!),
	// Client 4 reads after Put("v2") returned [35, 45] and observes "v2" (valid!).
	ops := []Operation{
		{ID: 1, ClientID: 1, Type: OpPut, Key: "k", Value: "v1", CallTime: 0, ReturnTime: 10},
		{ID: 2, ClientID: 2, Type: OpPut, Key: "k", Value: "v2", CallTime: 15, ReturnTime: 30},
		{ID: 3, ClientID: 3, Type: OpGet, Key: "k", ResultValue: "v1", ResultFound: true, CallTime: 20, ReturnTime: 25},
		{ID: 4, ClientID: 4, Type: OpGet, Key: "k", ResultValue: "v2", ResultFound: true, CallTime: 35, ReturnTime: 45},
	}

	res := Check(ops, CheckOptions{})
	if !res.Linearizable {
		t.Fatalf("expected valid concurrent history to be linearizable, got violation: %s", res.Violation)
	}
	if len(res.KeyResults) != 1 || len(res.KeyResults[0].Linearization) != 4 {
		t.Fatalf("unexpected key results: %+v", res.KeyResults)
	}
}

func TestCheckDetectsStaleReadViolation(t *testing.T) {
	// Put("v1") [0, 10], Put("v2") [15, 25], then Get() [30, 40] returns stale "v1"!
	ops := []Operation{
		{ID: 1, ClientID: 1, Type: OpPut, Key: "cfg", Value: "v1", CallTime: 0, ReturnTime: 10},
		{ID: 2, ClientID: 2, Type: OpPut, Key: "cfg", Value: "v2", CallTime: 15, ReturnTime: 25},
		{ID: 3, ClientID: 3, Type: OpGet, Key: "cfg", ResultValue: "v1", ResultFound: true, CallTime: 30, ReturnTime: 40},
	}

	res := Check(ops, CheckOptions{})
	if res.Linearizable {
		t.Fatalf("expected stale read to violate linearizability, but checker returned linearizable")
	}
	if res.Violation == "" {
		t.Fatalf("expected diagnostic violation message")
	}
}

func TestCheckCASLinearizabilityAndDoubleSwapDetection(t *testing.T) {
	// Two concurrent CAS("", "owner-A") and CAS("", "owner-B"):
	// At most ONE may succeed.
	validOps := []Operation{
		{ID: 1, ClientID: 1, Type: OpCAS, Key: "lock", Expected: "", Value: "owner-A", ResultSwapped: true, ResultValue: "", CallTime: 0, ReturnTime: 20},
		{ID: 2, ClientID: 2, Type: OpCAS, Key: "lock", Expected: "", Value: "owner-B", ResultSwapped: false, ResultValue: "owner-A", CallTime: 5, ReturnTime: 25},
		{ID: 3, ClientID: 3, Type: OpGet, Key: "lock", ResultValue: "owner-A", ResultFound: true, CallTime: 30, ReturnTime: 40},
	}
	if res := Check(validOps, CheckOptions{}); !res.Linearizable {
		t.Fatalf("expected mutually exclusive CAS to be linearizable: %s", res.Violation)
	}

	// Both CAS operations falsely report swapped=true -> violation!
	brokenOps := []Operation{
		{ID: 1, ClientID: 1, Type: OpCAS, Key: "lock", Expected: "", Value: "owner-A", ResultSwapped: true, ResultValue: "", CallTime: 0, ReturnTime: 20},
		{ID: 2, ClientID: 2, Type: OpCAS, Key: "lock", Expected: "", Value: "owner-B", ResultSwapped: true, ResultValue: "", CallTime: 5, ReturnTime: 25},
	}
	if res := Check(brokenOps, CheckOptions{}); res.Linearizable {
		t.Fatalf("expected double-succeeding CAS to violate linearizability")
	}
}

func TestCheckIndeterminateWriteSemantics(t *testing.T) {
	// Timed-out Put("v2") followed by Get() -> "v2" is linearizable (write took effect).
	opsCommitted := []Operation{
		{ID: 1, ClientID: 1, Type: OpPut, Key: "k", Value: "v1", CallTime: 0, ReturnTime: 10},
		{ID: 2, ClientID: 2, Type: OpPut, Key: "k", Value: "v2", CallTime: 15, ReturnTime: 25, Indeterminate: true},
		{ID: 3, ClientID: 3, Type: OpGet, Key: "k", ResultValue: "v2", ResultFound: true, CallTime: 30, ReturnTime: 40},
	}
	if res := Check(opsCommitted, CheckOptions{}); !res.Linearizable {
		t.Fatalf("expected committed indeterminate write to be linearizable: %s", res.Violation)
	}

	// Timed-out Put("v2") followed by Get() -> "v2" AND THEN Get() -> "v1" is NOT linearizable!
	opsFlapping := append(opsCommitted, Operation{
		ID: 4, ClientID: 4, Type: OpGet, Key: "k", ResultValue: "v1", ResultFound: true, CallTime: 50, ReturnTime: 60,
	})
	if res := Check(opsFlapping, CheckOptions{}); res.Linearizable {
		t.Fatalf("expected read reverting from v2 back to v1 to violate linearizability")
	}
}

func BenchmarkLinearizabilityCheck(b *testing.B) {
	var ops []Operation
	id := 0
	for k := 0; k < 4; k++ {
		key := fmt.Sprintf("bench-key-%d", k)
		var ts int64
		for step := 0; step < 25; step++ {
			id++
			val := fmt.Sprintf("v-%d", step)
			ops = append(ops, Operation{
				ID: id, ClientID: int64(step % 4), Type: OpPut, Key: key, Value: val,
				CallTime: ts, ReturnTime: ts + 10,
			})
			id++
			ops = append(ops, Operation{
				ID: id, ClientID: int64((step + 1) % 4), Type: OpGet, Key: key,
				ResultValue: val, ResultFound: true, CallTime: ts + 12, ReturnTime: ts + 20,
			})
			ts += 25
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := Check(ops, CheckOptions{})
		if !res.Linearizable {
			b.Fatalf("expected linearizable benchmark history: %s", res.Violation)
		}
	}
}
