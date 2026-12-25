package chaos

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestChaosNormalQuorumCommit(t *testing.T) {
	res := RunNormalQuorumCommit(42)
	if !res.Passed {
		t.Fatalf("normal-quorum-commit failed: err=%q lin=%q inv=%+v", res.Error, res.LinearizabilitySummary, res.Invariants)
	}
}

func TestChaosLeaderCrashFailover(t *testing.T) {
	res := RunLeaderCrashFailover(1042)
	if !res.Passed {
		t.Fatalf("leader-crash-failover failed: err=%q lin=%q inv=%+v", res.Error, res.LinearizabilitySummary, res.Invariants)
	}
}

func TestChaosMinorityPartitionReadIndexAndStaleReadContrast(t *testing.T) {
	res := RunMinorityPartitionReadIndex(2042)
	if !res.Passed {
		t.Fatalf("minority-partition-readindex failed: err=%q lin=%q proof=%+v", res.Error, res.LinearizabilitySummary, res.ContrastProof)
	}
	if res.ContrastProof == nil {
		t.Fatalf("expected ContrastProof to be populated")
	}
	if !res.ContrastProof.ReadIndexRejectedOldRead {
		t.Fatalf("expected ReadIndex to reject stale leader read")
	}
	if res.ContrastProof.UnsafeHistoryLinearizable {
		t.Fatalf("expected unsafe local read without ReadIndex to fail linearizability verification")
	}
}

func TestChaosAsymmetricPartitionHeal(t *testing.T) {
	res := RunAsymmetricPartitionHeal(3042)
	if !res.Passed {
		t.Fatalf("asymmetric-partition-heal failed: err=%q lin=%q inv=%+v", res.Error, res.LinearizabilitySummary, res.Invariants)
	}
}

func TestChaosPacketLossStorm(t *testing.T) {
	res := RunPacketLossStorm(4042)
	if !res.Passed {
		t.Fatalf("packet-loss-storm failed: err=%q lin=%q net=%+v inv=%+v", res.Error, res.LinearizabilitySummary, res.Network, res.Invariants)
	}
}

func TestChaosSnapshotCompactionCatchup(t *testing.T) {
	res := RunSnapshotCompactionCatchup(5042)
	if !res.Passed {
		t.Fatalf("snapshot-compaction-catchup failed: err=%q lin=%q metrics=%+v inv=%+v", res.Error, res.LinearizabilitySummary, res.Metrics, res.Invariants)
	}
}

func TestWriteReports(t *testing.T) {
	dir := t.TempDir()
	rep := SuiteReport{
		GeneratedAt:   "2026-12-25T20:30:00Z",
		Seed:          42,
		TotalDuration: 100,
		AllPassed:     true,
		Scenarios: []ScenarioResult{
			{
				Name:                  "smoke",
				Passed:                true,
				DurationMs:            100,
				OpsAttempted:          10,
				OpsSucceeded:          10,
				Linearizable:          true,
				LinearizabilityStates: 11,
				Invariants: InvariantReport{
					ElectionSafetyOK:   true,
					LogMatchingOK:      true,
					StateConvergenceOK: true,
				},
			},
		},
	}

	mdPath, jsonPath, err := WriteReports(dir, rep)
	if err != nil {
		t.Fatalf("WriteReports failed: %v", err)
	}
	if filepath.Base(mdPath) != "chaos_linearizability_report.md" || filepath.Base(jsonPath) != "chaos_linearizability_report.json" {
		t.Fatalf("unexpected report paths: %s, %s", mdPath, jsonPath)
	}
	rawMD, err := os.ReadFile(mdPath)
	if err != nil || !strings.Contains(string(rawMD), "Raft-KV Jepsen Chaos & Linearizability Report") {
		t.Fatalf("markdown report invalid: err=%v", err)
	}
}
