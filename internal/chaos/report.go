package chaos

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// WriteReports writes both the JSON and Markdown chaos linearizability reports
// into reportDir (creating the directory if needed).
func WriteReports(reportDir string, report SuiteReport) (mdPath string, jsonPath string, err error) {
	if err := os.MkdirAll(reportDir, 0o755); err != nil {
		return "", "", fmt.Errorf("create report dir: %w", err)
	}

	jsonPath = filepath.Join(reportDir, "chaos_linearizability_report.json")
	rawJSON, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return "", "", fmt.Errorf("marshal report json: %w", err)
	}
	rawJSON = append(rawJSON, '\n')
	if err := os.WriteFile(jsonPath, rawJSON, 0o644); err != nil {
		return "", "", fmt.Errorf("write json report: %w", err)
	}

	mdPath = filepath.Join(reportDir, "chaos_linearizability_report.md")
	md := RenderMarkdown(report)
	if err := os.WriteFile(mdPath, []byte(md), 0o644); err != nil {
		return "", "", fmt.Errorf("write markdown report: %w", err)
	}

	return mdPath, jsonPath, nil
}

// RenderMarkdown formats a SuiteReport as a GitHub-flavored Markdown report.
func RenderMarkdown(report SuiteReport) string {
	var sb strings.Builder

	status := "PASS"
	if !report.AllPassed {
		status = "FAIL"
	}

	fmt.Fprintf(&sb, "# Raft-KV Jepsen Chaos & Linearizability Report\n\n")
	fmt.Fprintf(&sb, "- **Generated At**: `%s`\n", report.GeneratedAt)
	fmt.Fprintf(&sb, "- **Deterministic Seed**: `%d`\n", report.Seed)
	fmt.Fprintf(&sb, "- **Total Duration**: `%d ms`\n", report.TotalDuration)
	fmt.Fprintf(&sb, "- **Suite Verdict**: **%s**\n\n", status)

	sb.WriteString("## Scenario Summary\n\n")
	sb.WriteString("| Scenario | Result | Duration | Ops (OK / Total) | Linearizability | Raft Safety | Network Faults (Part / Loss / Crash) | Notes |\n")
	sb.WriteString("|---|---|---:|---:|---|---|---:|---|\n")

	for _, sc := range report.Scenarios {
		verdict := "PASS"
		if !sc.Passed {
			verdict = "FAIL"
		}
		linVerdict := "LINEARIZABLE"
		if !sc.Linearizable {
			linVerdict = "VIOLATION"
		}
		safety := "OK"
		if !sc.Invariants.ElectionSafetyOK || !sc.Invariants.LogMatchingOK || !sc.Invariants.StateConvergenceOK {
			safety = "VIOLATION"
		}
		faults := fmt.Sprintf("%d / %d / %d", sc.Network.DroppedPartition, sc.Network.DroppedLoss, sc.Network.DroppedCrash)
		notes := strings.ReplaceAll(sc.Notes, "|", "\\|")
		fmt.Fprintf(&sb, "| `%s` | **%s** | %d ms | %d / %d | %s (%d states) | %s | %s | %s |\n",
			sc.Name, verdict, sc.DurationMs, sc.OpsSucceeded, sc.OpsAttempted,
			linVerdict, sc.LinearizabilityStates, safety, faults, notes)
	}

	// Highlight the ReadIndex vs Unsafe Local Read contrast proof when present.
	for _, sc := range report.Scenarios {
		if sc.ContrastProof == nil {
			continue
		}
		cp := sc.ContrastProof
		sb.WriteString("\n## ReadIndex Linearizability Contrast Proof\n\n")
		sb.WriteString("Under a 1-vs-4 minority partition where the deposed old leader still believes it holds leadership:\n\n")
		sb.WriteString("| Read Mode | Target Node | Majority Committed Value | Observed Outcome | Linearizability Checker Verdict |\n")
		sb.WriteString("|---|---|---|---|---|\n")
		fmt.Fprintf(&sb, "| **ReadIndex (Default)** | Deposed Leader `%d` | `%s` | Rejected (`%s`) | **LINEARIZABLE** (no stale value served) |\n",
			cp.OldLeaderID, cp.CommittedValueOnMajority, cp.ReadIndexError)
		unsafeVerdict := "LINEARIZABLE"
		if !cp.UnsafeHistoryLinearizable {
			unsafeVerdict = "VIOLATION DETECTED"
		}
		fmt.Fprintf(&sb, "| **Unsafe Local Read (Control)** | Deposed Leader `%d` | `%s` | Returned stale `%q` | **%s** |\n\n",
			cp.OldLeaderID, cp.CommittedValueOnMajority, cp.UnsafeLocalReadReturned, unsafeVerdict)
		if cp.DetectedViolation != "" {
			fmt.Fprintf(&sb, "Checker diagnostic for unsafe local read:\n\n```text\n%s\n```\n", cp.DetectedViolation)
		}
	}

	sb.WriteString("\n## Detailed Telemetry\n\n")
	sb.WriteString("| Scenario | Max Term | Max Commit | ReadIndex OK / Rej | Dedup Hits | Snapshots Taken / Sent / Installed | RPCs Sent / Delivered |\n")
	sb.WriteString("|---|---:|---:|---:|---:|---:|---:|\n")
	for _, sc := range report.Scenarios {
		fmt.Fprintf(&sb, "| `%s` | %d | %d | %d / %d | %d | %d / %d / %d | %d / %d |\n",
			sc.Name,
			sc.Metrics.MaxTerm,
			sc.Metrics.MaxCommitIndex,
			sc.Metrics.ReadIndexConfirmed,
			sc.Metrics.ReadIndexRejected,
			sc.Metrics.DedupHits,
			sc.Metrics.SnapshotsTaken,
			sc.Metrics.SnapshotsSent,
			sc.Metrics.SnapshotsInstalled,
			sc.Network.Sent,
			sc.Network.Delivered,
		)
	}

	return sb.String()
}
