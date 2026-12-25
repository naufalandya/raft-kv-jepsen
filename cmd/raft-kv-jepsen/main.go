package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"text/tabwriter"
	"time"

	"github.com/naufalandya/raft-kv-jepsen/internal/chaos"
	"github.com/naufalandya/raft-kv-jepsen/internal/linearizability"
)

const version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "chaos":
		os.Exit(runChaos(os.Args[2:]))
	case "demo":
		os.Exit(runDemo(os.Args[2:]))
	case "version", "--version", "-v":
		fmt.Printf("raft-kv-jepsen v%s\n", version)
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Println(`raft-kv-jepsen — Raft Consensus KV Store with ReadIndex & Jepsen Chaos Verifier

Usage:
  raft-kv-jepsen <command> [flags]

Commands:
  chaos     Run all 6 Jepsen-style fault-injection scenarios and write reports
  demo      Run an interactive walkthrough of partition, ReadIndex, failover, and snapshots
  version   Print version information`)
}

func runChaos(args []string) int {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	reportDir := fs.String("report-dir", "reports", "Directory to write Markdown and JSON reports")
	seed := fs.Uint64("seed", 42, "Deterministic PRNG seed for network simulator and Raft timers")
	jsonOut := fs.Bool("json", false, "Print full JSON report to stdout")
	quiet := fs.Bool("quiet", false, "Suppress table output")
	_ = fs.Parse(args)

	report := chaos.RunAllScenarios(*seed)

	mdPath, jsonPath, err := chaos.WriteReports(*reportDir, report)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error writing reports: %v\n", err)
		return 1
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else if !*quiet {
		fmt.Printf("raft-kv-jepsen chaos suite (seed=%d, total=%dms)\n\n", report.Seed, report.TotalDuration)
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SCENARIO\tRESULT\tDURATION\tOPS(OK/ALL)\tLINEARIZABLE\tSAFETY\tFAULTS(P/L/C)")
		for _, sc := range report.Scenarios {
			verdict := "PASS"
			if !sc.Passed {
				verdict = "FAIL"
			}
			lin := fmt.Sprintf("OK (%d st)", sc.LinearizabilityStates)
			if !sc.Linearizable {
				lin = "VIOLATION"
			}
			safety := "OK"
			if !sc.Invariants.ElectionSafetyOK || !sc.Invariants.LogMatchingOK || !sc.Invariants.StateConvergenceOK {
				safety = "FAIL"
			}
			fmt.Fprintf(tw, "%s\t%s\t%dms\t%d/%d\t%s\t%s\t%d/%d/%d\n",
				sc.Name, verdict, sc.DurationMs, sc.OpsSucceeded, sc.OpsAttempted,
				lin, safety,
				sc.Network.DroppedPartition, sc.Network.DroppedLoss, sc.Network.DroppedCrash)
		}
		_ = tw.Flush()

		for _, sc := range report.Scenarios {
			if sc.ContrastProof != nil {
				cp := sc.ContrastProof
				fmt.Printf("\nReadIndex contrast proof (old leader=%d, new leader=%d, majority value=%q):\n",
					cp.OldLeaderID, cp.NewLeaderID, cp.CommittedValueOnMajority)
				fmt.Printf("  - ReadIndex read on deposed leader  -> rejected=%v (%s)\n",
					cp.ReadIndexRejectedOldRead, cp.ReadIndexError)
				fmt.Printf("  - Unsafe local read on deposed      -> returned %q, linearizable=%v\n",
					cp.UnsafeLocalReadReturned, cp.UnsafeHistoryLinearizable)
				if cp.DetectedViolation != "" {
					fmt.Printf("  - Verifier diagnostic               -> %s\n", cp.DetectedViolation)
				}
			}
		}

		fmt.Printf("\nReports written:\n  - %s\n  - %s\n", mdPath, jsonPath)
	}

	if !report.AllPassed {
		return 1
	}
	return 0
}

func runDemo(args []string) int {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	seed := fs.Uint64("seed", 42, "Deterministic PRNG seed")
	_ = fs.Parse(args)

	fmt.Println("=== raft-kv-jepsen live cluster walkthrough ===")
	cl := chaos.NewCluster(chaos.ClusterConfig{
		NumNodes:          5,
		Seed:              *seed,
		SnapshotThreshold: 8,
	})
	defer cl.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	leader, term, err := cl.WaitForLeader(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "election failed: %v\n", err)
		return 1
	}
	fmt.Printf("[1/4] 5-node cluster elected leader=node-%d at term=%d\n", leader, term)

	ck := cl.NewClerk(1)
	rec := chaos.NewHistoryRecorder()

	t0 := rec.Now()
	if err := ck.Put(ctx, "ledger:head", "epoch-1"); err != nil {
		fmt.Fprintf(os.Stderr, "put failed: %v\n", err)
		return 1
	}
	rec.Add(linearizability.Operation{
		ClientID: 1, Type: linearizability.OpPut, Key: "ledger:head", Value: "epoch-1",
		CallTime: t0, ReturnTime: rec.Now(),
	})
	fmt.Println("[2/4] Committed ledger:head = \"epoch-1\" across quorum")

	majority := make([]int, 0, 4)
	for i := 0; i < 5; i++ {
		if i != leader {
			majority = append(majority, i)
		}
	}
	cl.Network().Partition([]int{leader}, majority)
	newLeader, newTerm, err := cl.WaitForLeader(ctx, majority...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "majority failover failed: %v\n", err)
		return 1
	}
	ck.SetReachabilityFilter(func(id int) bool { return slices.Contains(majority, id) })

	t1 := rec.Now()
	swapped, _, err := ck.CompareAndSwap(ctx, "ledger:head", "epoch-1", "epoch-2")
	if err != nil || !swapped {
		fmt.Fprintf(os.Stderr, "cas failed: swapped=%v err=%v\n", swapped, err)
		return 1
	}
	rec.Add(linearizability.Operation{
		ClientID: 1, Type: linearizability.OpCAS, Key: "ledger:head",
		Expected: "epoch-1", Value: "epoch-2", ResultSwapped: true, ResultValue: "epoch-1",
		CallTime: t1, ReturnTime: rec.Now(),
	})

	readCtx, readCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, _, riErr := cl.Server(leader).Get(readCtx, "ledger:head")
	readCancel()
	staleVal, _, _ := cl.Server(leader).GetUnsafeLocal(ctx, "ledger:head")

	fmt.Printf("[3/4] Partitioned old leader=node-%d vs majority (new leader=node-%d, term=%d):\n", leader, newLeader, newTerm)
	fmt.Printf("      - Majority CAS epoch-1 -> epoch-2 succeeded\n")
	fmt.Printf("      - ReadIndex Get on deposed node-%d rejected: %v\n", leader, riErr)
	fmt.Printf("      - Unsafe local read on deposed node-%d would have returned stale %q\n", leader, staleVal)

	cl.Network().HealAll()
	ck.SetReachabilityFilter(nil)
	t2 := rec.Now()
	val, found, err := ck.Get(ctx, "ledger:head")
	if err != nil {
		fmt.Fprintf(os.Stderr, "post-heal get failed: %v\n", err)
		return 1
	}
	rec.Add(linearizability.Operation{
		ClientID: 1, Type: linearizability.OpGet, Key: "ledger:head",
		ResultValue: val, ResultFound: found, CallTime: t2, ReturnTime: rec.Now(),
	})

	check := linearizability.Check(rec.Operations(), linearizability.CheckOptions{})
	inv := cl.CheckInvariants(false)
	fmt.Printf("[4/4] Healed partition -> linearizable Get returned %q (found=%v)\n", val, found)
	fmt.Printf("      - Linearizability check: linearizable=%v (%d states explored)\n", check.Linearizable, check.CheckedStates)
	fmt.Printf("      - Raft invariants: election_safety=%v log_matching=%v\n", inv.ElectionSafetyOK, inv.LogMatchingOK)
	return 0
}
