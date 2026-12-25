# raft-kv-jepsen

A zero-dependency Go 1.25 Raft consensus replicated key-value store with ReadIndex linearizable reads, log compaction (`InstallSnapshot`), client idempotency deduplication, and an embedded Jepsen-style chaos & linearizability verification suite.

## The Problem

Production strongly consistent coordination stores—such as **etcd**, **Consul**, and **TiKV**—must preserve strict linearizability across availability-zone (AZ) and WAN network failures. Three failure modes routinely break naive consensus implementations:

1. **Stale reads from a partitioned leader (split-brain reads):** When a network partition isolates the current leader into a minority, the majority elects a new leader and commits newer writes. Because the isolated old leader receives no higher-term RPCs, it still believes it holds leadership and will serve stale pre-partition values if it reads directly from its local state machine without confirming quorum leadership (`ReadIndex`).
2. **Log divergence under asymmetric partitions:** An isolated leader can append uncommitted entries at log indices where the majority concurrently commits different entries in a higher term. When the partition heals, naive index-by-index backtracking stalls recovery and mishandled truncation can corrupt committed prefixes.
3. **Duplicate side effects on client retries:** When a leader crashes or drops a reply after committing a `Put` or `CompareAndSwap`, retrying clients re-submit the command to the new leader. Without replicated `(clientID, seqNum)` idempotency deduplication (persisted across snapshots), non-idempotent operations like `CAS` can misreport results or break mutual exclusion.

`raft-kv-jepsen` implements the core Raft safety and liveness mechanisms from scratch using only the Go standard library, pairs them with a deterministic chaos network simulator, and proves linearizability over concurrent execution histories using a Wing & Gong / Porcupine-style state-space checker.

## Architecture & Protocol Flow

```mermaid
flowchart LR
    C["Idempotent Clerks (ClientID + SeqNum)"] -->|"Put / CAS / Get"| KV["Replicated KV State Machine + Dedup Table"]
    KV -->|"Propose / Snapshot"| R["Raft Consensus Engine (Follower / Candidate / Leader)"]
    KV -->|"ReadIndex (Quorum Heartbeat)"| R
    R <-->|"RequestVote / AppendEntries / InstallSnapshot"| NET["SimNetwork Chaos Fault Injector (Partitions / Drop / Delay / Crash)"]
    R <-->|"Persisted State + Snapshots"| ST["Durable Storage"]
    C -.->|"Invocation & Return Intervals"| LIN["Linearizability Verifier (Per-Key DFS + Memoization)"]
```

### Core Components

- **`internal/raft`**: Full Raft state machine (`Follower`, `Candidate`, `Leader`) with durable persistent state (`currentTerm`, `votedFor`, `log[]`), §5.4.1 log up-to-date `RequestVote` restriction, `AppendEntries` with fast conflict backtracking (`ConflictTerm` / `ConflictIndex`), leader no-op commit on election, **ReadIndex** quorum-confirmed linearizable reads, and **InstallSnapshot** log compaction.
- **`internal/network`**: Deterministic chaos transport (`SimNetwork`) supporting symmetric and directed asymmetric partitions, configurable packet drop rates, bounded latency/reordering, hard node crashes/restarts, and wire-equivalent deep copying of RPC payloads.
- **`internal/kv`**: Replicated `Put`, `Get` (via `ReadIndex`), and `CompareAndSwap` state machine with a `(clientID, seqNum)` deduplication table serialized inside snapshots, plus a leader-discovering retrying `Clerk`.
- **`internal/linearizability`**: Exact Wing & Gong / Porcupine-style DFS linearizability verifier with Herlihy & Wing per-key locality partitioning, `(bitset, state)` memoization, indeterminate timed-out write handling, and counterexample diagnostics.
- **`internal/chaos` & `cmd/raft-kv-jepsen`**: 6-scenario Jepsen-style fault-injection harness, continuous Election Safety & Log Matching invariant auditor, and Markdown/JSON report generator.

## Measured Chaos & Linearizability Results

Running `go run ./cmd/raft-kv-jepsen chaos --report-dir reports` (deterministic seed `42`, 5-node cluster, Go 1.25.5):

| Scenario | Verdict | Duration | Ops (OK / Total) | Linearizability | Raft Safety | Network Faults (Part / Loss / Crash) | Highlights |
|---|---|---:|---:|---|---|---:|---|
| `normal-quorum-commit` | **PASS** | 97 ms | 60 / 60 | LINEARIZABLE (415 states) | OK | 0 / 0 / 0 | Concurrent `Put`/`Get`/`CAS` across 4 clients |
| `leader-crash-failover` | **PASS** | 189 ms | 38 / 38 | LINEARIZABLE (461 states) | OK | 0 / 0 / 30 | Hard-crashed active leader mid-flight; automatic failover and restart convergence |
| `minority-partition-readindex` | **PASS** | 496 ms | 4 / 5 | LINEARIZABLE (4 states) | OK | 158 / 0 / 0 | ReadIndex rejected deposed leader read; unsafe local read caught as stale-read violation |
| `asymmetric-partition-heal` | **PASS** | 577 ms | 17 / 21 | LINEARIZABLE (17 states) | OK | 171 / 0 / 0 | 2-vs-3 asymmetric split; uncommitted minority entries truncated via fast conflict backtracking |
| `packet-loss-storm` | **PASS** | 345 ms | 40 / 40 | LINEARIZABLE (40 states) | OK | 0 / 53 / 0 | 20% packet drop + 3-15 ms jitter/reordering; zero linearizability violations |
| `snapshot-compaction-catchup` | **PASS** | 96 ms | 37 / 37 | LINEARIZABLE (37 states) | OK | 32 / 0 / 0 | Lagging follower caught up via `InstallSnapshot` (`baseIndex=32`) and converged identically |

### ReadIndex vs. Unsafe Local Read Contrast Proof

During the `minority-partition-readindex` scenario, the deposed leader (isolated in a 1-vs-4 minority partition) still believes it is Leader at its old term while the majority commits `"v2"` and CAS-updates to `"v3"`:

| Read Mode | Target Node | Majority Committed Value | Observed Outcome | Linearizability Checker Verdict |
|---|---|---|---|---|
| **ReadIndex (Default)** | Deposed Leader | `v3` | Rejected (`raft: quorum confirmation failed`) | **LINEARIZABLE** |
| **Unsafe Local Read (Control)** | Deposed Leader | `v3` | Returned stale `"v1"` | **VIOLATION DETECTED** |

```text
key "config:version": linearizability violation after 3/4 ops; earliest-returning op #4 (GET -> "v1") cannot match reachable register state "v3"
```

### Benchmarks

Measured on `windows/amd64` (13th Gen Intel Core i5-13420H, 3-node Raft-KV cluster over in-process `SimNetwork`):

| Benchmark | Latency | Throughput | Memory / Op | Allocs / Op |
|---|---:|---:|---:|---:|
| `BenchmarkRaftKVGetReadIndex` | 3.98 us/op | ~251k ops/s | 1,881 B/op | 28 |
| `BenchmarkRaftKVPut` | 30.80 us/op | ~32.5k ops/s | 51,594 B/op | 459 |
| `BenchmarkRaftKVCAS` | 46.76 us/op | ~21.4k ops/s | 57,732 B/op | 461 |
| `BenchmarkLinearizabilityCheck` (200 ops, 4 keys) | 100.72 us/op | ~9.9k checks/s | 332,961 B/op | 462 |

## Quickstart

Requires **Go 1.25+** (zero external dependencies).

```bash
# Static analysis and build
go vet ./...
go build ./...

# Run unit, Raft invariant, KV dedup, linearizability, and chaos tests with race detector
go test -v -race -count=1 ./...

# Run microbenchmarks
go test -run='^$' -bench=. -benchmem ./internal/...

# Run the 6-scenario Jepsen chaos suite and generate Markdown + JSON reports
go run ./cmd/raft-kv-jepsen chaos --report-dir reports

# Run the live partition + ReadIndex walkthrough
go run ./cmd/raft-kv-jepsen demo
```

Generated reports are written to `reports/chaos_linearizability_report.md` and `reports/chaos_linearizability_report.json`.

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — package layer boundaries (verified via AST boundary tests), protocol flows, invariants, and design trade-offs.
- [Security Policy](SECURITY.md) — supported versions, threat model scope, and vulnerability reporting.

## License

MIT — see [LICENSE](LICENSE).
