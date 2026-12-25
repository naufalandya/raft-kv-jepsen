# Raft-KV Jepsen Chaos & Linearizability Report

- **Generated At**: `2026-12-25T20:38:47Z`
- **Deterministic Seed**: `42`
- **Total Duration**: `1801 ms`
- **Suite Verdict**: **PASS**

## Scenario Summary

| Scenario | Result | Duration | Ops (OK / Total) | Linearizability | Raft Safety | Network Faults (Part / Loss / Crash) | Notes |
|---|---|---:|---:|---|---|---:|---|
| `normal-quorum-commit` | **PASS** | 97 ms | 60 / 60 | LINEARIZABLE (415 states) | OK | 0 / 0 / 0 | Baseline quorum replication, ReadIndex reads, and atomic CAS under zero injected faults. |
| `leader-crash-failover` | **PASS** | 189 ms | 38 / 38 | LINEARIZABLE (461 states) | OK | 0 / 0 / 30 | Leader 3 (term 1) crashed mid-replication; node 0 elected in term 2; crashed node restarted and converged. |
| `minority-partition-readindex` | **PASS** | 496 ms | 4 / 5 | LINEARIZABLE (4 states) | OK | 158 / 0 / 0 | Deposed leader 1 rejected ReadIndex read (raft: quorum confirmation failed); unsafe local read returned stale "v1" and was flagged non-linearizable. |
| `asymmetric-partition-heal` | **PASS** | 577 ms | 17 / 21 | LINEARIZABLE (17 states) | OK | 171 / 0 / 0 | Asymmetric split isolated [0 1] from majority [2 3 4]; uncommitted entries on node 0 were truncated on heal. |
| `packet-loss-storm` | **PASS** | 345 ms | 40 / 40 | LINEARIZABLE (40 states) | OK | 0 / 53 / 0 | Survived 20% packet loss (53 packets dropped, 160 delayed) with 40/40 ops succeeding linearly. |
| `snapshot-compaction-catchup` | **PASS** | 96 ms | 37 / 37 | LINEARIZABLE (37 states) | OK | 32 / 0 / 0 | Follower 3 installed 1 snapshot(s) (baseIndex=32) and converged identically after log compaction. |

## ReadIndex Linearizability Contrast Proof

Under a 1-vs-4 minority partition where the deposed old leader still believes it holds leadership:

| Read Mode | Target Node | Majority Committed Value | Observed Outcome | Linearizability Checker Verdict |
|---|---|---|---|---|
| **ReadIndex (Default)** | Deposed Leader `1` | `v3` | Rejected (`raft: quorum confirmation failed`) | **LINEARIZABLE** (no stale value served) |
| **Unsafe Local Read (Control)** | Deposed Leader `1` | `v3` | Returned stale `"v1"` | **VIOLATION DETECTED** |

Checker diagnostic for unsafe local read:

```text
key "config:version": linearizability violation after 3/4 ops; earliest-returning op #4 (GET -> "v1") cannot match reachable register state "v3"
```

## Detailed Telemetry

| Scenario | Max Term | Max Commit | ReadIndex OK / Rej | Dedup Hits | Snapshots Taken / Sent / Installed | RPCs Sent / Delivered |
|---|---:|---:|---:|---:|---:|---:|
| `normal-quorum-commit` | 1 | 41 | 20 / 0 | 0 | 0 / 0 / 0 | 228 / 228 |
| `leader-crash-failover` | 2 | 22 | 13 / 0 | 0 | 0 / 0 / 0 | 169 / 139 |
| `minority-partition-readindex` | 2 | 5 | 1 / 1 | 0 | 0 / 0 / 0 | 237 / 79 |
| `asymmetric-partition-heal` | 3 | 14 | 5 / 0 | 0 | 0 / 0 / 0 | 276 / 105 |
| `packet-loss-storm` | 1 | 29 | 12 / 0 | 0 | 0 / 0 / 0 | 204 / 138 |
| `snapshot-compaction-catchup` | 1 | 34 | 4 / 0 | 0 | 16 / 1 / 1 | 160 / 128 |
