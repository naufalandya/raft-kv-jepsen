# Architecture

`raft-kv-jepsen` is organized as a layered, zero-dependency Go codebase separating pure consensus and verification algorithms from simulated networking, chaos harnesses, and CLI orchestration.

## Layer Boundaries

Package dependencies point strictly inward toward pure domain and algorithm packages. These boundaries are verified automatically on every test run by [`internal/arch_test.go`](../internal/arch_test.go) using Go's `go/parser` and `go/token` AST packages.

```mermaid
flowchart TD
    CMD["cmd/raft-kv-jepsen (CLI Entrypoint)"] --> CHAOS["internal/chaos (Cluster Harness, Scenarios, Reports)"]
    CMD --> LIN["internal/linearizability (Wing & Gong / Porcupine DFS Checker)"]
    CHAOS --> KV["internal/kv (Replicated KV State Machine & Clerk)"]
    CHAOS --> RAFT["internal/raft (Consensus Engine & Storage Interface)"]
    CHAOS --> NET["internal/network (SimNetwork Chaos Transport)"]
    CHAOS --> LIN
    KV --> RAFT
```

| Layer | Package | Responsibilities | Allowed Internal Imports |
|---|---|---|---|
| Core Consensus | `internal/raft` | Leader election, log replication, fast conflict backtracking, `ReadIndex`, `InstallSnapshot`, `Storage` & `Transport` interfaces | None (stdlib only) |
| Formal Verifier | `internal/linearizability` | Per-key DFS linearizability checker with memoization and indeterminate write semantics | None (stdlib only) |
| Fault Transport | `internal/network` | Deterministic directed-edge partitions, packet loss, delay/reordering, crash simulation | None (stdlib only) |
| State Machine | `internal/kv` | Replicated `Put`/`CAS`/`Get`, `(clientID, seqNum)` dedup table, snapshot encoding, retrying `Clerk` | `internal/raft` |
| Chaos Harness | `internal/chaos` | Multi-node cluster lifecycle, 6 fault-injection scenarios, Election Safety & Log Matching auditor, report rendering | `internal/raft`, `internal/kv`, `internal/network`, `internal/linearizability` |
| CLI | `cmd/raft-kv-jepsen` | `chaos`, `demo`, and `version` subcommands | `internal/chaos`, `internal/linearizability` |

None of the `internal/` packages import `cmd/` or `net/http`. `internal/raft` interacts with transport and durability exclusively through the `Transport` and `Storage` interfaces, keeping consensus logic decoupled from `SimNetwork` and disk/network implementations.

## Data and Control Flow

```mermaid
sequenceDiagram
    participant Clerk as "kv.Clerk"
    participant KV as "kv.Server"
    participant Raft as "raft.Node"
    participant Net as "network.SimNetwork"
    participant Store as "raft.Storage"

    Note over Clerk,Store: Write Path (Put / CompareAndSwap)
    Clerk->>KV: Put(clientID, seqNum, key, val)
    KV->>Raft: Propose(encodedCommand)
    Raft->>Store: SaveState(term, votedFor, log)
    Raft->>Net: AppendEntries RPC to quorum
    Net-->>Raft: Quorum ACK -> advance commitIndex
    Raft-->>KV: ApplyMsg via applyCh
    KV->>KV: Check dedup[clientID], apply mutation, notify waiter
    KV-->>Clerk: OpResult

    Note over Clerk,Store: Linearizable Read Path (ReadIndex)
    Clerk->>KV: Get(key)
    KV->>Raft: ReadIndex(ctx)
    Raft->>Raft: Ensure currentTerm commit (election no-op)
    Raft->>Net: Fresh AppendEntries heartbeat round to quorum
    Net-->>Raft: Quorum confirms leadership at term
    Raft-->>KV: readIndex
    KV->>KV: Wait until lastApplied >= readIndex, read local map
    KV-->>Clerk: (value, found)
```

## Key Invariants

1. **Election Safety**: At most one leader is elected in any given term. Enforced by persisted `(currentTerm, votedFor)` and strict quorum vote counting; continuously audited via `OnBecomeLeader` callbacks in `internal/chaos`.
2. **Leader Completeness & Log Matching**: `RequestVote` enforces the Raft §5.4.1 log up-to-date check; `AppendEntries` verifies `(PrevLogIndex, PrevLogTerm)` before appending and truncates conflicting suffixes only on term mismatch. Leaders only advance `commitIndex` by replica counting for entries in their own `currentTerm` (§5.4.2).
3. **Linearizable Reads via `ReadIndex`**: Upon election, a leader appends a no-op entry in its current term. Before serving `Get`, `ReadIndex` confirms a current-term commit exists, records `commitIndex`, and verifies quorum leadership via a fresh heartbeat round. The KV state machine then waits until `lastApplied >= readIndex` before reading. Partitioned minority leaders fail quorum confirmation and return `ErrQuorumLost` or `ErrNotLeader`.
4. **Exactly-Once State Machine Effects**: Every `Put` and `CompareAndSwap` carries `(ClientID, SeqNum)`. The deduplication table is mutated deterministically in `applyCommand` and serialized alongside the KV map in snapshots, surviving both leader failovers and `InstallSnapshot` compaction.
5. **Exact Per-Key Linearizability**: Exploiting the Herlihy & Wing locality theorem, `internal/linearizability` partitions multi-key histories by key and performs memoized DFS over `(remainingBitset, registerState)`. Timed-out writes marked `Indeterminate` are allowed to linearize at any valid point at or after `CallTime`, or never take effect.

## Failure Modes and Design Trade-Offs

| Failure Mode / Choice | Design Decision | Trade-Off |
|---|---|---|
| **In-memory durable storage (`MemoryStorage`)** | Deep-copies persisted state and snapshots across `CrashNode` / `RestartNode` cycles rather than writing to disk files. | Deterministic, fast CI execution without filesystem jitter; production deployments would implement `raft.Storage` over an fsynced WAL + BoltDB/Pebble. |
| **In-process RPC simulator (`SimNetwork`)** | Uses `raft.CopyRPC` to prevent slice aliasing and injects directed edges, loss, delay, and crash states directly. | Enables reproducible seed-based chaos testing and exact fault counters; real network transport (gRPC/TCP) is out of scope. |
| **Fast conflict backtracking** | `AppendEntriesReply` returns `ConflictTerm` and `ConflictIndex` so leaders skip whole conflicting terms in one RTT. | Slightly more handler logic than single-index decrement, but prevents recovery stalls after long asymmetric partitions. |
| **JSON command & snapshot encoding** | Uses Go standard library `encoding/json` for commands and snapshots. | Keeps the module zero-dependency and easy to inspect; a production engine would use protobuf or a binary framing format for lower allocation overhead. |
| **Per-client single-slot dedup table** | Tracks the latest `SeqNum` per `ClientID` assuming each `Clerk` executes operations serially. | O(clients) memory footprint inside snapshots; pipelining concurrent writes from the same `ClientID` would require a sliding-window dedup table. |
| **State-space search budget** | `CheckOptions.MaxStatesPerKey` caps DFS states (default `250,000`). | Bounds worst-case runtime on adversarial high-concurrency histories; histories exceeding the budget are conservatively flagged rather than hanging. |
