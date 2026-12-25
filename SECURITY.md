# Security Policy

## Supported Versions

Security fixes are maintained on the latest `main` branch targeting Go 1.25+.

| Version | Supported |
|---|---|
| `main` (latest) | Yes |
| Older snapshots | No |

## Threat Model Scope

`raft-kv-jepsen` is a zero-dependency Raft consensus engine, replicated key-value state machine, and deterministic in-process Jepsen chaos verifier.

- **In scope**: Consensus safety bugs (split-brain commits, log corruption, stale linearizable reads under `ReadIndex`), data races under concurrent RPC/client access, panic or denial-of-service vectors in RPC/snapshot/linearizability decoding, and unsafe file handling in report generation (`--report-dir`).
- **Out of scope**: Transport-level confidentiality, peer authentication, and client authorization. The repository uses an in-process `SimNetwork` transport and in-memory `MemoryStorage` without network listeners. Anyone adapting `internal/raft` to a real network must supply an authenticated, mutually encrypted (mTLS) `raft.Transport` and secure on-disk `raft.Storage`.
- **`GetUnsafeLocal` control method**: `kv.Server.GetUnsafeLocal` intentionally bypasses `ReadIndex` solely to verify stale-read detection in chaos tests and must never be exposed in production read paths.

## Reporting a Vulnerability

If you discover a security or consensus-safety vulnerability:

1. **Do not** open a public issue with exploit details before a fix is coordinated.
2. Report it via GitHub Security Advisories (private vulnerability reporting) on this repository, or contact the repository maintainer privately with:
   - A concise description of the issue and affected package/file.
   - Steps to reproduce (a minimal `go test` reproducer or deterministic chaos seed is ideal).
   - Impact assessment (e.g., safety invariant violation, race condition, unbounded allocation).
3. You can expect an initial acknowledgment within 72 hours and a coordinated resolution timeline once verified.
