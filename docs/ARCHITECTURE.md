# Architecture and safety boundaries

```mermaid
flowchart TB
  CLI[Go client / benchmark] -->|HTTP commands| API[Leader HTTP API]
  UI[Browser dashboard] -->|HTTP status polling| API
  API --> R[Raft state machine]
  M[Heap + scheduler-delay monitor] -->|sustained degradation| T[Leadership transfer coordinator]
  T --> R
  R --> S[Flushed state image: term, vote, log, commit]
  R <-->|gRPC Vote / Append / Transfer| F[Follower Raft nodes]
  F --> FS[Independent persistent state]
```

## Consensus

Each node serializes consensus changes under a mutex. Network calls execute outside the mutex with deadlines. One outstanding replication RPC per peer avoids stale success responses moving replication indexes backwards. Election responses are counted only for the active candidate term; higher-term replies force a step-down. Elections use randomized deadlines. Leaders append a current-term no-op and advance commit only for current-term entries replicated on a majority.

Followers validate the previous index/term and consecutive incoming entry indexes. A term conflict removes only an uncommitted suffix. Committed entries cannot be overwritten. Follower commit advancement is bounded by the prefix verified by the current AppendEntries request, not an unrelated local suffix. Commands are validated before entering the log. Empty command entries are internal no-ops.

On leadership loss, pending local response waiters are detached so a different entry at the same index cannot satisfy an old request. A client can still receive an unknown-outcome error after its command committed: request deduplication is future work.

The key/value machine applies committed entries sequentially. `get` is also logged; this provides a simple quorum-backed read barrier instead of implementing ReadIndex or time-based leases. A leader without recent majority acknowledgments steps down, and cannot acknowledge new commits without a majority even before that check runs.

## Persistence

A full JSON image contains node identity, static membership, current term, voted-for, entries, and commit index. Writes use a new temporary file, file sync, close, and replacement rename; Unix additionally syncs the containing directory. A persistence error places the node in a fail-closed state, preventing further successful consensus acknowledgments. Restart validates identity/membership, indexes, terms, commit bounds, and command contents, then replays the committed prefix.

This is intentionally simple, not a production WAL. Each persisted change rewrites the complete log; there are no snapshots, checksums, compaction, or directory ownership locks. Use separate local directories per node. Windows rename/power-loss durability is weaker than Unix directory-fsync behavior; process-crash tests are not power-loss tests. OneDrive-backed storage is not recommended for realistic durability/performance experiments.

## Preemptive transfer

```mermaid
sequenceDiagram
  participant M as Monitor
  participant L as Current leader
  participant F as Healthy follower
  participant Q as Other voting nodes
  M->>L: Sustained degradation
  Note over L: Freeze new proposals; keep replicating
  L->>F: AppendEntries until fully caught up
  F-->>L: Success + health indication
  L->>F: TransferLeadership(term, target, last index/term)
  Note over F: Validate current leader, health, complete log
  F-->>L: Accepted (not yet leader)
  F->>L: RequestVote(term + 1)
  F->>Q: RequestVote(term + 1)
  L-->>F: Vote if log is current
  Q-->>F: Vote under normal Raft rules
  Note over F: Become leader only after majority
  F->>L: AppendEntries in new term
  Note over L: Report transfer completion
```

The transfer request is a TimeoutNow-style trigger. It cannot bypass log freshness checks or majority voting. A same-term heartbeat must not cancel an accepted trigger. The coordinator waits for new-term leader contact before reporting completion. If a target does not win, normal elections provide recovery. A failed/timed-out transfer releases the proposal freeze if the original leader remains in the original term.

Telemetry adds hysteresis (three bad/good samples) and cooldown to limit oscillation. Follower eligibility uses its self-reported health and a recent successful replication response. This is not an independent health oracle. An unhealthy node may still win an ordinary election; health is a transfer preference, not a change to Raft voting safety.

## Transport, security, and scope

Inter-node transport uses the existing generated gRPC contract with added health and transfer-log metadata. Client/control/monitoring APIs use Go's HTTP server. Transport is plaintext and unauthenticated; membership-ID checks are not cryptographic authentication. Mutating endpoints are not CORS-enabled, but that is not a substitute for authorization. Do not expose this service to untrusted networks.

Out of scope: Byzantine faults, joint-consensus membership changes, pre-vote, snapshot installation, request deduplication, TLS/mTLS, production WAL, adaptive failure detectors, and formal model checking. Raft already supports leadership-transfer patterns in established implementations; the project's research question is the value of the **health-trigger policy and its measured tradeoffs**, not a claim to have invented leadership transfer itself.