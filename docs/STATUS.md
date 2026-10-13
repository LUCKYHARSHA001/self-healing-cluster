# SRS audit and implementation status

## Initial audit

All five original files were inspected: ignore rules, module file, protobuf schema, and both generated Go stubs. The module had no dependency requirements/checksums yet. No handwritten backend, test, frontend, deployment, chaos, or benchmark implementation was present. The project is nested one directory below the VS Code workspace; changes were made inside the existing nested project, without moving it or initializing a new Git repository.

## Delivered scope

| SRS phase | Implementation | Remaining qualification |
|---|---|---|
| 1: Consensus | Term/vote/log persistence; randomized elections; gRPC handlers; per-peer next/match indexes; conflict repair; majority commit; replay; quorum-backed key/value commands; client CLI | Static membership; no snapshots, WAL, deduplication, pre-vote, or formal safety proof |
| 2: Self-healing | Heap/scheduler-delay sampling; hysteresis; cooldown; follower health response; caught-up target selection; write freeze; majority election on transfer | Not direct CPU/RSS monitoring; network RTT is observable but does not itself trigger transfer; synthetic flag is explicitly labeled |
| 3: Boot/orchestration | Flags, JSON peer-map loading, shutdown, local 3/5-node launcher, 3-node Docker Compose and persistent volumes | Docker unavailable locally, so manifests/image unexecuted; no 5-node Compose manifest |
| 4: Chaos/evaluation | PowerShell synthetic health, Docker stop/start, netem delay/loss/isolation, CPU stress; Go CSV benchmark and wrapper | Docker fault commands unexecuted; benchmark is sequential; external crash scheduling and controlled baseline study remain |
| 5: Dashboard/docs | Live dependency-free web UI; roles, health, term, progress, events; architecture diagrams; API, runbook, experiment methodology | Not React: no existing framework/Node toolchain; browser rendering not exercised; academic results/paper require experiments |

## Validation

The initial suite passed and a five-repeat run passed, covering:

* Persisted votes and prevention of double voting.
* Rejection of stale candidate logs.
* Log conflict repair, committed-entry protection, and restart replay.
* Commit bounds on heartbeat-verified prefixes.
* Fail-closed storage errors and corrupt-state rejection.
* Transfer target health and log validation.
* Single-node commits and minority commit rejection.
* Real loopback gRPC three-node replication, manual transfer, leader loss, and continued reads.
* Real loopback gRPC automatic telemetry transfer and recovery of health state.
* Five-node operation after two nodes stop.
* HTTP input validation and chaos endpoint opt-in.

Additional tests cover a bidirectional in-memory leader partition, majority-side progress, divergent uncommitted suffix repair after rejoin, and invalidation of old leader response waiters. The expanded suite also passed five repeated runs (`go test -count=5 -timeout=180s ./...`).

`go vet ./...` and `go build ./...` passed. The separate process-level smoke test passed CLI reads/writes, manual transfer, synthetic-health automatic transfer, static dashboard HTTP delivery, and CSV generation using temporary state and non-default ports. The written value remained readable after the transfers, and the CSV recorded a committed command on the replacement leader. Its logs are retained locally rather than committed as benchmark evidence. All four PowerShell scripts passed syntax parsing.

The race detector explicitly reports `-race is not supported on windows/386`. Docker, Node/npm, and Python are unavailable. No Docker execution, browser automation, race-clean claim, power-loss durability guarantee, performance superiority claim, or production-readiness claim is made.

## Recommended next work, in order

1. Run the suite with `-race` on Linux/amd64 (or another supported 64-bit CGO environment), then add randomized long-running partitions/restarts and a linearizability checker.
2. Validate Docker builds and all fault cleanup paths; run controlled fault trials on non-synchronized local storage.
3. Add mTLS/authentication before any non-local use, a checksummed WAL, snapshots, and request deduplication. Local directory ownership locking is now implemented (see below).
4. Add OS-specific CPU/RSS metrics and carefully calibrated network-degradation triggers; measure false positives rather than assuming a threshold is correct.
5. Extend the benchmark with concurrent workload and timestamped external failure scheduling; collect distributions for both policy settings.
6. If React is a strict assessment requirement, explicitly adopt its toolchain and migrate the existing status UI with browser tests.
7. Write the academic results/discussion after measurement; leadership transfer itself is established, while the detector policy and its evaluation are the contribution to investigate.

## Follow-up hardening

* **Exclusive directory ownership:** acquire an OS-backed lock before loading state; fail closed on contention/unsupported platforms; release on constructor failure, Stop, or process termination. Windows uses `LockFileEx`; Linux/macOS/supported BSD systems use `flock`. Never delete the persistent `.raft.lock` file while a node is running. This protects cooperating local processes, not shared/cloud storage against arbitrary replacement.
* **Terminal shutdown:** concurrent/repeated Stop is safe, stopped nodes reject RPCs/proposals, and late election/replication replies cannot persist state. Ownership is released only after network workers finish. Node startup errors now also release ownership.
* **Canceled requests:** already-canceled calls are checked before mutations. Cancellation after an append still has unknown-outcome semantics.
* **Immutable membership:** node construction copies the peer map rather than retaining mutable caller-owned configuration.
* **Concurrent leader discovery:** one slow endpoint no longer blocks all subsequent probes. Losing probes are canceled; context errors are preserved; mutations are still never automatically retried.
* **Regression tests:** cross-process lock exclusion and forced-exit release, constructor cleanup, concurrent Stop, no post-stop writes, late RPC replies, whole-cluster restart, restarted-follower catch-up, and client discovery/cancellation/no-retry behavior. Restart tests now stop the old instance before reopening its state; integration teardown stops nodes before deleting temporary directories.
* **CI:** Windows/Linux test/vet/build jobs and Linux/amd64 repeated race-detector runs are configured. Hosted workflow execution remains unverified until pushed/run on GitHub; local Windows/386 still cannot run the race detector.

Final validation for this pass: `go test -count=5 -timeout=180s ./...`, `go vet ./...`, and `go build ./...` all passed after correcting integration-test cleanup order. The five-repeat suite includes the late-reply shutdown test and whole-cluster restart test. The process-level smoke test passed again after these changes. Linux/amd64 backend and consensus-test cross-compilation passed; that is a compilation check, not Linux execution. Final local suite results are retained in the ignored backend hardening validation logs.