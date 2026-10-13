# Self-Healing Distributed Consensus Cluster

A Go/gRPC **research prototype** implementing static-membership Raft with health-triggered leadership transfer. Includes a replicated key/value store, CLI, live browser dashboard, local/Docker orchestration, chaos tools, and client-observed benchmarks.

**Not production-ready.** There is no authentication/TLS, snapshotting, dynamic membership, or exactly-once client protocol. Keep it on a trusted local network. Each node exclusively locks its data directory; a second process using that directory is rejected.

## What was present / what was added

The original repository contained the directory scaffold, Go module, protobuf contract, and generated stubs only. The implementation now adds persistent elections/votes/logs, majority replication, conflict repair, restart replay, checked leadership transfer, health monitoring, runnable commands, and automated tests. See the detailed audit at:

`C:\Users\harsh\OneDrive\Documents\self-healing-cluster\self-healing-cluster\docs\STATUS.md`

## Quick start on this Windows workspace

Prerequisite: Go **1.26.5 or newer**. Generated protobuf files are included; protoc is only needed when changing the contract.

```powershell
$root = 'C:\Users\harsh\OneDrive\Documents\self-healing-cluster\self-healing-cluster'
& "$root\deploy\local.ps1" start
& "$root\backend\bin\client.exe" status
& "$root\backend\bin\client.exe" set greeting hello
& "$root\backend\bin\client.exe" get greeting
& "$root\backend\bin\client.exe" transfer
```

Open **http://127.0.0.1:8001** for the dashboard. All client flags precede the command. To select a transfer target, use `-target n2 transfer` when n2 is a follower.

Stop the processes (Windows process termination; acknowledged commands are already persisted):

```powershell
& "$root\deploy\local.ps1" stop
```

State survives stop/start. Do not change the membership of existing data directories. To experiment with five nodes, use `start -Count 5` with fresh, separate state; the CLI/dashboard need the five corresponding HTTP endpoints. There is no online 3-to-5-node reconfiguration.

Directory ownership uses an OS lock on a persistent `.raft.lock` file (Windows, Linux, macOS, and supported BSD systems). The lock is released when the node stops or its process exits, including a forced termination. **Do not delete or replace that file while a node is running.** Use local storage: synchronized folders/network filesystems are not a substitute for reliable shared locking or durable storage. A stopped node instance cannot be started again; construct a new instance/process to restart it.

Local node defaults: 75 ms heartbeat, randomized 450–900 ms election timeout, 200 ms RPC deadline. HTTP binds to loopback unless explicitly overridden. JSON peer configuration is supported by `-config` (an object mapping node IDs to gRPC addresses); `-peers` overrides it. Run the node binary with `-help` for all options.

## Demonstrate self-healing

Find the leader with the CLI, then substitute its ID below:

```powershell
& "$root\chaos-injector\chaos.ps1" -Action degrade -Node n1
& "$root\backend\bin\client.exe" status
& "$root\chaos-injector\chaos.ps1" -Action recover -Node n1
```

This is a **synthetic health fault**, not actual CPU load. The monitor also samples Go heap allocation and scheduler delay, requires three consecutive bad samples, and uses a 10-second transfer cooldown. The leader selects a recently responsive, healthy, fully caught-up follower. That follower runs a normal majority election. It is never directly promoted by RPC.

Start with `-Reactive` to disable automatic transfer for baseline experiments. Manual transfer remains available. Self-healing cannot prevent a sudden crash or restore availability without a majority.

## Docker (Docker Engine + Compose required)

```powershell
docker compose -f "$root\deploy\docker\compose.yaml" up --build -d
docker compose -f "$root\deploy\docker\compose.yaml" down
```

The manifest starts three nodes with separate persistent volumes and HTTP ports 8001–8003, bound to host loopback. It intentionally enables synthetic chaos for local demonstrations. For Linux netem experiments, opt into elevated container network privileges:

```powershell
docker compose -f "$root\deploy\docker\compose.yaml" -f "$root\deploy\docker\compose.chaos.yaml" up --build -d
& "$root\chaos-injector\chaos.ps1" -Action delay -Node n1 -Value 200
& "$root\chaos-injector\chaos.ps1" -Action clear -Node n1
```

Other actions: `loss -Value 20`, `partition`, `cpu -Seconds 15`, `stop`, `start`. Network faults affect **outbound eth0 traffic**, including replies, not an arbitrary bidirectional link. CPU stress may not cross the portable scheduler-delay threshold; check metrics rather than assuming detection. `clear` removes the qdisc; do not leave faults active between trials. Do not use `down -v` unless intentionally deleting cluster data.

Docker configuration has not been executed on the initial workspace because Docker is unavailable.

## Tests and benchmarks

```powershell
Set-Location "$root\backend"
go test -count=1 -timeout=120s ./...
go vet ./...
go build ./...
& "$root\deploy\smoke.ps1"
& "$root\benchmarks\run.ps1" -Mode degrade -Seconds 30
```

The smoke test uses three real node processes on ports 15001–15003/18001–18003 and isolated temporary state. It always terminates its processes, retaining artifacts in the printed temporary directory.

Use `go test -race ./...` on a supported 64-bit Go/CGO toolchain. The supplied environment's `windows/386` Go cannot run the race detector.

The GitHub Actions backend workflow runs tests, vet, and builds on Windows and Linux, plus repeated race-detector tests on Linux. Adding the workflow is not evidence that hosted CI has passed; inspect its run after pushing. Regression coverage includes cross-process directory ownership, lock release after forced termination, whole-cluster restart, follower catch-up, and stopped-node write rejection.

Benchmark modes: `observe`, `transfer`, `degrade`. CSVs contain every command attempt, failures, leader URL, trigger, and first committed command on a replacement leader. The driver is **sequential**, includes leader discovery, and is not a peak-throughput load generator. See the experiment protocol:

`C:\Users\harsh\OneDrive\Documents\self-healing-cluster\self-healing-cluster\docs\EXPERIMENTS.md`

## API and consistency

* `GET /api/status`: node state, events, heap/scheduler metrics; observational, not linearizable.
* `POST /api/command`: `{"op":"set","key":"x","value":"y"}`, `{"op":"get","key":"x"}`, or `{"op":"delete","key":"x"}`. Send to leader.
* `POST /api/transfer`: `{"target":"n2"}` or `{"target":""}` for automatic target selection.
* `POST /api/chaos`: `{"degraded":true}`; only when `-allow-chaos` is enabled.

Reads enter the replicated log too, so stale/isolated leaders cannot successfully serve reads without a majority. This is deliberately simple but increases log growth. Timeouts or connection failures mean **unknown outcome**, not guaranteed rejection; the CLI does not automatically retry mutations. There are no client request IDs or deduplication.

Client leader discovery probes endpoints concurrently and cancels losing probes. A slow/unreachable first endpoint therefore does not block discovery of another reachable leader. The first reported leader is a hint, not a quorum certificate; actual commands still require Raft commitment. Already-canceled calls are rejected before appending, but cancellation after append can still have an unknown outcome.

The dashboard uses plain HTML/CSS/JavaScript, served by Go. React/Node was not added because no frontend framework/dependency configuration existed, and Node/npm was unavailable. It polls the status endpoints once per second and safely renders strings with `textContent`.