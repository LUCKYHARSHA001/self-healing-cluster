# Reproducible evaluation protocol

## Questions, not assumed results

1. Does health-triggered handover reduce client-observed disruption when degradation is detectable before failure?
2. What detection delay, false-positive rate, throughput cost, or leader oscillation does it introduce?
3. When does abrupt failure or loss of quorum make proactive transfer impossible?

Do not equate a synthetic degradation flag with CPU utilization, or a role change with recovered client availability. A successful committed operation on the replacement leader is the recovery observation used here.

## Trial setup

* Record OS, Go version/architecture, CPU, storage, node count, all timers, heap threshold, and self-healing setting.
* Use local storage outside synchronized folders, separate directories/volumes, and the same network/CPU constraints for each comparison.
* Start all three nodes; wait for one stable leader and a successful write. Warm up with an `observe` run.
* Run at least 30 trials per scenario; keep raw CSVs. Do not publish the smoke-test timings as scientific results.
* Clear network/synthetic faults and restore stopped nodes between trials. Never reset one node's persistent state while silently changing its identity or membership.

## Scenarios

| Scenario | Trigger | What it measures |
|---|---|---|
| Baseline | No fault, `observe` | Sequential client throughput and latency |
| Manual handover | `transfer` | Transfer mechanism independent of detector |
| Detectable health fault | `degrade` | Hysteresis + automatic handover + replacement commit |
| Abrupt leader crash | `observe`, then externally stop leader | Reactive availability recovery |
| Network delay/loss | Docker chaos `delay` / `loss` | Replication sensitivity, detection limits |
| Leader isolation | Docker chaos `partition` | Majority-side election; minority safety |
| CPU contention | Docker chaos `cpu` | Whether scheduler delay actually detects contention |

For a reactive comparison set `SELF_HEALING=false` in Docker's environment or use the local launcher's `-Reactive`. A synthetic degraded flag alone will not force a reactive leader to crash: use the same subsequent external failure schedule for both policies and record the fault timestamp. The current driver does **not** schedule that external process kill or infer its timestamp. Use an external experiment harness and align its timestamps with the CSV. Consequently, `degrade` versus abrupt crash alone is not a controlled proof of superiority.

## Driver behavior and output

The Go driver issues one command at a time, including HTTP leader discovery, and writes CSV columns:

`elapsed_ms,kind,latency_ms,success,leader_url,detail`

* `command`: every attempt and error; unsuccessful outcomes may still have committed.
* `trigger`: health/manual transfer request and response latency.
* `replacement_commit`: trigger-to-first-successful-command on a different leader.

Summary: successful operations/elapsed second, successful-command p50/p95/p99, successes, and failures. Discovery overhead, sequential execution, timeout bounds, and interval settings are part of these measurements. The transfer trigger call is synchronous, so operations are not issued while that call is outstanding; use a separate continuous-load harness for precise blackout measurement under manual handover. Status polling can miss brief leadership changes.

The driver leaves synthetic degradation enabled, so explicitly run the chaos tool's `recover` action on that node afterward. Each run uses a unique benchmark key but grows the append-only log. There is no compaction.

## Paper structure

An honest report should include: motivation; Raft safety model; detector/transfer design; hypotheses; hardware and workload; fault schedules; baseline controls; distribution plots with confidence intervals; failed handovers and false positives; limitations and threats to validity. No numerical claims or completed academic paper are supplied without controlled measurements.