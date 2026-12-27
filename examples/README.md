# worklease — Examples

Runnable examples demonstrating lease-based work coordination with `worklease`.
Each example uses the in-memory backend — no infrastructure required.
Swap in the PostgreSQL or etcd backend for production use.

---

## Examples

### [Subscription Cancellation](subscription-cancellation/)

A multi-step SaaS cancellation flow that crashes mid-execution. Best for:
- Understanding what worklease solves that a distributed lock does not
- Seeing how each worker reads the previous holder's exit (`PrevExit`): crash recovery (`ExitExpired`), a completed run (`ExitFinished`), and zombie fencing (`ErrFenced`) side by side

**Features**:
- Three sequential scenarios: happy path, crash recovery, zombie fencing
- `worker.Runner` keeping the lease alive across a long-running flow
- Effect-before-checkpoint ordering demonstrated explicitly

**Run**:
```bash
cd subscription-cancellation
go run .
```

---

### [Cross-Tenant Migration](cross-tenant-migration/)

A coordinator that migrates tenants one at a time across a shared database. Best for:
- Understanding checkpoint-as-cursor (progress through a collection, not steps in a flow)
- Seeing how crash recovery skips already-processed items rather than re-running from scratch

**Features**:
- For-loop coordination pattern with `worker.Runner` keeping the lease alive across many iterations
- Resume on `ExitExpired` or `ExitAbandoned`; retire the migration with `worklease.ErrRetire` once every tenant is done; explicit `CleanupTimeout`
- Checkpoint after each tenant — fine-grained recovery cursor
- Zombie fencing mid-batch with fencing token values in output

**Run**:
```bash
cd cross-tenant-migration
go run .
```

---

### [Cluster Singleton Scheduler](cluster-singleton-scheduler/)

A background scheduler that must run on exactly one cluster node at a time, using the
`leader` package. Best for:
- Understanding `leader.Elect` as a simplified alternative to the manual acquire/StartRenewal/Release lifecycle
- Seeing how `WithWaitForLease` turns a fail-fast election into an always-on standby
- Understanding how losing the lease (fencing or a closed lease window) propagates to the work function via context cancellation

**Features**:
- Scenario 1: Fail-fast election — the losing node gets `ErrLeaseHeld` and skips
- Scenario 2: Standby failover — `WithWaitForLease` blocks until the crashed leader's lease expires
- Scenario 3: Stalled renewal — `renewCtx` is cancelled when the lease window closes, and the successor reads `ExitExpired`
- Scenario 4: Persistent leaders in a retry loop — `BackoffInterval` paces the leader and `IdleInterval` the follower, so the loop needs no sleep of its own and the leader usually keeps leading
- `OnRelinquished` logs only a clean handover (`ExitFinished` or `ExitRetired`)

**Run**:
```bash
cd cluster-singleton-scheduler
go run .
```

---

### [Partition Processor](partition-processor/)

An event pipeline with a fixed set of named partitions, using the `pool` package. Best for:
- Understanding `pool.Pool` as a concurrent alternative to running a single `worker.Runner`
- Seeing `ActiveSlots` used for runtime observability of partition ownership
- Understanding `PermanentError` for permanent slot eviction and cross-holder checkpoint resume

**Features**:
- Scenario 1: Pool acquires all 6 partitions immediately; `ActiveSlots` shows concurrent ownership
- Scenario 2: Pool-A checkpoints per-partition cursors and stops through `PermanentError` (`ExitAbandoned`); Pool-B resumes from those offsets without waiting for the TTL
- Scenario 3: `PermanentError` evicts a decommissioned partition while the rest of the pool keeps running
- Scenario 4: `worklease.ErrRetire` retires a drained partition; `OnSlotRetired` fires and `Run` returns `nil`
- Explicit `IdleInterval` and `RerunInterval` pacing

**Run**:
```bash
cd partition-processor
go run .
```

---

### [Observability](observability/)

A stdlib-only `LeaseObserver` that produces real metrics — counts, latency, hold duration, and a fencing counter — without any external library. Best for:
- Understanding the v0.4 event-struct `LeaseObserver` as the injection seam for metrics, logs, and traces
- Learning the non-obvious patterns: per-operation latency from the `Duration` field, lease hold duration via `OnAcquire`/`OnRelease` correlation on `token.FencingToken()`, and a dedicated fencing counter via `OnFenced` (which fires *in addition to* the operation callback)

**Features**:
- A `metricsObserver` implementing `worklease.LeaseObserver` with only the standard library
- Per-operation call counts, error counts, and average latency (read from `e.Duration`)
- Lease hold duration correlated on the fencing token across `OnAcquire` → `OnRelease`
- A dedicated fencing counter, exercised by a real fencing scenario (a successor steals an expired lease)
- Exit-mode counters: releases per `ReleaseEvent.Mode` and reads per `ReadCheckpointEvent.PrevExit`, including an `ExitAbandoned` release
- Retention events: `OnForget`, including a fenced `Forget`, and a `VacuumObserver`'s `OnSweep` with rows deleted
- A comment block mapping each field to the equivalent Prometheus / OpenTelemetry instrument
- Compile-time interface assertion; injected via `Config.Observer`

**Run**:
```bash
cd observability
go run .
```

---

### [Renewal Backoff](renewal-backoff/)

A focused example demonstrating the v0.5 additions to the renewal and acquire lifecycle. Best for:
- Understanding the `WithWaitForLease` context cancellation contract — a deadline-exceeded wait now returns `context.DeadlineExceeded`, not `ErrLeaseHeld`
- Understanding bounded renewal retry with `WithRenewalBackoff` and how to detect `ErrLeaseWindowExhausted` via `context.Cause(renewCtx)`

**Features**:
- Scenario 1: `Acquire` + `WithWaitForLease` with a deadline context — `errors.Is(err, context.DeadlineExceeded)` demonstrates the v0.5 error contract
- Scenario 2: `StartRenewal` + `WithRenewalBackoff` with a short TTL — `ErrLeaseExpired` from `Renew` ends renewal at once; `context.Cause(renewCtx)` matches both `ErrLeaseWindowExhausted` and `ErrLeaseExpired`

**Run**:
```bash
cd renewal-backoff
go run .
```
