# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

---

## [v1.1.1] — 2026-12-27

v1.1.1 fixes a late `Checkpoint` on PostgreSQL. It changes no exported identifier, no schema and no module requirement. `gorelease -base=v1.1.0` reports no change to the exported API. **Before you upgrade, check the permissions of the PostgreSQL role:** a role with `SELECT` on single columns only must also be able to read `xmin` (see `UPGRADING.md`).

### Fixed

- `backend/postgres`: a `Checkpoint` that returned an error because the server or the network stalled can no longer replace a newer checkpoint later (#171, ADR-0022). This happened with pgx. `Checkpoint` now reads the version of the row, the system column `xmin`, and its update takes effect only if nothing was written to the lease since. If something was, it reads and decides again. There is no schema change.

### Changed

- `backend/postgres`: `Checkpoint` takes two statements instead of one. Its role must be able to read the system column `xmin`, which `SELECT` on the table includes, and its read must reach the primary server (see `UPGRADING.md`).
- `backend/postgres`: if PostgreSQL skips the update of a `Checkpoint` although the lease did not change, for example because of a trigger, the call returns an error that names the cause. Before, it returned `ErrLeaseExpired`.

### Documentation

- The README lists the permissions that the PostgreSQL role needs.

### Chore

- CI also runs the `backend/etcd` and `integration` suites on Go 1.27, with etcd 3.7 (#179).
- The CI workflows have read-only access to the repository and reference every Action by commit (#179).

---

## [v1.1.0] — 2026-12-26

v1.1.0 adds a backend for etcd. It changes no existing exported identifier and no behavior of the PostgreSQL and in-memory backends. `gorelease -base=v1.0.1` reports no incompatible change. The `go 1.26.0` line is unchanged, but the module now requires the etcd client and gRPC; `UPGRADING.md` lists the module versions that can move in your program.

### Known issues

- On PostgreSQL with pgx, a `Checkpoint` that returned a deadline error can still take effect later and replace a newer checkpoint (#171). v1.0.0 and v1.0.1 have the same problem. It did not happen with lib/pq in the same tests.

### Added

- `backend/etcd`: a production backend for etcd, created with `etcd.New(client, opts...)` and `etcd.WithPrefix` (#166, ADR-0021). It passes the same conformance and integration suites as the PostgreSQL backend. The README lists what to check before production use: access to the cluster, the TTL, client keepalive, a limit per request for short TTLs, the checkpoint size, compaction and snapshot restores. The module's `go.mod` now requires `go.etcd.io/etcd/client/v3` v3.7.5, which brings gRPC and protobuf; a program that does not import `backend/etcd` does not compile them, but its versions of these modules can move (see `UPGRADING.md`).

### Changed

- CI: a new job runs the `backend/etcd` and `integration` suites on etcd 3.5, 3.6 and 3.7 (#166).
- CI: `actions/checkout` and `actions/setup-go` updated to v7 (#164).
- Go toolchain directive bumped from go1.26.10 to go1.26.12 for GO-2026-7052, GO-2026-7051 and GO-2026-6859, reachable standard-library vulnerabilities fixed in go1.26.11 and go1.26.12. The `go 1.26.0` line is unchanged.
- Tests: specs for calls that overlap on one work ID, such as `Renew` with `Release`, run on the memory, PostgreSQL and etcd backends (#166). The specs in `backend/conformance` are unchanged.

### Documentation

- ADR-0021 records the design of the etcd backend. ADR-0006 is amended: a backend that has to read before it writes may decide again when it loses a race, within one attempt. ADR-0015 is amended: specs for overlapping calls are kept outside the conformance suite.
- The README says how to secure an etcd cluster and that checkpoints are not encrypted.
- The README, `UPGRADING.md` and `docs/ARCHITECTURE.md` name an open problem on PostgreSQL with pgx: a `Checkpoint` that timed out can replace a newer one (#171). The comments on `Lease.Checkpoint` and `backend.Backend` say that a context or storage error does not mean that nothing was written.
- `CONTRIBUTING.md` shows how to run the integration suite and the leader-loss spec on etcd.

---

## [v1.0.1] — 2026-10-28

v1.0.1 changes no exported identifier and no library behavior. It adds CI, test and documentation work, a security policy, a code of conduct and contribution templates. `gorelease -base=v1.0.0` reports no change to the exported API. The module's `go.mod` now requires `github.com/jackc/pgx/v5` v5.11.0, which only the tests import; the `go 1.26.0` line is unchanged.

### Added

- `SECURITY.md`: vulnerabilities are reported privately through GitHub, and fixes are released for the latest v1 release (#161).
- `CODE_OF_CONDUCT.md` (Contributor Covenant 2.1), issue forms for bug reports and feature requests, and a pull request template; `CONTRIBUTING.md` links the code of conduct and the security policy (#161).

### Changed

- Tests: the `backend/postgres` and `integration` suites run on pgx v5 (`github.com/jackc/pgx/v5/stdlib`) as well as lib/pq, selected by `WORKLEASE_TEST_POSTGRES_DRIVER` (#155). CI runs each supported Go version on both drivers, and `make ci` adds a `test-pgx` target. The two #113 cancellation specs no longer import lib/pq: on lib/pq they still require SQLSTATE 57014 in the error chain, and on pgx, which returns its own error, they require no SQLSTATE error. pgx v5.11.0 is a test-only dependency.
- CI: pull requests run `gorelease` (pinned to `golang.org/x/exp` v0.0.0-20261014143641-f0251eb4aa3e) against the newest release tag and fail on an incompatible change to the exported API, except a method added to `Lease`, `LeaseObserver`, `VacuumObserver` or `pool.Observer`, which ADR-0020 row 3 allows in a minor release. On a `release/vX.Y.Z` branch the job also checks that `vX.Y.Z` is a valid version for the changes (ADR-0020 row 1, #153).
- CI: Dependabot opens a weekly pull request against `dev` for new versions of the GitHub Actions the workflows use (#161). Go module versions are not updated automatically.

### Documentation

- Spec names, code comments, ADR-0019 and ADR-0020 no longer cite ids the repository does not define; decision ids outside ADR-0019 name their ADR (#157).
- README and ARCHITECTURE: on PostgreSQL, only an `Acquire` attempt that the database executes draws from the fencing sequence; an empty `workID`, or a context that is already done when an attempt starts, returns before anything is sent to the database (#159).

---

## [v1.0.0] — 2026-10-27

v1.0.0 freezes the API that v0.8.0 audited (ADR-0019) under the compatibility promise in ADR-0020. Against v0.8.0 the exported API gains `pool.ErrWorkFnRequired` and `leader.ErrFnRequired` and loses nothing (`gorelease -base=v0.8.0` reports those two compatible additions). The three changes under Breaking are changes of behavior or of the supported Go version, which `gorelease` does not report.

### Breaking

- The minimum Go version is 1.26 (`go 1.26.0` in `go.mod`; v0.8.0 declared 1.25.0). CI tests Go 1.26 and 1.27, the two latest releases. Go 1.25 is no longer a supported Go release, and `govulncheck` reports standard-library vulnerabilities on it that are fixed only in Go 1.26.
- `pool.ErrWorkFnRequired` and `leader.ErrFnRequired`: `pool.New` and `leader.Elect` return them when the work function is nil, as `worker.NewRunner` already returned `worker.ErrWorkFnRequired`. Both match `worklease.ErrConfigInvalid`. Before this change `pool.New` accepted a nil function and `Elect` did not check it.
- A nil or empty checkpoint state now reads back as a nil `State` on every backend and driver. Before, `Checkpoint` with a nil state read back as nil on the memory backend and with pgx, and as an empty non-nil slice with lib/pq; `Checkpoint` with an empty non-nil slice read back as an empty non-nil slice on every backend. PostgreSQL now stores NULL for either, and reads an empty stored value as nil, so rows written before this change read back as nil too. No schema change.

### Added

- `pool.ErrWorkFnRequired` and `leader.ErrFnRequired` (see Breaking).
- ADR-0020, the v1 compatibility promise (`docs/adr/0020-v1-compatibility-promise.md`), and a `NOTICE` file naming the copyright holder.

### Changed

- `worklease.ErrRetentionRequired` now matches `worklease.ErrConfigInvalid`, as the other configuration sentinels do. Its message is unchanged.
- `pool.Permanent(nil).Error()` no longer panics: it returns `"pool: permanent error"`.
- CI: `gofmt -l .` and the examples build run in `make ci`, and CI runs each example with a 60-second limit. A weekly workflow runs `govulncheck` on `dev`.
- The half-open-connection specs retry once on failure (#115). A stall of the runner or the database as long as the lease TTL expires the lease under test; a regression of #115 still fails on both attempts.
- CI and `make ci` run `go mod tidy -diff` in the root module and in each example, so a `go.mod` or `go.sum` that is not tidy fails the build. The six example modules require `github.com/aetomala/worklease v1.0.0`, resolved through their `replace` directive to the tree.
- Documentation: the README is rewritten for a first-time reader, with a complete quick start on the in-memory backend, the full error table, a Stability section, and the Go 1.26 floor. Its release history now lives in this file and in `UPGRADING.md`.
- The indirect dependencies `golang.org/x/net` (v0.56.0 to v0.62.0) and `golang.org/x/text` (v0.39.0 to v0.43.0) are raised to versions that fix the advisories `govulncheck` listed for them (GO-2026-6866, -6860, -6617, -6612, -6611, -6610, -6603 and GO-2026-6629). `golang.org/x/net` v0.62.0 requires `golang.org/x/text` v0.43.0, and the bump also raises the indirect `golang.org/x/sys` (v0.46.0 to v0.49.0) and `golang.org/x/tools` (v0.47.0 to v0.51.0). `govulncheck` reported no call into the affected code, and the library's own packages are unchanged.

---

## [v0.8.0] — 2026-10-23

### Breaking

- The package `github.com/aetomala/worklease/testutil` no longer exists (#94). Its mocks moved to `internal/testutil`, which cannot be imported outside this module; generate mocks of `worklease.Lease` and `backend.Backend` with mockgen in your own module.
- `pool.ErrNilLease` is renamed `pool.ErrLeaseRequired`; the message is unchanged. There is no alias.
- `worklease.Operation` values now start at 1 (`OperationCheckpoint` is 1, `OperationRenew` 2, `OperationRelease` 3, `OperationForget` 4), so the zero `Operation` is no longer `OperationCheckpoint`. Code that stored or compared the numeric values must be rebuilt.
- `backend/postgres` no longer imports `github.com/lib/pq`. Callers import a `database/sql` PostgreSQL driver themselves; a program that relied on the side-effect import now gets an `unknown driver` error from `sql.Open("postgres", …)` at run time. The README quick start shows the import.

### Added

- `backend.ErrFenced`, `backend.ErrLeaseHeld`, `backend.ErrLeaseExpired`, and `backend.ErrInvalidExitMode` (#95). The `worklease` sentinels of the same names are now the identical values, so `errors.Is` matches either name. The messages of `ErrLeaseHeld`, `ErrLeaseExpired`, and `ErrInvalidExitMode` are unchanged; the message of `ErrFenced` changed (see Changed). The non-test code of `backend/memory`, `backend/postgres`, and `backend/conformance` no longer imports the root package.
- `worklease.NoopObserver`, `worklease.NoopVacuumObserver`, and `pool.NoopObserver` (#96): embed one in an observer type to implement only the methods you need.
- `worklease.Operation.String`.
- `worklease.NewToken(workID, holderID, fencingToken, expiresAt)`: builds a `Token` for tests and fakes without acquiring a lease (#96). The token has no local lease window, so `StartRenewal` treats its window as already closed.
- `ExampleNewToken`.
- `ExampleNoopObserver`.

### Changed

- `pool.ErrConfigInvalid`, `worker.ErrLeaseRequired`, `worker.ErrWorkFnRequired`, and `leader.ErrLeaseRequired` now match `worklease.ErrConfigInvalid` with `errors.Is`; every message is unchanged.
- `Lease`, `Backend`, `LeaseObserver`, `VacuumObserver`, and `pool.Observer` document how they may grow. `Lease` states that implementations outside this module are not a stable target, because a minor release may add a method to it, and that a wrapper or fake embeds `Lease`. The observer interfaces may gain methods in a minor release, and the `Backend` method set is fixed from v1.0. `Backend` documents that every method must be safe for concurrent use.
- `checkpoint.Codec` godoc: `Decode` returns the zero value for nil data without calling the codec, so an implementation of `Unmarshal` need not accept a nil data slice.
- `backend/conformance` documents that importing it adds Ginkgo and Gomega to the importing module's dependency graph.
- The README "Future" list no longer includes the `Token` test constructor, which `NewToken` delivers (#96).
- ADR-0019 records the placement of the shared contract types and sentinels and a keep, remove, or internalize decision for every exported identifier (#95, #96).
- Godoc: per-sentinel docs; `Lease.Release` documents `ErrLeaseExpired` for a holder that already declared an exit; `Lease.Checkpoint`, `Renew`, and `Forget` name the holder ID in their `ErrFenced` condition; `Elect` documents `ErrLeaseRequired`; `Pool.ActiveSlots` documents that it lists slots whose `WorkFn` is executing; package comments for `backend`, `memory`, `checkpoint`, `leader`, `pool`, and `worker`.
- Godoc: `ErrConfigInvalid` lists the `pool`, `worker`, and `leader` configuration sentinels as members and states that `postgres.New`'s nil database error is not one; `pool.ErrConfigInvalid` no longer claims to cover every package; the README and ARCHITECTURE descriptions of `ErrFenced` say that `Checkpoint` and `Renew` also return it when the record was removed.
- The message of `ErrFenced` is now `worklease: fenced — the lease is no longer held by this token`: the sentinel is also returned when no record exists, after `Forget` or `Sweep`. Match it with `errors.Is`. The README states that message text is not part of the compatibility promise.

---

## [v0.7.1] — 2026-10-21

### Chore

- Go toolchain directive bumped from go1.26.9 to go1.26.10 for GO-2026-6809 (`crypto/x509`), a reachable standard-library vulnerability fixed in go1.26.10. The `go 1.25.0` floor is unchanged.
- `New(nil, Config{})` has a spec that pins the nil-backend check first in the documented check order (#120).
- A test in `backend/postgres` requires all 15 PostgreSQL error sites to wrap with `withCtxErr`, so `make ci` fails if one is removed (#121).
- A spec covers the renewal goroutine's closed-window check when the tick and the window timer are ready together (#122).

### Documentation

- `Lease.Checkpoint` and the backend `Checkpoint` comments state that a lapsed lease with no successor is revived by the write, and that `ErrLeaseExpired` follows only a declared exit (#127).
- The observability example lists `OnForget` among the callbacks `OnFenced` accompanies (#123).

---

## [v0.7.0] — 2026-10-19

### Breaking

- **PostgreSQL: the deprecated `clean_handoff` column is dropped (#86).** `schema.sql` no longer creates it. v0.6 and v0.7 never read or write it, so an existing table keeps working until you drop the column. Run `ALTER TABLE worklease_leases DROP COLUMN IF EXISTS clean_handoff` once no v0.5 process remains; after that, a rollback to v0.5 is not possible. See `UPGRADING.md`.
- `worklease.New` rejects a TTL below 1ms (#90). A TTL below 1ms is shorter than the 1ms offset `Release` writes into the past (ADR-0012), and PostgreSQL intervals resolve only to the microsecond.
- The PostgreSQL backend requires the READ COMMITTED isolation level, the PostgreSQL default (#89). Under REPEATABLE READ or SERIALIZABLE, a contended `Acquire` fails with SQLSTATE 40001 instead of returning `ErrLeaseHeld`. See the `backend/postgres` package documentation.
- `NewVacuum` takes a `VacuumConfig` and returns an error: `NewVacuum(b, cfg) (*Vacuum, error)` (#91, #92). A nil backend returns `ErrNilBackend`, and `Sweep` on a zero-value or nil `*Vacuum` returns `ErrNilBackend` instead of panicking. `worklease.New` also returns `ErrNilBackend` for a nil backend; its message changes from `worklease: New: backend is required` to `worklease: backend is required`.
- `LeaseObserver` gains `OnForget(ctx, ForgetEvent)` (#92). Custom implementations must add it. `Forget` reports every call to `OnForget`, and a fenced `Forget` also fires `OnFenced` with the new `OperationForget`.
- `pool.New` rejects an empty work ID with `ErrEmptyWorkID` and a repeated work ID with `ErrDuplicateWorkID`, both satisfying `errors.Is(err, pool.ErrConfigInvalid)` (#97). Before, an empty ID failed every attempt and backed off forever, and a duplicate's second slot only polled the lease every `IdleInterval` while its sibling held it.
- `leader.Elect` paces `Acquire` errors (#104). It returns `ErrLeaseHeld` only after waiting the new `leader.Config.IdleInterval` (default 1s, up to 20% jitter), and any other non-context `Acquire` error after `BackoffInterval`; context errors still return immediately. A follower looping on `Elect` no longer spins against the backend. Call `Lease.Acquire` directly for a single immediate attempt.

### Added

- `worklease.LeaseWindow(ctx)` reports the lease window the renewal goroutine tracks, from the renewal context or any context derived from it (#93). It advances with each successful renewal and, under a constant clock offset, never exceeds the true expiry. `Token.ExpiresAt()` remains the expiry recorded at acquisition.
- `worklease.ErrNilBackend`, `worklease.VacuumConfig`, `worklease.VacuumObserver`, and `worklease.SweepEvent`. `VacuumObserver.OnSweep` reports each sweep's options, rows deleted, duration, and error (#91, #92).
- `worklease.ForgetEvent`, `LeaseObserver.OnForget`, and `worklease.OperationForget` (#92).
- `leader.Config.IdleInterval` (#104), and `pool.ErrEmptyWorkID` and `pool.ErrDuplicateWorkID` (#97).
- `worklease.ErrConfigInvalid`: every error `worklease.New` returns, and `ErrNilBackend`, now match it with `errors.Is`, as `pool.ErrConfigInvalid` does for `pool.New` (#114). Messages are unchanged.

### Fixed

- `stopRenewal` no longer waits for an in-flight `Renew`, and the renewal context is cancelled with `ErrLeaseWindowExhausted` when the lease window closes, whether renewal is between ticks, backing off, or stalled in a `Renew` call (#88). Before, the window was checked only after a failed attempt, so work could run without a lease until the next tick or until a stalled call returned. Each `Renew` call runs with a deadline at the lease window. An abandoned call is reported to `OnRenew` with its context error, and its late result is discarded. The first window is the local start of the acquiring call plus TTL, so a database clock behind the application does not shorten it (#117).
- The PostgreSQL backend rounds a TTL up to the next whole microsecond instead of to the nearest microsecond, so a stored expiry is never earlier than the requested TTL (#90).
- The PostgreSQL backend now returns an error matching `ctx.Err()` when a statement is cancelled or hits its deadline mid-flight; before, only the driver error (`pq: canceling statement due to user request`) was wrapped, so `errors.Is(err, context.Canceled)` was false (#113). The driver error is still wrapped. `Lease.Acquire` with `WithWaitForLease`, `leader.Elect`, and `worker.Runner.Run` now return a matching error in that case. Present at least since v0.4.0; the v0.5 `WithWaitForLease` cancellation contract made it visible.
- PostgreSQL: reacquiring a lease now sets `acquired_at` to the new holder's acquisition time; before, it kept the row's creation time (#118). No migration: rows correct themselves on their next reacquisition.

### Chore

- Go toolchain directive bumped from go1.26.8 to go1.26.9 for GO-2026-6617, GO-2026-6613, GO-2026-6612, GO-2026-6611, and GO-2026-6603 (`net/http`), GO-2026-6608 (`mime/multipart`), and GO-2026-6607 (`crypto/tls`), all reachable standard-library vulnerabilities fixed in go1.26.9. Four of them are also reported against `golang.org/x/net` v0.56.0, where govulncheck finds no call from worklease code; `x/net` stays at v0.56.0 because v0.60.0 requires Go 1.26. The `go 1.25.0` floor is unchanged.
- The `integration/` suite runs every `worker`, `leader`, and `pool` composition spec on both the in-memory and PostgreSQL backends (#87). The PostgreSQL run uses its own schema, `worklease_integration`, and fails rather than skips when `WORKLEASE_REQUIRE_POSTGRES` is set.
- A PostgreSQL test stalls `Renew` on a real half-open connection through an in-process proxy (#115), and new specs pin memory `Sweep` iteration, renewal backoff, and the poll and renewal interval options (#116).

---

## [v0.6.0] — 2026-10-06

### Breaking

- **Postgres schema migration required.** `worklease_leases` gains `exit_mode`, `prev_exit_mode`, and `prev_holder_id` with two named CHECK constraints. Every `Acquire` writes these columns, so deploying v0.6 against a v0.5 schema makes every `Acquire` fail with a `column … does not exist` error. Apply the idempotent migration in `UPGRADING.md` before deploying. `clean_handoff` stays, deprecated, until a later release drops it.
- `Lease.Release` and `Backend.Release` take a required exit mode: `Release(ctx, token, mode)`. Choose `ExitFinished`, `ExitAbandoned`, or `ExitRetired`; any other value returns `ErrInvalidExitMode`. There is no default, so `defer Release` can no longer mark a failure as completed work.
- `Lease.ReadCheckpoint` and `Backend.ReadCheckpoint` return a `Checkpoint` (`State`, `PrevExit`, `PrevHolderID`) instead of `(state []byte, cleanHandoff bool)`.
- `worker.WorkFn` and `pool.WorkFn` receive `prior worklease.Checkpoint` instead of `prior []byte, cleanHandoff bool`.
- `ReleaseEvent` gains `Mode`. `ReadCheckpointEvent.CleanHandoff` is replaced by `PrevExit` and `PrevHolderID`.
- `pool.Observer` gains `OnSlotRetired(ctx, SlotRetiredEvent)`. Custom observers must add it.
- `SweepOptions.IncludeCrashed` is renamed `IncludeExpired`, and `Sweep` now keys on declared exits: retired rows always, expired rows only with `IncludeExpired`, finished and abandoned rows never.
- `pool.Config.BackoffInterval` zero value is now 1s; it was immediate retry. A slot whose work ID a peer holds now waits the new `IdleInterval` (default 1s, up to 20% jitter) instead of `BackoffInterval`, and `OnSlotBackoff` no longer fires for that case. A slot whose work function returned `nil` now waits the new `RerunInterval` (default 1s, up to 20% jitter) before running again; it reran immediately before.
- `backend.Backend` interface gains `Forget` and `Sweep` — any custom `Backend` implementation must add both methods. See `UPGRADING.md`.
- `worklease.Lease` interface gains `Forget` — any custom `Lease` implementation must add the method. See `UPGRADING.md`.

Behavior changes behind unchanged signatures:

- `worker.Runner`, `leader.Elect`, and `pool` release failed runs with `ExitAbandoned` and no longer release when fenced, when the lease window is exhausted, or, for `worker.Runner` and `pool`, when `ReadCheckpoint` fails. In that case the lease expires after its TTL and the successor sees `ExitExpired`. Successors no longer see failures as clean handoffs (#79).
- `Checkpoint` returns `ErrLeaseExpired`, without writing, once the holder has declared an exit with `Release`. It previously revived the released lease. A background checkpoint loop should stop on `ErrLeaseExpired`.
- A second `Release` with the same token returns `ErrLeaseExpired` and cannot overwrite the first declared mode. It previously succeeded.
- `leader.Elect` wraps a non-fenced `Release` error as `leader: release: …` when `fn` succeeded, matching `worker`; when `fn` failed, it returns `fn`'s error. Match with `errors.Is`.
- `leader.Config.OnRelinquished` fires only after a successful release with `ExitFinished` or `ExitRetired`. It no longer fires after `fn` returns an error.
- `Release` returns `ErrLeaseExpired` once the lease has expired, even when no successor has acquired it, and records nothing; the successor sees `ExitExpired`. Fencing is checked first (ADR-0012 amended).
- PostgreSQL `ReadCheckpoint` returns `ErrFenced` when the row does not exist; it returned empty state. The memory backend already did (#75).
- `ErrLeaseExpired` from `Renew` ends renewal immediately, without backoff. The renewal context's cause is `errors.Join(ErrLeaseWindowExhausted, ErrLeaseExpired)`, so `errors.Is` matches both (#84).
- `pool.Run` returns `nil`, not `ErrAllSlotsDead`, when at least one slot retired its work ID.

### Added

- `worklease.ExitMode` (`ExitNone`, `ExitFinished`, `ExitAbandoned`, `ExitRetired`, `ExitExpired`) and `worklease.Checkpoint`, aliases of the canonical `backend` types (ADR-0018).
- `worklease.ErrRetire` — return it, or wrap it, from a work function to release with `ExitRetired` and report success. `pool` stops the slot.
- `worklease.ErrInvalidExitMode`.
- `CleanupTimeout` on `worker.RunnerConfig`, `leader.Config`, and `pool.Config` (default 5s): the final `Checkpoint` and `Release` survive cancellation of the caller's context, bounded by this timeout (#80).
- `pool.Config.IdleInterval`, `pool.Config.RerunInterval`, `pool.Observer.OnSlotRetired`, and `pool.SlotRetiredEvent`.
- `Lease.Forget(ctx, token) error` — fencing-checked permanent deletion of a lease row.
- `worklease.Vacuum` / `worklease.SweepOptions` / `NewVacuum` — age-based bulk cleanup of retired and, optionally, expired lease rows via `Vacuum.Sweep`.
- `ErrRetentionRequired` — returned by `Vacuum.Sweep` when `SweepOptions.Retention <= 0`.
- `backend.SweepOptions` — canonical definition backing `worklease.SweepOptions` (type alias).

### Fixed

- A successor's handoff signal now describes the immediately previous holder. `clean_handoff` was carried forward by `Acquire`, so after A released and B crashed, C was told the handoff was clean (#73).
- Default `Vacuum.Sweep` no longer deletes rows whose last holder crashed (#74) or the resume points of work IDs that are only between holders (#76). `Retention` is redefined as how long a retired or expired row is kept after its last update.
- Final state and release survive a graceful shutdown. `Runner`, `Elect`, and `pool` ran the final `Checkpoint` and `Release` on the caller's cancelled context; on PostgreSQL both failed and the lease stayed held for a TTL (#80).
- A `pool` slot whose work ID a peer holds no longer polls `Acquire` in a tight loop (#81).
- Renewal no longer retries `ErrLeaseExpired` until the window closes (#84).
- Renewal goroutine retry window now advances after every successful renewal. Previously it stayed bounded by `token.ExpiresAt()` from `Acquire`, so once one TTL had elapsed the first transient `Renew` error cancelled `renewCtx` with `ErrLeaseWindowExhausted` while the lease was still valid in storage. The first window is also capped by the local acquire time plus TTL (monotonic clock), so a backend clock running ahead of the local clock can no longer extend retries past the true expiry.
- `New` rejects a negative `Config.TTL`, and the default renewal interval is floored at 1ns. Previously a TTL below 2ns produced a zero `TTL/2` interval, and a negative TTL a negative one; `time.NewTicker` then panicked inside the renewal goroutine and crashed the process.
- `worker.Runner.Run` stops lease renewal when the `WorkFn` panics. Previously the renewal goroutine kept renewing after a recovered panic, holding the lease indefinitely.
- `worker.ErrLeaseRequired` and `worker.ErrWorkFnRequired` messages now carry the `worker:` prefix used by every other package's sentinels. Match with `errors.Is`, not the message text.
- Holder-ID fencing parity: the memory backend now rejects `Checkpoint`, `Renew`, `Release`, and `Forget` with `ErrFenced` when the record's holder ID does not match the stored lease, as the PostgreSQL backend and ADR-0016 already specify. The PostgreSQL `Renew` no longer misreports a holder mismatch as `ErrLeaseExpired`. A new conformance spec pins the behavior.
- Memory backend boundary parity with PostgreSQL: `Renew` returns `ErrLeaseExpired` when the clock equals `expiresAt` (postgres: `expires_at > NOW()`), and `Sweep` deletes only rows strictly older than `Retention` (postgres: `updated_at < NOW() - retention`).
- Memory backend honors context cancellation: every method returns the context error without side effects when `ctx` is already done, as `database/sql` does for the PostgreSQL backend. Previously a cancelled `Acquire` still acquired the lease in memory, which hid cancellation-path behavior that differs on PostgreSQL. A new conformance spec pins the behavior.
- `leader.Config.OnLost` no longer fires when the parent context passed to `Elect` is cancelled. As documented, it fires only when the renewal context is cancelled by fencing or renewal failure.
- `Lease.ReadCheckpoint` wraps backend errors like the other `Lease` methods: `worklease: ReadCheckpoint: workID=… holderID=…: …` for `ErrFenced`, and `worklease: ReadCheckpoint: …` otherwise. Use `errors.Is`; a direct `err == worklease.ErrFenced` comparison no longer matches.
- `checkpoint.Decode` returns the zero value of `T` on a codec error instead of a partially decoded value. `Encode` and `Decode` wrap codec errors with `checkpoint: Encode:` and `checkpoint: Decode:` prefixes.

### Security

- `golang.org/x/text` bumped to v0.39.0 (GO-2026-5970) and `golang.org/x/net` to v0.56.0 (GO-2026-5942). Neither is reachable from worklease code. Both reach the module graph through `backend/conformance`, an exported package that third-party backends import, so those modules would otherwise inherit the vulnerable versions. `go mod tidy` also raises the indirect `golang.org/x/sys` to v0.46.0 and `golang.org/x/tools` to v0.47.0. The `go 1.25.0` floor and the `go1.26.8` toolchain are unchanged.

### Documentation

- ADR-0018 (explicit lease exit modes) accepted. Dated amendments to ADR-0010 (`OnRelinquished` fires only after `ExitFinished` or `ExitRetired`), ADR-0011 (pool pacing, retirement, cleanup), ADR-0012 (`Release` modes and expiry), ADR-0013 (lease window tracking, terminal `ErrLeaseExpired`), and ADR-0016 (retention keyed on declared exits).
- `docs/ARCHITECTURE.md` matches the shipped code: exit-mode handoff model, schema and query blocks, `Runner`/`Elect`/`pool` contracts, renewal window, residual risks R1–R11 (#77).
- README: quickstart rewritten around exit modes and a cleanup context; new sections for exit modes, retiring work, and row lifecycle (`Forget`, `Vacuum`); schema DDL synced to `schema.sql`.
- Examples demonstrate exit modes, `ErrRetire`, `OnSlotRetired`, `CleanupTimeout`, and per-mode observer counts.
- Godoc drift corrected: `Token`, `Checkpoint`, and `LeaseRecord` no longer claim a token or record comes from `Renew`, and `Forget` is listed among the operations that take one; `Acquire` docs on `Lease`, `Backend`, and the PostgreSQL backend state that `ErrLeaseHeld` means held *and unexpired*; `OnAcquire`/`AcquireEvent` document one event per poll under `WithWaitForLease`; `Token.ExpiresAt` documents that it is the acquisition-time expiry from the backend clock; `OnFenced` notes it does not fire for `ReadCheckpoint` or `Forget`; the `doc.go` `Backend` link resolves.
- `docs/ARCHITECTURE.md` roadmap and ADR index updated for v0.6 (ADR-0016 retention Accepted, ADR-0017 listed); `UPGRADING.md` notes that `Forget` also returns `ErrFenced` when no row exists.
- Examples: `partition-processor` no longer waits out the TTL after a clean `Release`; the stale comment predated ADR-0012. The `renewal-backoff` scenario 2 comment now explains that the window-exhausted path fires without any backoff retry.
- ADR-0016 retention component flipped from Proposed to Accepted.
- ADR-0017 added — schema migration remains caller-owned.

### Chore

- Go toolchain directive bumped from go1.26.5 to go1.26.8 for GO-2026-6090 (`crypto/tls`) and GO-2026-5972 (`encoding/asn1`), both reachable standard-library vulnerabilities fixed in go1.26.6. The `go 1.25.0` floor is unchanged.
- CI fails the test job if the PostgreSQL suite would skip: the job sets `WORKLEASE_REQUIRE_POSTGRES=1`, and the suite fails instead of skipping when that variable is set without `WORKLEASE_TEST_POSTGRES_DSN`.
- CI vets each example module before building it, and a failing example now fails the loop explicitly.
- `.gitignore` covers example binaries built in place and `.claude/settings.local.json`.
- The PostgreSQL test suite applies the embedded `schema.sql` instead of a duplicated DDL string.

---

## [v0.5.0] — 2026-06-29

### Breaking

- `Acquire` with `WithWaitForLease` now returns an error wrapping `ctx.Err()` — `fmt.Errorf("worklease: acquire cancelled: %w", ctx.Err())` — when the wait loop is cancelled or its deadline is exceeded, instead of the bare `ErrLeaseHeld` sentinel. The returned error satisfies `errors.Is(err, context.Canceled)` / `errors.Is(err, context.DeadlineExceeded)` and no longer satisfies `errors.Is(err, ErrLeaseHeld)`. This is a runtime break (not compile-detectable); the synchronous no-wait path is unchanged. See `UPGRADING.md`.
- **Postgres schema migration required** — databases created under v0.4 have `fencing_token BIGINT NOT NULL DEFAULT 1` and no `worklease_fencing_seq` sequence. Deploying v0.5 against a v0.4 schema causes every `Acquire` to fail at runtime with `pq: relation "worklease_fencing_seq" does not exist`. Apply the idempotent migration before deploying v0.5. See `UPGRADING.md`.

### Added

- `WithRenewalBackoff(initial, max time.Duration, jitter float64)` — configures the renewal goroutine's bounded-retry backoff policy (defaults 100ms / 5s / 0.20, clamped).
- `ErrLeaseWindowExhausted` — set as the cancel cause of the renewal context when the lease window closes before a renewal succeeds; inspect via `context.Cause(renewCtx)`.
- `RenewEvent.Attempt` — 1-based attempt counter delivered to `OnRenew`, incremented on each retry within the renewal goroutine; direct `Renew` calls always report `Attempt: 1`.
- Global fencing sequence — fencing tokens now come from a single monotonic source per backend instance: a Postgres `worklease_fencing_seq` SEQUENCE and a per-instance `atomic.Uint64` counter in the memory backend. Tokens are strictly increasing across all work IDs and survive row deletion (ADR-0016). The conformance suite asserts global monotonicity across distinct work IDs on both backends.
- ADR-0013 (renewal goroutine retry policy) and ADR-0016 (row lifecycle: global fencing sequence) added; ADR-0004 and ADR-0005 amended with v0.5 sections.

### Changed

- The renewal goroutine now retries a non-fencing `Renew` error with exponential backoff plus additive jitter, bounded strictly by the lease window, instead of cancelling on the first error. When the window is exhausted it cancels the renewal context with cause `ErrLeaseWindowExhausted`; a fencing error still cancels immediately with cause `ErrFenced` and is never retried.
- `StartRenewal` now derives its renewal context via `context.WithCancelCause`; the fencing and window-exhausted causes surface through `context.Cause(renewCtx)`. A normal `stopRenewal()` leaves the context uncancelled (`context.Cause` is `nil`).
- Postgres `Acquire` is now a single `INSERT … ON CONFLICT … RETURNING` statement sourcing the token from `nextval('worklease_fencing_seq')`, replacing the prior two-step `ExecContext` + read-back `SELECT` and closing the read-back race (R8/F4). The `queryAcquireRead` query was removed; zero returned rows (`sql.ErrNoRows`) map to `ErrLeaseHeld`.

### Documentation

- Created ADR-0013 and ADR-0016; amended ADR-0004 (renewal bounded retry) and ADR-0005 (acquire ctx.Err() propagation); synced `docs/ARCHITECTURE.md` and `README.md` to the v0.5 surface (bounded renewal retry, global fencing sequence, single-statement Postgres acquire, ctx-aware acquire cancellation).
- README quickstart DDL synced to `backend/postgres/schema.sql` — adds the v0.5 `worklease_fencing_seq` sequence, `nextval` default, and `updated_at` index; adds a canonical-source pointer so README and `schema.sql` cannot drift independently.
- Corrected Go version floor in `README.md` and all five example `go.mod` files from `1.26` to `1.25`, consistent with the library `go.mod` floor and the README badge.

### Chore

- Added `build-examples` CI job — iterates `examples/*/` as independent Go modules and runs `go build ./...` in each; a broken example now fails CI.
- Updated `Prerequisites` line in all five example READMEs from `Go 1.26+` to `Go 1.25+`, consistent with the library floor and `go.mod` directives.
- Removed duplicate cross-work-ID fencing-token monotonicity spec from the memory backend test suite — the identical property is asserted by the shared conformance suite (ADR-0015).
- README and ARCHITECTURE: documented that fencing tokens are monotonic but not contiguous — every `Acquire` attempt, including those that return `ErrLeaseHeld`, advances the underlying sequence; gaps are expected and carry no operational meaning.
- README: added `StartRenewal` direct-usage prose — call `stopRenewal()` before `Release`, and pass the original `ctx` (not `renewCtx`) to `Release`.
- Added `examples/renewal-backoff` — two-scenario example demonstrating the `WithWaitForLease` context-cancellation contract (`errors.Is(err, context.DeadlineExceeded)`) and `WithRenewalBackoff` + `ErrLeaseWindowExhausted` via `context.Cause(renewCtx)`.
- Observability example: `OnRenew` now tracks `e.Attempt` via a `renewRetries` counter incremented when `Attempt > 1`, surfacing the v0.5 renewal retry counter.

---

## [v0.4.0] — 2026-06-17

### Breaking

- `LeaseObserver` redesigned: the five flat-parameter methods are replaced by six event-struct methods — `OnAcquire(ctx, AcquireEvent)`, `OnCheckpoint(ctx, CheckpointEvent)`, `OnRenew(ctx, RenewEvent)`, `OnRelease(ctx, ReleaseEvent)`, `OnReadCheckpoint(ctx, ReadCheckpointEvent)`, and `OnFenced(ctx, FencedEvent)`. New `OnReadCheckpoint` callback; `OnFenced` now also fires on the `Release` path (it previously fired only on Checkpoint and Renew); a `Duration` field on all operation events measures the final backend call only — not the wait loop. Implementers of `LeaseObserver` must convert to the event structs. See `UPGRADING.md`.
- `pool.ErrConfigInvalid` message changed to `"pool: invalid configuration"`, and `pool.New` now returns the distinct sentinels below instead of the single `ErrConfigInvalid`. Callers matching the exact old error string must switch to `errors.Is(err, pool.ErrConfigInvalid)` (still satisfied by all three). `pool.Pool.Run` now returns `ErrAllSlotsDead` (previously `nil`) when all slots exit via `PermanentError`.

### Added

- `pool.Observer` interface (`OnSlotAcquired`, `OnSlotLost`, `OnSlotBackoff`, `OnSlotDead`) with event structs, injected via `pool.Config.Observer`; nil installs a no-op.
- `pool.Permanent(err error) error` — constructor returning a value that satisfies `PermanentError`, so a `WorkFn` can drop its slot without defining a custom error type.
- `pool.ErrAllSlotsDead` — returned by `pool.Pool.Run` when every slot exits via `PermanentError`, distinguishing a fully-dead pool from clean shutdown.
- Distinct `pool` config sentinels — `ErrNilLease`, `ErrEmptyWorkIDs`, `ErrWithWaitForLeaseProhibited` — each wrapping `ErrConfigInvalid`.
- `leader.Config` lifecycle callbacks — `OnElected` (after acquire, before `fn`), `OnLost` (when the renewal context is cancelled before `fn` returns), and `OnRelinquished` (after a successful `Release`). All optional; nil is a no-op.
- `backend/conformance` package — `RunSuite(newBackend func() backend.Backend) func()` returns a backend-agnostic Ginkgo spec tree that enforces memory-vs-Postgres parity structurally (ADR-0015). Wired into both backend test suites; expiry is exercised via non-positive TTL with no clock injection. Covers acquire/checkpoint/renew/release/read-checkpoint semantics including `ErrLeaseExpired` on renew-of-expired, `ErrFenced` on stale and never-acquired records, and slice-ownership invariants.
- `examples/observability` — a stdlib-only `LeaseObserver` reference implementation producing per-operation counts and latency, lease hold duration (via `OnAcquire`/`OnRelease` correlation on the fencing token), and a dedicated fencing counter, with a mapping to Prometheus/OpenTelemetry instruments.

### Changed

- `pool.Pool.ActiveSlots` now reflects slots that are actively executing `WorkFn` (marking moved to WorkFn entry), excluding the acquire phase.

### Fixed

- Memory backend no longer aliases caller slices (ADR-0014). `Checkpoint` now stores a defensive copy of the incoming `state`, and `ReadCheckpoint` returns a fresh copy of the stored slice. Previously, mutating a slice after `Checkpoint` or mutating a `ReadCheckpoint` result silently corrupted stored state — a backend-dependent bug, since the Postgres backend was immune via BYTEA serialization.

### Documentation

- Synced `docs/ARCHITECTURE.md`, `README.md`, and `doc.go` to the v0.4 surface (LeaseObserver event structs, pool observer/sentinels/`ErrAllSlotsDead`, leader callbacks, backend conformance suite, slice-ownership contract).
- Added ADR-0014 (backend slice ownership contract) and ADR-0015 (backend conformance suite); amended ADR-0007, ADR-0010, and ADR-0011 with v0.4 addenda.

---

## [v0.3.0] — 2026-06-13

### Breaking

- `checkpoint.Codec` interface methods renamed: `Encode` → `Marshal`, `Decode` → `Unmarshal`. Callers who implement `Codec` directly must rename their method implementations. Callers using only `checkpoint.JSON()` are unaffected — `JSONCodec` is updated transparently. The package-level generic helpers `Encode[T]` and `Decode[T]` are unchanged.

### Added

- `worklease.HasWaitForLease(opts []AcquireOption) bool` — reports whether a `[]AcquireOption` slice includes `WithWaitForLease`; used by `pool.New` to enforce that blocking acquisition is not passed through the pool
- `leader` package — `leader.Elect` acquires a work ID, starts managed lease renewal, calls `fn(renewCtx)`, stops renewal, and releases; fencing bypasses release and propagates via context cancellation
- `pool` package — `pool.Pool` distributes a fixed set of work IDs across competing processes; one slot goroutine per work ID; supports backoff on transient errors, immediate reacquisition on fencing, and `PermanentError` to drop a slot without reacquisition; `ActiveSlots()` reports currently held IDs
- `leader.Config.BackoffInterval` — optional duration Elect sleeps before returning on
  non-fencing paths; throttles retry loops that would otherwise see rapid
  acquire/release/reacquire cycling now that Release expires the lease immediately (issue #36)
- `examples/cluster-singleton-scheduler` — demonstrates `leader.Elect` with `WithWaitForLease`
  standby failover and fencing propagation via context cancellation; Scenario 4 shows
  competing retry loops with `BackoffInterval`
- `examples/partition-processor` — demonstrates `pool.Pool` with concurrent slot acquisition,
  `ActiveSlots` observability, checkpoint-as-cursor resume on clean handoff, and `PermanentError`
  slot eviction

### Fixed

- `Release` now expires the lease immediately in both the memory and PostgreSQL backends,
  allowing a successor to acquire without waiting for the TTL to elapse. Previously a
  cleanly-released lease required the same full TTL wait as a crashed holder.

### Chore

- Add integration tests for `worker.Runner`, `leader.Elect`, and `pool.Pool` against
  the real in-memory backend; covers first acquisition, crash recovery, clean handoff,
  fencing propagation, `PermanentError` eviction, and `ActiveSlots` observability
- Named `releaseGracePeriod` constant in the memory backend and documented the
  `Release` immediate-expiry postcondition in the `Backend` interface contract (issue #37)

---

## [v0.2.0] — 2026-06-09

### Fixed

- `postgres.Backend.Renew`: now returns `ErrLeaseExpired` when the lease has expired (fencing token matches but `expires_at ≤ NOW()`), matching the Backend interface contract and the memory backend's behaviour
- `postgres.Backend.ReadCheckpoint`: now returns `ErrFenced` when called with a stale fencing token, matching the Backend interface contract and the memory backend's behavior

### Added

- `worker.Runner` — lifecycle manager that wraps acquire/ReadCheckpoint/StartRenewal/Release; callers implement only `WorkFn`
- `examples/cross-tenant-migration` — runnable example demonstrating checkpoint-as-cursor, crash recovery mid-batch, and zombie fencing
- `examples/subscription-cancellation` — runnable example demonstrating crash recovery, zombie fencing, and clean handoff semantics
- `examples/README.md` — examples landing page
- Fixed `memory.Backend.Acquire`: checkpoint and `cleanHandoff` from an expired record are now preserved for the successor, matching the PostgreSQL backend's `ON CONFLICT DO UPDATE` semantics
- `LeaseObserver` interface — five hook methods (`OnAcquire`, `OnCheckpoint`, `OnRenew`,
  `OnRelease`, `OnFenced`) called synchronously after each `Lease` operation
- `Config.Observer` field — wire a `LeaseObserver` into a `Lease` instance at construction
  time; zero value (nil) installs a silent no-op observer
- `memory.Clock` interface — injectable clock for the in-memory backend
- `memory.WithClock` option — `memory.New(memory.WithClock(fc))` for deterministic expiry
  tests without sleeping
- `memory.Option` type — functional option type for the in-memory backend constructor
- ADR-0007: observer injection via `Config` field
- ADR-0008: `Clock` interface for in-memory backend testability
- `checkpoint` subpackage — `Codec` interface, `JSONCodec` implementation, and generic `Encode[T]`/`Decode[T]` helpers; `Decode[T]` returns the zero value on nil input (no prior checkpoint)
- ADR-0009: `checkpoint` subpackage — codec interface design, generics constraint, nil-bytes contract

---

## [v0.1.0] — 2026-06-06

### Added

- `Lease` interface: `Acquire`, `Checkpoint`, `Renew`, `Release`, `ReadCheckpoint`, `StartRenewal`
- `Token` value type with unexported fields and accessor methods (`WorkID`, `HolderID`,
  `FencingToken`, `ExpiresAt`) — implements `fmt.Stringer`
- `AcquireOption`: `WithWaitForLease`, `WithPollInterval`
- `RenewalOption`: `WithRenewalInterval`
- Error sentinels: `ErrFenced`, `ErrLeaseHeld`, `ErrLeaseExpired`
- `Config` struct with `TTL` and `HolderID` fields
- `New(backend.Backend, Config) (Lease, error)` constructor
- PostgreSQL backend (`backend/postgres`) — fencing via conditional `UPDATE … WHERE fencing_token = $n`
- In-memory backend (`backend/memory`) — for unit testing within a single process
- `backend/postgres/schema.sql` — `worklease_leases` table definition
- `doc.go` — package-level documentation
- `docs/ARCHITECTURE.md` — human-readable architecture document
- Architecture Decision Records ADR-0001 through ADR-0006 in `docs/adr/`
- `CONTRIBUTING.md` — contributing guide, ADR requirement, PR and code style guidelines
- `.github/workflows/ci.yml` — CI with lint and test jobs; Postgres service container for integration tests
- `go.mod` — module `github.com/aetomala/worklease`, Go 1.26.4
- `Makefile` — `build`, `test`, `lint`, `vuln`, `ci` targets
- `.golangci.yml` — `revive` and `godot` linters
- `.gitignore` — standard Go ignores
