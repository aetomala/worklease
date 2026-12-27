# ADR-0021: etcd backend

**Status:** Accepted
**Date:** 2026-12-24
**Amends:** ADR-0006 (what counts as a single attempt), ADR-0015 (concurrency specs)
**Affects:** ADR-0001 (resource ownership), ADR-0020 (stored formats, supported versions)
**Issues:** #166

## Context

worklease ships two backends, PostgreSQL and in-memory. The `backend.Backend` contract is fixed for all of v1 (ADR-0020), so a third backend has to meet it as written.

etcd suits teams that already run it and want lease state to survive the loss of a node or a zone without operating a replicated SQL database. It differs from PostgreSQL in four ways that matter here:

- **Expiry belongs to the server.** etcd deletes a key when the etcd lease attached to it ends. There is no `expires_at` column to compare.
- **A transaction compares key metadata and whole values.** It can test whether a key exists, but not one field inside a value.
- **A lease and a write are separate requests.** Extending a worklease lease takes a grant, a transaction and a revoke, not one statement.
- **Every write has a cluster-wide revision** that only increases, which is what a fencing token needs.

The contract requires every method to be safe for concurrent use: the renewal goroutine calls `Renew` while the caller calls `Checkpoint`, `Release` or `ReadCheckpoint` on the same lease. Because each etcd operation spans several requests, another operation can land between them. Most decisions below exist to make that harmless.

## Decision

### 1. The backend is a package in the root module

`backend/etcd` lives in `github.com/aetomala/worklease`, next to `backend/postgres` and `backend/memory`.

One tag, one CI run and one conformance suite cover the library and all its backends. A program that does not import `backend/etcd` compiles no etcd or gRPC code.

The cost is a longer requirement list. Apart from the two spec packages (`backend/conformance` and `internal/overlap`) and the generated mocks, the etcd backend is the first non-test code in the library to import a third-party module, and the etcd client brings gRPC and protobuf with it. A client version is raised only after its own requirements are checked, including its `go` line, because ADR-0020 limits when the module's `go` directive may rise.

### 2. The caller owns the client

```go
func New(client *clientv3.Client, opts ...Option) (backend.Backend, error)
```

`New` returns an error for a nil client. It never closes the client, and it has no options for endpoints, credentials, timeouts or pooling: those belong to `clientv3.Config`. This follows ADR-0001.

### 3. One key per fact

| Key | Holds | Written by |
|---|---|---|
| `<prefix>fence/<workID>` | The holder ID. The key's modification revision is the fencing token | `Acquire` |
| `<prefix>live/<workID>` | The renewal ID: the ID, in hexadecimal, of the etcd lease granted by the last `Acquire` or `Renew`, or by a `Checkpoint` that revived a lapsed lease. The key is attached to the etcd lease of the last write that extended it; the worklease lease is held exactly while this key exists | `Acquire`, `Checkpoint`, `Renew`; deleted by `Release` |
| `<prefix>exit/<workID>` | The declared exit, as text. Exists only after the current holder declared one | `Release`; deleted by `Acquire` |
| `<prefix>prev/<workID>` | JSON: the previous holder's exit and ID | `Acquire` |
| `<prefix>state/<workID>` | The checkpoint bytes, as given. Absent when the state is nil or empty | `Checkpoint` |
| `<prefix>updated/<workID>` | The time of the last write, in RFC 3339 format | `Acquire`, `Checkpoint`, `Renew`, `Release` |

`Forget` deletes all six. `Sweep` deletes the other five, and only for a work ID that is not held, is past the retention, and was either retired or, with `IncludeExpired`, left with no declared exit. Only the live key is attached to an etcd lease, so the rest outlive the holder and a successor can read what it left.

Separate keys turn each question the contract asks into one that etcd can answer inside a transaction: "has this holder declared an exit?" is "does the exit key exist?". A single JSON record would have to be read, decided on in the client, and written back, which opens a gap for every other operation. Separate keys also let `Renew` record its time without rewriting the checkpoint, and let `Sweep` find old work IDs without reading any checkpoint.

This layout is a stored format. Every v1 release reads what any earlier v1 release with this backend wrote. A reader ignores JSON fields it does not know, and reads an exit value it does not know as `ExitExpired`, the cautious answer.

### 4. One prefix is one set of leases

`WithPrefix` sets the key prefix; the default is `worklease/`. `New` returns an error for an empty prefix and for one that does not end in `/`. Two backends with the same prefix on the same cluster share leases, which is how separate processes coordinate. Unrelated applications and environments on one cluster need different prefixes.

One prefix may extend another, as `worklease/billing/` extends `worklease/`, unless the next part is one of the key names above. A backend on `worklease/live/` would write keys that a backend on `worklease/` reads as live leases. `New` sees one prefix at a time and cannot detect this, so it is documented.

### 5. Every write states its conditions in the transaction

| Method | The write commits only if |
|---|---|
| `Acquire` | nothing was written for the work ID since `Acquire` read it (the updated key is unchanged) |
| `Checkpoint` | the fence key matches the caller's token and holder ID, no exit key exists, and nothing was written for the work ID since `Checkpoint` read it (the updated key is unchanged) |
| `Renew` | the fence key matches, and the live key exists with the renewal ID that `Renew` read |
| `Release` | the fence key matches, and the live key exists |
| `Forget` | the fence key matches |
| `Sweep`, per work ID | nothing was written for the work ID since `Sweep` read it (the updated key is unchanged) |

`Acquire`, `Checkpoint`, `Renew` and `Release` all write the updated key, so each of them changes its revision. An expiry does not, because etcd deletes the live key by itself. `Acquire` never writes the state key, so it cannot replace a checkpoint with an older one.

When the conditions of `Release` fail, the same transaction returns the fence key, and the method answers `ErrFenced` if it does not match and `ErrLeaseExpired` otherwise. `Checkpoint` and `Renew` give the same answers from their read, which they repeat when their write does not commit (decision 6).

`Acquire` asks for the live key first and returns `ErrLeaseHeld` without writing when it exists, so waiting on a held lease costs one read.

### 6. `Acquire`, `Checkpoint` and `Renew` decide again when their write loses a race

If another operation commits between the read and the write of one of these methods, so that the write does not commit, the method reads again and decides again, until its write commits, the read gives the answer (`ErrLeaseHeld`, `ErrFenced` or `ErrLeaseExpired`), or a request fails. No internal conflict error reaches the caller.

This is still one attempt in the sense of ADR-0006. PostgreSQL does the same inside a single statement: an `UPDATE` that waited for a row lock checks its `WHERE` clause again against the new row. Each lost race means that some other operation made progress. No other method needs this: `Sweep` leaves a work ID that changed for the next sweep, and `Release` and `Forget` decide inside their transaction.

### 7. A write revokes only the lease it displaced

`Checkpoint` and `Renew` attach the live key to a newly granted etcd lease in the same transaction that extends the worklease lease. When its write succeeds, each revokes the etcd lease that the write displaced, except in one case in decision 8. After an error from the write it revokes nothing, even if the write took effect, and the displaced lease ends by itself. `Checkpoint` knows that lease from its read, because its write commits only if nothing changed since; `Renew` gets it from the transaction. A grant that a lost race left unused is revoked too. The backend keeps no lease IDs in memory. Two overlapping extensions therefore do not revoke each other's lease.

A grant and a write are separate requests, so a write can reach etcd long after its lease was granted, and after a newer write. The conditions in decision 5 decide what happens then:

- **A late `Checkpoint` does not commit** if anything was written for the work ID since its read. Once its call has returned, it cannot replace a newer checkpoint, and it cannot move the live key to an etcd lease that is older than the last write. A call that is still running decides again (decision 6).
- **A late `Renew` does not commit** if another renewal was written since its read. The renewal ID in the live key tells it, and `Checkpoint` carries that ID forward.

`Renew` does not lose to a `Checkpoint` that runs at the same time, unless the lease had lapsed in between. If it did, a holder that checkpoints often could keep its own renewals from finishing while a node is slow. `Renew` can therefore displace the newer etcd lease of such a `Checkpoint`. The lease still lasts for the TTL from the start of that `Renew`, which is what the holder's renewal window counts on.

### 8. A failed or repeated write does not end a healthy lease

If a write returns an error, it may still have committed; the reply can be lost, or the context can end first.

- **`Checkpoint` and `Renew`** do not revoke the new etcd lease after a failed write. It may already carry the live key, and revoking it would end a healthy lease because of a transient error, which ADR-0013 exists to prevent. If the write did not commit, the unused lease holds no key and ends by itself after its TTL.
- **`Acquire`** does revoke it. The caller received no token, so a lease that did commit would only block others until it expired.

A client can also send a request again. The etcd client does so by itself when the server answers with a context error while the caller's context is still live, and an interceptor on the client may do so after a time limit. `Acquire`, `Checkpoint`, `Renew` and `Release` each recognize a write of their own that already committed and return success, provided that nothing else changed the work ID before the second copy arrived. If something did and the write cannot be recognized, `Acquire`, `Checkpoint` and `Renew` decide again. A call can then return an error although its first copy took effect. When `Renew` recognizes its own write, it leaves the etcd lease it displaced to end by itself.

A write of `Checkpoint`, `Renew`, `Release` or `Forget` can also reach etcd after the call returned an error. It then takes effect only under the conditions in decision 5. A late `Release` frees the lease if the caller still holds it. A late `Forget` deletes the work ID, with any checkpoint written since, unless another `Acquire` succeeded in between.

`Forget` does not recognize its own write: the second copy returns `ErrFenced`, although the first one deleted everything.

Revokes run on a context limited to one second that survives cancellation of the caller's. A revoke is cleanup: its failure is not reported.

### 9. Extending or releasing a lease starts with a read

`Checkpoint`, `Renew` and `Release` check their conditions with a read before they write. `Checkpoint` and `Renew` also take from it what their write compares (decision 5). The read comes before the grant and the write because of leader changes: etcd holds a read until a leader is elected, usually within a few seconds, while a lease grant or a write sent without a leader can wait for the server's whole request timeout, 7 seconds with default settings. A holder that starts a renewal during an election could lose much of a short lease window to that wait. A fenced or expired holder also learns so without writing.

A request that is already in flight when the leader fails can still wait that long, and a renewal can take longer than one request timeout, because its first read may wait for the election before a later request times out. Without a limit per request, the time between a renewal and the end of the lease must be longer than that; see Consequences.

### 10. The cluster sets a minimum TTL

etcd raises a short lease TTL to a minimum derived from its election timeout: 2 seconds with default settings, and longer on a cluster tuned for slow links. TTLs are also whole seconds, rounded up. The lease then lasts longer than the TTL asked for, never shorter, so the holder's own lease window stays safe. A successor may wait longer after a crash. `ExpiresAt` is computed from the TTL the server granted.

### 11. Concurrency specs run on every in-tree backend, outside the conformance suite

ADR-0020 lets `backend/conformance` tighten only in a major release, so v1.1.0 does not change `RunSuite`. Specs that overlap two operations on one work ID go in a package under `internal/`, and the memory, PostgreSQL and etcd suites all run them. Third-party backends are unaffected.

### 12. Observability uses what exists

`LeaseObserver` and `VacuumObserver` already report the duration and error of every backend call. Traces and RPC metrics attach to the caller's client through gRPC interceptors. Add them with `grpc.WithChainUnaryInterceptor` in the client's `DialOptions`: `grpc.WithUnaryInterceptor` replaces the interceptor the etcd client uses to retry requests and to refresh authentication tokens. The backend adds no hooks, logger or metrics of its own.

### 13. Supported etcd versions follow etcd's own support

The backend supports the etcd minor releases that the etcd project supports, and CI runs the suites on each. At v1.1.0 these are 3.5, 3.6 and 3.7. Dropping a release that etcd no longer supports is a minor-release change listed in the CHANGELOG.

## Alternatives rejected

- **A separate module.** It would keep the etcd client out of the root `go.mod`, at the price of a second tag, a second compatibility check and version skew between the backend and the conformance suite it must pass.
- **etcd's own session and lock packages.** A session keeps its lease alive by itself. Under this contract only `Renew` and `Checkpoint` may extend a lease; otherwise a stalled worker keeps work it is no longer doing.
- **Keepalive for `Renew`.** Keepalive restores the TTL from the original grant and ignores the one requested.
- **The condition of `Checkpoint` for `Renew` too.** In tests with a node that had stopped answering, renewals lost to the checkpoints of their own holder until the lease was gone.
- **One JSON record per work ID.** A first version kept the checkpoint, both exits and the update time in one value. `Renew` could not record its time without rewriting the checkpoint, so `Sweep` with `IncludeExpired` could delete the state of a holder that had renewed until it crashed.
- **A lock around `Sweep`.** The conditions already make concurrent sweeps safe: each work ID is deleted, and counted, once.
- **Returning `ErrLeaseHeld` when `Acquire` loses a race.** It is false when the other operation was a `Forget`, a `Sweep`, or a holder that has already released.
- **Exporting a parser for exit-mode text.** Comparing with `ExitMode.String()`, as the PostgreSQL backend does, needs no new public API.

## Consequences

**Positive**

- The contract and the existing conformance suite are unchanged.
- Expiry does not depend on clock agreement between workers.
- `Acquire` never overwrites a checkpoint, and it keeps the previous holder's declared exit. When one holder runs two `Checkpoint` calls at the same time, the last to commit is stored.
- A checkpoint that was acknowledged is not replaced by an older one whose call has already returned.
- A held lease costs a waiting worker one read per poll.

**Negative**

- `Checkpoint` and `Renew` each take four requests, and more when their write loses a race; PostgreSQL takes one statement.
- Each work ID takes up to six keys.
- `Sweep` compares times written by different workers with the sweeping worker's clock. Clock skew shifts when a work ID becomes eligible. It cannot delete a held lease.
- Checkpoint size is bounded by the server's request limit: just under 1.5 MiB of state with default settings.

**Operators must know**

- **Restoring a snapshot can repeat fencing tokens.** A plain restore moves the cluster's revision back, so a new holder can receive a token that was already issued. Restore with `--bump-revision` and `--mark-compacted`, using a bump larger than the number of writes since the snapshot.
- **Turn on automatic compaction.** Every checkpoint and renewal adds history. A cluster that never compacts eventually reaches its storage quota and refuses writes.
- **Leave room for a leader change.** A request in flight when the leader fails can take the server's request timeout to fail: 5 seconds plus twice the election timeout, 7 seconds by default. A renewal can take longer than one request timeout, because it may wait for the election first; in tests with default settings it took up to 17 seconds on a busy machine. Without a limit per request (see below), the TTL minus the renewal interval must be longer than that, with room for a retry. With the default interval of half the TTL, a 30-second TTL leaves only 15 seconds, and a 60-second TTL leaves 30.
- **Turn on client keepalive.** The etcd client sends requests to the cluster's nodes in turn. Without `DialKeepAliveTime` and `DialKeepAliveTimeout` it does not notice a node that stops answering while its connections stay open, such as a paused machine, and keeps using it. A renewal takes several requests, so it gets stuck on that node, and so do later attempts. In tests on a three-node cluster with one frozen node, 64 of 64 leases were lost without keepalive and none with 10 seconds and 3 seconds, at a TTL of 60 seconds. Those values drop the connection after about 13 seconds, so without a limit per request the TTL minus the renewal interval must be longer than that too. The backend cannot set or check this, because the caller owns the client (decision 2).
- **A short TTL needs a limit per request.** `StartRenewal` gives a renewal the whole lease window, and a caller cannot shorten it. A client interceptor that ends each request after a limit and sends it again keeps a short lease alive while a node does not answer. It helps only where normal requests are much faster than the limit. The backend allows it (decision 8). The README has an example with its limits.
- **Give calls a deadline.** While the cluster has no leader, a call without a deadline can return an error after several seconds or keep trying for minutes, because the client repeats some requests up to 100 times.

## Amendment (2026-12-26) — `Checkpoint` on PostgreSQL takes two statements

The first negative consequence says that PostgreSQL takes one statement for `Checkpoint` and `Renew`. From v1.1.1 this holds for `Renew` only. `Checkpoint` reads the version of the row and names it in its update, and it repeats both when another call wrote in between (#171, ADR-0022). A late `Checkpoint` can therefore no longer replace a newer one on PostgreSQL either.
