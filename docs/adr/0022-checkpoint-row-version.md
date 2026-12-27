# ADR-0022: `Checkpoint` on PostgreSQL compares the row version

**Status:** Accepted
**Date:** 2026-12-26
**Affects:** ADR-0006 (what counts as a single attempt), ADR-0021 (comparison with PostgreSQL)
**Issues:** #171

## Context

When the server or the network stalls, a call to `Checkpoint` can reach its deadline after its statement was sent. pgx then gives up the connection and the call returns an error, but the server still runs the statement when it continues.

Up to v1.1.0 that statement matched on the work ID, the holder ID, the fencing token and an undeclared exit. If the holder had stored a newer checkpoint in the meantime, all of these still matched, and the older state replaced the newer one. The next holder then started from the older state. The fencing token cannot prevent this, because both writes come from the same holder.

It did not happen with lib/pq in the same tests, because there the call returns only after the stall has ended. That is a property of the driver, not of the backend.

The etcd backend already refuses such a write (ADR-0021).

## Decision

1. **`Checkpoint` names the row version that it read.** PostgreSQL gives every row a system column, `xmin`: the ID of the transaction that last wrote it. Every statement of the backend runs in its own transaction, so every write to a lease changes it. `Checkpoint` first reads `xmin`, and its `UPDATE` takes effect only if the row still has that value.
2. **The read decides the error.** No row for the holder and token is `ErrFenced`. A declared exit is `ErrLeaseExpired`.
3. **`Checkpoint` decides again when its write loses a race.** If another call wrote to the lease between the read and the write, `Checkpoint` reads again, until its write takes effect, the read gives an error, or a statement fails. As for etcd, this is one attempt in the sense of ADR-0006: the caller never sees a conflict error.
4. **An update that is refused although nothing changed is an error of its own.** The next read then returns the version that the update had named. Repeating at once would not help, so `Checkpoint` returns an error that is not a sentinel. Known causes are a trigger or a row security policy that skips the update, and a read that was sent to a replica that is behind.
5. **The other methods do not compare the version.** `Renew` stores no state, and it computes the new expiry from the time when it runs. A late `Release` or `Forget` does what the caller asked for. `Acquire` and `Sweep` decide inside one statement.

## Alternatives considered

- **Compare `updated_at`.** Two writes can have the same time, and a server clock can step back.
- **Compare `ctid`, the place of the row in the table.** Every update moves the row, and a vacuum frees the places that it left, so the row can come back to the place that was read. A late write would then match.
- **Add a counter column.** It is a schema change, and a process on an older version would not raise the counter.
- **Put the caller's deadline in the statement.** It compares the clocks of two machines.
- **Remember the last write in the backend value.** It is wrong when one holder uses two backend values.
- **`SELECT ... FOR UPDATE` in a transaction.** A stalled call would hold the row lock and block the newer one.

## Consequences

**Positive**

- A `Checkpoint` whose call has returned cannot replace a newer checkpoint, with pgx or with lib/pq.
- There is no schema change. Processes on older versions can share the table: their writes change `xmin` too. They keep the problem for their own late writes.

**Negative**

- `Checkpoint` takes two statements instead of one, and two more each time its write loses a race.
- The backend depends on `xmin`. A database that speaks the PostgreSQL protocol but has no such column does not work.
- A role must be able to read `xmin`. `SELECT` on the table includes it; `SELECT` on the ordinary columns does not.

**Limits**

- A late `Checkpoint` still takes effect if nothing was written to the lease since its read. An error therefore does not mean that nothing was written.
- When a connection is lost, a driver can make `database/sql` send a statement again although the first copy took effect. The second copy then changes nothing, and `Checkpoint` reads and writes again. If a `Release` came in between, `Checkpoint` returns `ErrLeaseExpired`, or `ErrFenced` if the next holder has already acquired the lease, but the first copy's state is stored and the next holder reads it.
- When one holder runs two `Checkpoint` calls at the same time, the last to commit is stored.
- Transaction IDs are reused after about four billion transactions. A late write could match a reused value only if that many ran between its read and its arrival.
