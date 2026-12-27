// Package postgres implements the worklease Backend on PostgreSQL.
//
// No operation opens an explicit transaction: each statement runs in its own
// implicit transaction at the session's default isolation level. The backend
// requires READ COMMITTED, the PostgreSQL default. Under REPEATABLE READ or
// SERIALIZABLE, a contended Acquire fails with a serialization error (SQLSTATE
// 40001) instead of returning backend.ErrLeaseHeld, and concurrent Renew or
// Release calls on one lease can fail the same way. Fencing stays correct at
// every level, because a serialization failure aborts the statement and never
// reports success. If the database or role defaults to another level, pin READ
// COMMITTED for the role worklease connects as, for example with ALTER ROLE
// ... SET default_transaction_isolation = 'read committed'.
//
// Every statement must reach the primary server. Checkpoint and ReadCheckpoint
// can fail when a proxy sends their reads to a replica that is behind.
//
// The schema is in schema.sql in this package's directory. Applying and
// migrating it is the caller's responsibility (ADR-0017).
//
// New takes a *sql.DB and does not register a database driver: the caller
// imports one and opens the *sql.DB. The package's own test suites run against
// github.com/lib/pq and github.com/jackc/pgx/v5/stdlib. When a statement is
// cancelled mid-flight, the error matches the context error with errors.Is on
// both drivers; lib/pq's error also carries SQLSTATE 57014, while pgx v5 returns
// its own error without a SQLSTATE.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/aetomala/worklease/backend"
)

const (
	queryAcquire = `
INSERT INTO worklease_leases (work_id, holder_id, fencing_token, expires_at, checkpoint, exit_mode, prev_exit_mode, prev_holder_id)
VALUES ($1, $2, nextval('worklease_fencing_seq'), NOW() + $3, NULL, NULL, 'none', NULL)
ON CONFLICT (work_id) DO UPDATE
SET holder_id      = EXCLUDED.holder_id,
    fencing_token  = nextval('worklease_fencing_seq'),
    expires_at     = EXCLUDED.expires_at,
    checkpoint     = worklease_leases.checkpoint,
    prev_exit_mode = COALESCE(worklease_leases.exit_mode, 'expired'),
    prev_holder_id = worklease_leases.holder_id,
    exit_mode      = NULL,
    acquired_at    = NOW(),
    updated_at     = NOW()
WHERE worklease_leases.expires_at < NOW()
RETURNING fencing_token, expires_at`

	// The queryCheckpointRead query returns the row's version, xmin: the ID of the
	// transaction that last wrote the row. Every statement of this backend runs in
	// a transaction of its own, so every write to the lease changes the version.
	queryCheckpointRead = `
SELECT xmin::text, exit_mode IS NOT NULL
FROM worklease_leases
WHERE work_id       = $1
  AND holder_id     = $2
  AND fencing_token = $3`

	queryCheckpoint = `
UPDATE worklease_leases
SET checkpoint = $1,
    expires_at = NOW() + $2,
    updated_at = NOW()
WHERE work_id       = $3
  AND holder_id     = $4
  AND fencing_token = $5
  AND exit_mode IS NULL
  AND xmin::text    = $6`

	queryRenew = `
UPDATE worklease_leases
SET expires_at  = NOW() + $1,
    updated_at  = NOW()
WHERE work_id       = $2
  AND holder_id     = $3
  AND fencing_token = $4
  AND expires_at    > NOW()`

	queryRenewCheck = `
SELECT expires_at
FROM worklease_leases
WHERE work_id       = $1
  AND holder_id     = $2
  AND fencing_token = $3`

	queryRelease = `
UPDATE worklease_leases
SET exit_mode  = $4,
    expires_at = NOW() - INTERVAL '1 millisecond',
    updated_at = NOW()
WHERE work_id       = $1
  AND holder_id     = $2
  AND fencing_token = $3
  AND expires_at    > NOW()`

	// The queryHolderCheck query classifies a zero-row Release: no row means
	// fenced; a row means the holder declared an exit or the lease expired.
	queryHolderCheck = `
SELECT 1
FROM worklease_leases
WHERE work_id       = $1
  AND holder_id     = $2
  AND fencing_token = $3`

	queryReadCheckpoint = `
SELECT fencing_token, checkpoint, prev_exit_mode, prev_holder_id
FROM worklease_leases
WHERE work_id = $1`

	queryForget = `
DELETE FROM worklease_leases
WHERE work_id       = $1
  AND holder_id     = $2
  AND fencing_token = $3`

	queryVacuumSweep = `
DELETE FROM worklease_leases
WHERE updated_at < NOW() - $1::interval
  AND expires_at < NOW()
  AND (exit_mode = 'retired' OR ($2 AND exit_mode IS NULL))`
)

// The formatInterval function formats d as a PostgreSQL interval of whole
// microseconds, rounded up, so a stored expiry is never earlier than the
// duration requested. PostgreSQL intervals resolve to the microsecond.
func formatInterval(d time.Duration) string {
	us := d / time.Microsecond
	if d%time.Microsecond > 0 {
		us++
	}
	return fmt.Sprintf("%d microseconds", us)
}

// The withCtxErr function returns err unchanged while ctx is live. Once ctx is
// done, it returns an error that wraps both err and ctx.Err(), so callers can
// match the context error with errors.Is and still inspect the driver error
// with errors.As.
func withCtxErr(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w (%w)", err, ctxErr)
	}
	return err
}

// postgresBackend implements the Backend interface using PostgreSQL.
type postgresBackend struct {
	db *sql.DB
}

// New returns a PostgreSQL-backed Backend. Does not take ownership of db — caller
// is responsible for db.Close(). Returns an error if db is nil.
func New(db *sql.DB) (backend.Backend, error) {
	// ===== STEP 1: Validate Required Fields =====
	if db == nil {
		return nil, errors.New("postgres: db is required")
	}

	// ===== STEP 2: Initialize and Return =====
	return &postgresBackend{db: db}, nil
}

// Acquire attempts to acquire a lease for the given work. Returns ErrLeaseHeld
// if the lease for this workID is held and has not expired. Returns a LeaseRecord with the newly
// acquired lease details on success.
func (p *postgresBackend) Acquire(ctx context.Context, workID, holderID string, ttl time.Duration) (backend.LeaseRecord, error) {
	// ===== STEP 1: Execute INSERT/UPDATE with RETURNING =====
	ttlStr := formatInterval(ttl)
	var fencingToken uint64
	var expiresAt time.Time
	err := p.db.QueryRowContext(ctx, queryAcquire, workID, holderID, ttlStr).Scan(&fencingToken, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		// No row returned — the lease is held by another, unexpired holder.
		return backend.LeaseRecord{}, backend.ErrLeaseHeld
	}
	if err != nil {
		return backend.LeaseRecord{}, fmt.Errorf("postgres: Acquire: exec failed: %w", withCtxErr(ctx, err))
	}

	// ===== STEP 2: Return LeaseRecord =====
	return backend.LeaseRecord{
		WorkID:       workID,
		HolderID:     holderID,
		FencingToken: fencingToken,
		ExpiresAt:    expiresAt,
	}, nil
}

// Checkpoint persists state and extends the lease. Returns ErrFenced if the
// record no longer matches the stored lease, and ErrLeaseExpired if
// the holder has already declared an exit with Release. A lease that lapsed
// with no declared exit and no successor is revived, because Checkpoint does
// not look at the expiry. The write names the row version that Checkpoint read.
// If another call wrote to the lease since that read, Checkpoint reads and
// decides again. A write that arrives after the call has returned therefore
// takes effect only if nothing was written since (ADR-0022).
func (p *postgresBackend) Checkpoint(ctx context.Context, record backend.LeaseRecord, state []byte, ttl time.Duration) error {
	ttlStr := formatInterval(ttl)
	// A nil or empty state is stored as NULL (ADR-0019 D-26). Pass an untyped nil: lib/pq
	// sends a nil []byte as an empty bytea, while pgx sends NULL.
	var stateArg any
	if len(state) > 0 {
		stateArg = state
	}

	refused := "" // Version that the previous update named; empty before the first
	for {
		// ===== STEP 1: Read the Row Version =====
		var (
			version string
			exited  bool
		)
		err := p.db.QueryRowContext(ctx, queryCheckpointRead, record.WorkID, record.HolderID, record.FencingToken).Scan(&version, &exited)
		if errors.Is(err, sql.ErrNoRows) {
			return backend.ErrFenced
		}
		if err != nil {
			return fmt.Errorf("postgres: Checkpoint: %w", withCtxErr(ctx, err))
		}
		if exited {
			return backend.ErrLeaseExpired
		}
		if version == refused {
			return errors.New("postgres: Checkpoint: the update changed no row, but the lease did not change: a trigger or a row security policy skipped the update, or the read came from a replica")
		}

		// ===== STEP 2: Write State and Extend the Lease =====
		result, err := p.db.ExecContext(ctx, queryCheckpoint, stateArg, ttlStr, record.WorkID, record.HolderID, record.FencingToken, version)
		if err != nil {
			return fmt.Errorf("postgres: Checkpoint: %w", withCtxErr(ctx, err))
		}

		// ===== STEP 3: Check Rows Affected =====
		n, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("postgres: Checkpoint: %w", withCtxErr(ctx, err))
		}
		if n > 0 {
			return nil
		}
		refused = version
	}
}

// Renew extends the lease expiration time. Returns ErrFenced if the record's
// holder ID or fencing token no longer matches the stored lease. Returns ErrLeaseExpired if
// the lease has already expired.
func (p *postgresBackend) Renew(ctx context.Context, record backend.LeaseRecord, ttl time.Duration) error {
	// ===== STEP 1: Execute UPDATE =====
	ttlStr := formatInterval(ttl)
	result, err := p.db.ExecContext(ctx, queryRenew, ttlStr, record.WorkID, record.HolderID, record.FencingToken)
	if err != nil {
		return fmt.Errorf("postgres: Renew: %w", withCtxErr(ctx, err))
	}

	// ===== STEP 2: Check Rows Affected =====
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: Renew: %w", withCtxErr(ctx, err))
	}
	if n == 0 {
		// ===== STEP 3: Distinguish Fenced vs Expired =====
		var expiresAt time.Time
		err := p.db.QueryRowContext(ctx, queryRenewCheck, record.WorkID, record.HolderID, record.FencingToken).Scan(&expiresAt)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return backend.ErrFenced
			}
			return fmt.Errorf("postgres: Renew: %w", withCtxErr(ctx, err))
		}
		return backend.ErrLeaseExpired
	}

	return nil
}

// Release records mode as the holder's declared exit and expires the lease
// immediately. Returns ErrInvalidExitMode for an undeclarable mode, ErrFenced
// if the record no longer matches the stored lease, and ErrLeaseExpired if it
// matches but has expired.
func (p *postgresBackend) Release(ctx context.Context, record backend.LeaseRecord, mode backend.ExitMode) error {
	// ===== STEP 1: Validate Mode =====
	if mode != backend.ExitFinished && mode != backend.ExitAbandoned && mode != backend.ExitRetired {
		return backend.ErrInvalidExitMode
	}

	// ===== STEP 2: Record Exit and Expire Immediately =====
	result, err := p.db.ExecContext(ctx, queryRelease, record.WorkID, record.HolderID, record.FencingToken, mode.String())
	if err != nil {
		return fmt.Errorf("postgres: Release: %w", withCtxErr(ctx, err))
	}

	// ===== STEP 3: Check Rows Affected =====
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: Release: %w", withCtxErr(ctx, err))
	}
	if n > 0 {
		return nil
	}

	// ===== STEP 4: Classify Zero Rows — Fenced or Expired =====
	var one int
	err = p.db.QueryRowContext(ctx, queryHolderCheck, record.WorkID, record.HolderID, record.FencingToken).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return backend.ErrFenced
	}
	if err != nil {
		return fmt.Errorf("postgres: Release: %w", withCtxErr(ctx, err))
	}

	return backend.ErrLeaseExpired
}

// ReadCheckpoint returns the checkpoint state and the immediately previous
// holder's exit. Returns ErrFenced if no row exists for record.WorkID or if
// record.FencingToken does not match the stored lease.
func (p *postgresBackend) ReadCheckpoint(ctx context.Context, record backend.LeaseRecord) (backend.Checkpoint, error) {
	// ===== STEP 1: Read the Row =====
	var (
		storedToken  uint64
		state        []byte
		prevExitText string
		prevHolderID sql.NullString
	)
	err := p.db.QueryRowContext(ctx, queryReadCheckpoint, record.WorkID).Scan(&storedToken, &state, &prevExitText, &prevHolderID)
	if errors.Is(err, sql.ErrNoRows) {
		return backend.Checkpoint{}, backend.ErrFenced
	}
	if err != nil {
		return backend.Checkpoint{}, fmt.Errorf("postgres: ReadCheckpoint: %w", withCtxErr(ctx, err))
	}

	// ===== STEP 2: Fence on Token =====
	if storedToken != record.FencingToken {
		return backend.Checkpoint{}, backend.ErrFenced
	}

	// ===== STEP 3: Return Checkpoint =====
	// An empty stored value reads back as nil (ADR-0019 D-26), so rows written before
	// this normalization, and rows written by any driver, agree.
	if len(state) == 0 {
		state = nil
	}
	return backend.Checkpoint{
		State:        state,
		PrevExit:     exitModeFromSQL(prevExitText),
		PrevHolderID: prevHolderID.String,
	}, nil
}

// exitModeFromSQL maps a stored prev_exit_mode value to an ExitMode. Unknown
// values map to ExitExpired, the conservative interpretation.
func exitModeFromSQL(s string) backend.ExitMode {
	switch s {
	case backend.ExitNone.String():
		return backend.ExitNone
	case backend.ExitFinished.String():
		return backend.ExitFinished
	case backend.ExitAbandoned.String():
		return backend.ExitAbandoned
	case backend.ExitRetired.String():
		return backend.ExitRetired
	default:
		return backend.ExitExpired
	}
}

// Forget permanently deletes the row identified by record. Returns ErrFenced
// if record.HolderID or record.FencingToken no longer matches the stored
// lease, or if no row exists for record.WorkID.
func (p *postgresBackend) Forget(ctx context.Context, record backend.LeaseRecord) error {
	result, err := p.db.ExecContext(ctx, queryForget, record.WorkID, record.HolderID, record.FencingToken)
	if err != nil {
		return fmt.Errorf("postgres: Forget: %w", withCtxErr(ctx, err))
	}

	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: Forget: %w", withCtxErr(ctx, err))
	}
	if n == 0 {
		return backend.ErrFenced
	}

	return nil
}

// Sweep deletes rows older than opts.Retention that are not currently held,
// returning the number of rows deleted. Does not validate opts.Retention —
// callers use worklease.Vacuum.Sweep, which validates before calling this.
func (p *postgresBackend) Sweep(ctx context.Context, opts backend.SweepOptions) (int64, error) {
	retentionStr := fmt.Sprintf("%.6f seconds", opts.Retention.Seconds())
	result, err := p.db.ExecContext(ctx, queryVacuumSweep, retentionStr, opts.IncludeExpired)
	if err != nil {
		return 0, fmt.Errorf("postgres: Sweep: %w", withCtxErr(ctx, err))
	}

	n, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("postgres: Sweep: %w", withCtxErr(ctx, err))
	}

	return n, nil
}
