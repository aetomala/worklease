package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
)

var errConflict = errors.New("concurrent modification — retry")

const (
	minLeaseTTL = 2 // etcd minimum effective TTL in seconds (probe B-1)

	exitTextNone      = "none"
	exitTextFinished  = "finished"
	exitTextAbandoned = "abandoned"
	exitTextRetired   = "retired"
	exitTextExpired   = "expired"
)

// recordJSON is the JSON value stored in record/<workID>.
type recordJSON struct {
	State        []byte    `json:"state"`
	ExitMode     string    `json:"exitMode"`
	PrevExit     string    `json:"prevExit"`
	PrevHolderID string    `json:"prevHolderID"`
	UpdatedAt    time.Time `json:"updatedAt"`
}

// Option configures the etcd backend.
type Option func(*config)

type config struct {
	prefix string
}

// WithPrefix sets the key namespace prefix. Default: "worklease/".
func WithPrefix(prefix string) Option {
	return func(cfg *config) {
		cfg.prefix = prefix
	}
}

// etcdBackend implements backend.Backend over an etcd v3 cluster.
type etcdBackend struct {
	client *clientv3.Client
	prefix string

	mu       sync.Mutex
	leaseIDs map[string]clientv3.LeaseID
}

// New returns a Backend backed by etcd. The caller owns the client lifecycle.
func New(client *clientv3.Client, opts ...Option) (backend.Backend, error) {
	if client == nil {
		return nil, errors.New("etcd: client is required")
	}
	cfg := config{prefix: "worklease/"}
	for _, o := range opts {
		o(&cfg)
	}
	return &etcdBackend{
		client:   client,
		prefix:   cfg.prefix,
		leaseIDs: make(map[string]clientv3.LeaseID),
	}, nil
}

// ===== Key Helpers =====

func (eb *etcdBackend) fenceKey(workID string) string  { return eb.prefix + "fence/" + workID }
func (eb *etcdBackend) recordKey(workID string) string { return eb.prefix + "record/" + workID }
func (eb *etcdBackend) liveKey(workID string) string   { return eb.prefix + "live/" + workID }

// ===== TTL Helpers =====

func clampTTL(ttl time.Duration) int64 {
	secs := int64(math.Ceil(ttl.Seconds()))
	if secs < minLeaseTTL {
		return minLeaseTTL
	}
	return secs
}

// ===== ExitMode Helpers =====

// Known spike limitation: exitModeToString delegates to ExitMode.String() from
// the backend package, while exitModeFromString matches against this package's
// own constants. The two sets are decoupled — a change to backend's unexported
// exit mode strings would silently break the round-trip. Production fix: export
// a ParseExitMode function or the string constants from the backend package.
func exitModeToString(m backend.ExitMode) string { return m.String() }

func exitModeFromString(s string) backend.ExitMode {
	switch s {
	case exitTextNone, "":
		return backend.ExitNone
	case exitTextFinished:
		return backend.ExitFinished
	case exitTextAbandoned:
		return backend.ExitAbandoned
	case exitTextRetired:
		return backend.ExitRetired
	case exitTextExpired:
		return backend.ExitExpired
	default:
		return backend.ExitExpired
	}
}

// ===== Lease ID Tracking =====

func (eb *etcdBackend) setLeaseID(workID string, id clientv3.LeaseID) {
	eb.mu.Lock()
	eb.leaseIDs[workID] = id
	eb.mu.Unlock()
}

func (eb *etcdBackend) getLeaseID(workID string) (clientv3.LeaseID, bool) {
	eb.mu.Lock()
	id, ok := eb.leaseIDs[workID]
	eb.mu.Unlock()
	return id, ok
}

func (eb *etcdBackend) deleteLeaseID(workID string) {
	eb.mu.Lock()
	delete(eb.leaseIDs, workID)
	eb.mu.Unlock()
}

// ===== Error Helpers =====

func wrapCtx(op string, err error, ctx context.Context) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("etcd: %s: %w", op, ctxErr)
	}
	return fmt.Errorf("etcd: %s: %w", op, err)
}

// ===== Backend Methods =====

func (eb *etcdBackend) Acquire(ctx context.Context, workID, holderID string, ttl time.Duration) (backend.LeaseRecord, error) {
	// ===== Check Context =====
	if err := ctx.Err(); err != nil {
		return backend.LeaseRecord{}, fmt.Errorf("etcd: Acquire: %w", err)
	}

	fenceKey := eb.fenceKey(workID)
	recordKey := eb.recordKey(workID)
	liveKey := eb.liveKey(workID)

	// ===== STEP 1: Read Existing Fence and Record =====
	readResp, err := eb.client.Txn(ctx).
		Then(
			clientv3.OpGet(fenceKey),
			clientv3.OpGet(recordKey),
		).Commit()
	if err != nil {
		return backend.LeaseRecord{}, wrapCtx("Acquire", err, ctx)
	}

	fenceKvs := readResp.Responses[0].GetResponseRange().Kvs
	recordKvs := readResp.Responses[1].GetResponseRange().Kvs

	var prevState []byte
	var prevExit backend.ExitMode
	var prevHolderID string

	if len(fenceKvs) > 0 {
		prevHolderID = string(fenceKvs[0].Value)
	}
	if len(recordKvs) > 0 {
		var rv recordJSON
		if err := json.Unmarshal(recordKvs[0].Value, &rv); err != nil {
			return backend.LeaseRecord{}, fmt.Errorf("etcd: Acquire: unmarshal record: %w", err)
		}
		prevState = rv.State
		prevExit = exitModeFromString(rv.ExitMode)
	}
	if prevHolderID != "" && prevExit == backend.ExitNone {
		prevExit = backend.ExitExpired
	}

	// ===== STEP 2: Grant etcd Lease =====
	grant, err := eb.client.Grant(ctx, clampTTL(ttl))
	if err != nil {
		return backend.LeaseRecord{}, wrapCtx("Acquire", err, ctx)
	}

	// ===== STEP 3: Build New Record =====
	newRec := recordJSON{
		State:        prevState,
		ExitMode:     exitTextNone,
		PrevExit:     exitModeToString(prevExit),
		PrevHolderID: prevHolderID,
		UpdatedAt:    time.Now(),
	}
	recBytes, err := json.Marshal(newRec)
	if err != nil {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		return backend.LeaseRecord{}, fmt.Errorf("etcd: Acquire: marshal record: %w", err)
	}

	// ===== STEP 4: CAS — live key absent and fence unchanged since read =====
	casConditions := []clientv3.Cmp{
		clientv3.Compare(clientv3.CreateRevision(liveKey), "=", 0),
	}
	if len(fenceKvs) > 0 {
		casConditions = append(casConditions,
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", fenceKvs[0].ModRevision))
	} else {
		casConditions = append(casConditions,
			clientv3.Compare(clientv3.CreateRevision(fenceKey), "=", 0))
	}

	txnResp, err := eb.client.Txn(ctx).
		If(casConditions...).
		Then(
			clientv3.OpPut(fenceKey, holderID),
			clientv3.OpPut(liveKey, holderID, clientv3.WithLease(grant.ID)),
			clientv3.OpPut(recordKey, string(recBytes)),
		).
		Else(clientv3.OpGet(liveKey)).
		Commit()
	if err != nil {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		return backend.LeaseRecord{}, wrapCtx("Acquire", err, ctx)
	}

	if !txnResp.Succeeded {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		liveKvs := txnResp.Responses[0].GetResponseRange().Kvs
		if len(liveKvs) > 0 {
			return backend.LeaseRecord{}, backend.ErrLeaseHeld
		}
		return backend.LeaseRecord{}, fmt.Errorf("etcd: Acquire: %w", errConflict)
	}

	// ===== STEP 5: Store Lease ID =====
	eb.setLeaseID(workID, grant.ID)

	// ===== STEP 6: Expire Immediately for Non-Positive TTL =====
	if ttl <= 0 {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
	}

	token := uint64(txnResp.Header.Revision)
	return backend.LeaseRecord{
		WorkID:       workID,
		HolderID:     holderID,
		FencingToken: token,
		ExpiresAt:    time.Now().Add(ttl),
	}, nil
}

func (eb *etcdBackend) Checkpoint(ctx context.Context, record backend.LeaseRecord, state []byte, ttl time.Duration) error {
	// ===== Check Context =====
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("etcd: Checkpoint: %w", err)
	}

	fenceKey := eb.fenceKey(record.WorkID)
	recordKey := eb.recordKey(record.WorkID)
	liveKey := eb.liveKey(record.WorkID)

	// ===== STEP 1: Read Record and Verify Fence =====
	readResp, err := eb.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", int64(record.FencingToken)),
			clientv3.Compare(clientv3.Value(fenceKey), "=", record.HolderID),
		).
		Then(clientv3.OpGet(recordKey)).
		Else(clientv3.OpGet(fenceKey)).
		Commit()
	if err != nil {
		return wrapCtx("Checkpoint", err, ctx)
	}

	if !readResp.Succeeded {
		return backend.ErrFenced
	}

	// ===== STEP 2: Check Declared Exit =====
	var existing recordJSON
	var hasPrev bool
	recordKvs := readResp.Responses[0].GetResponseRange().Kvs
	if len(recordKvs) > 0 {
		hasPrev = true
		if err := json.Unmarshal(recordKvs[0].Value, &existing); err != nil {
			return fmt.Errorf("etcd: Checkpoint: unmarshal record: %w", err)
		}
		if existing.ExitMode != exitTextNone && existing.ExitMode != "" {
			return backend.ErrLeaseExpired
		}
	}

	// ===== STEP 3: Grant New Lease =====
	grant, err := eb.client.Grant(ctx, clampTTL(ttl))
	if err != nil {
		return wrapCtx("Checkpoint", err, ctx)
	}

	// ===== STEP 4: Build Updated Record =====
	var prevExit, prevHolderID string
	if hasPrev {
		prevExit = existing.PrevExit
		prevHolderID = existing.PrevHolderID
	}

	var storedState []byte
	if len(state) > 0 {
		storedState = make([]byte, len(state))
		copy(storedState, state)
	}

	newRec := recordJSON{
		State:        storedState,
		ExitMode:     exitTextNone,
		PrevExit:     prevExit,
		PrevHolderID: prevHolderID,
		UpdatedAt:    time.Now(),
	}
	recBytes, err := json.Marshal(newRec)
	if err != nil {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		return fmt.Errorf("etcd: Checkpoint: marshal record: %w", err)
	}

	// ===== STEP 5: CAS Write — Fence Must Still Match =====
	// Known spike limitation: if Release commits between STEP 1 and this CAS,
	// this write recreates the live key and clears the exit mode, undoing the
	// Release. The library serializes Checkpoint and Release per work ID, so
	// this race does not occur in documented usage. Production fix: add record
	// ModRevision to both Checkpoint and Release CAS conditions.
	writeResp, err := eb.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", int64(record.FencingToken)),
			clientv3.Compare(clientv3.Value(fenceKey), "=", record.HolderID),
		).
		Then(
			clientv3.OpPut(recordKey, string(recBytes)),
			clientv3.OpPut(liveKey, record.HolderID, clientv3.WithLease(grant.ID)),
		).
		Commit()
	if err != nil {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		return wrapCtx("Checkpoint", err, ctx)
	}

	if !writeResp.Succeeded {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		return backend.ErrFenced
	}

	// ===== STEP 6: Swap Lease — Revoke Old, Store New =====
	oldID, hadOld := eb.getLeaseID(record.WorkID)
	eb.setLeaseID(record.WorkID, grant.ID)
	if hadOld {
		eb.client.Revoke(ctx, oldID) //nolint:errcheck
	}

	// ===== STEP 7: Expire Immediately for Non-Positive TTL =====
	if ttl <= 0 {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
	}

	return nil
}

func (eb *etcdBackend) Renew(ctx context.Context, record backend.LeaseRecord, ttl time.Duration) error {
	// ===== Check Context =====
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("etcd: Renew: %w", err)
	}

	fenceKey := eb.fenceKey(record.WorkID)
	liveKey := eb.liveKey(record.WorkID)

	// ===== STEP 1: Verify Fence and Check Live Key =====
	resp, err := eb.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", int64(record.FencingToken)),
			clientv3.Compare(clientv3.Value(fenceKey), "=", record.HolderID),
		).
		Then(clientv3.OpGet(liveKey)).
		Else(clientv3.OpGet(fenceKey)).
		Commit()
	if err != nil {
		return wrapCtx("Renew", err, ctx)
	}

	if !resp.Succeeded {
		return backend.ErrFenced
	}

	liveKvs := resp.Responses[0].GetResponseRange().Kvs
	if len(liveKvs) == 0 {
		return backend.ErrLeaseExpired
	}

	// ===== STEP 2: Grant New Lease with Requested TTL =====
	grant, err := eb.client.Grant(ctx, clampTTL(ttl))
	if err != nil {
		return wrapCtx("Renew", err, ctx)
	}

	// ===== STEP 3: CAS — Reattach Live Key to New Lease =====
	// Known spike limitation: if the live key's etcd lease expires between
	// STEP 1 and this CAS, the live key is deleted, but the CAS passes
	// (fence unchanged) and recreates it — reviving a briefly-expired lease.
	// The race is benign: the holder demonstrated liveness by calling Renew,
	// and concurrent Acquire is protected by the fence CAS. Production fix:
	// add CreateRevision(liveKey) != 0 to the CAS conditions and use
	// determineFenceError on failure.
	writeResp, err := eb.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", int64(record.FencingToken)),
			clientv3.Compare(clientv3.Value(fenceKey), "=", record.HolderID),
		).
		Then(
			clientv3.OpPut(liveKey, record.HolderID, clientv3.WithLease(grant.ID)),
		).
		Commit()
	if err != nil {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		return wrapCtx("Renew", err, ctx)
	}

	if !writeResp.Succeeded {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
		return backend.ErrFenced
	}

	// ===== STEP 4: Swap Lease — Revoke Old, Store New =====
	oldID, hadOld := eb.getLeaseID(record.WorkID)
	eb.setLeaseID(record.WorkID, grant.ID)
	if hadOld {
		eb.client.Revoke(ctx, oldID) //nolint:errcheck
	}

	// ===== STEP 5: Expire Immediately for Non-Positive TTL =====
	if ttl <= 0 {
		eb.client.Revoke(ctx, grant.ID) //nolint:errcheck
	}

	return nil
}

func (eb *etcdBackend) Release(ctx context.Context, record backend.LeaseRecord, mode backend.ExitMode) error {
	// ===== Validate Mode =====
	if mode != backend.ExitFinished && mode != backend.ExitAbandoned && mode != backend.ExitRetired {
		return backend.ErrInvalidExitMode
	}

	// ===== Check Context =====
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("etcd: Release: %w", err)
	}

	fenceKey := eb.fenceKey(record.WorkID)
	recordKey := eb.recordKey(record.WorkID)
	liveKey := eb.liveKey(record.WorkID)

	// ===== STEP 1: Read Record for Prev Info =====
	// Known spike limitation: a concurrent Checkpoint between this Get and the
	// CAS in STEP 3 can write newer state that Release then overwrites. The
	// library serializes Checkpoint and Release per work ID, so this race does
	// not occur in documented usage. Production fix: add record ModRevision to
	// the CAS or split the record into separate keys.
	getResp, err := eb.client.Get(ctx, recordKey)
	if err != nil {
		return wrapCtx("Release", err, ctx)
	}

	var existing recordJSON
	if len(getResp.Kvs) > 0 {
		if err := json.Unmarshal(getResp.Kvs[0].Value, &existing); err != nil {
			return fmt.Errorf("etcd: Release: unmarshal record: %w", err)
		}
	}

	// ===== STEP 2: Build Updated Record =====
	newRec := recordJSON{
		State:        existing.State,
		ExitMode:     exitModeToString(mode),
		PrevExit:     existing.PrevExit,
		PrevHolderID: existing.PrevHolderID,
		UpdatedAt:    time.Now(),
	}
	recBytes, err := json.Marshal(newRec)
	if err != nil {
		return fmt.Errorf("etcd: Release: marshal record: %w", err)
	}

	// ===== STEP 3: CAS — Fence + Live Must Exist =====
	resp, err := eb.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", int64(record.FencingToken)),
			clientv3.Compare(clientv3.Value(fenceKey), "=", record.HolderID),
			clientv3.Compare(clientv3.CreateRevision(liveKey), "!=", 0),
		).
		Then(
			clientv3.OpPut(recordKey, string(recBytes)),
			clientv3.OpDelete(liveKey),
		).
		Else(
			clientv3.OpGet(fenceKey),
			clientv3.OpGet(liveKey),
		).
		Commit()
	if err != nil {
		return wrapCtx("Release", err, ctx)
	}

	if !resp.Succeeded {
		return eb.determineFenceError(resp, record.HolderID, record.FencingToken, true)
	}

	// ===== STEP 4: Revoke Lease =====
	if leaseID, ok := eb.getLeaseID(record.WorkID); ok {
		eb.deleteLeaseID(record.WorkID)
		eb.client.Revoke(ctx, leaseID) //nolint:errcheck
	}

	return nil
}

func (eb *etcdBackend) ReadCheckpoint(ctx context.Context, record backend.LeaseRecord) (backend.Checkpoint, error) {
	// ===== Check Context =====
	if err := ctx.Err(); err != nil {
		return backend.Checkpoint{}, fmt.Errorf("etcd: ReadCheckpoint: %w", err)
	}

	fenceKey := eb.fenceKey(record.WorkID)
	recordKey := eb.recordKey(record.WorkID)

	// ===== STEP 1: Verify Fence Token =====
	resp, err := eb.client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(fenceKey), "=", int64(record.FencingToken))).
		Then(clientv3.OpGet(recordKey)).
		Commit()
	if err != nil {
		return backend.Checkpoint{}, wrapCtx("ReadCheckpoint", err, ctx)
	}

	if !resp.Succeeded {
		return backend.Checkpoint{}, backend.ErrFenced
	}

	// ===== STEP 2: Parse Record =====
	recordKvs := resp.Responses[0].GetResponseRange().Kvs
	if len(recordKvs) == 0 {
		return backend.Checkpoint{PrevExit: backend.ExitNone}, nil
	}

	var rv recordJSON
	if err := json.Unmarshal(recordKvs[0].Value, &rv); err != nil {
		return backend.Checkpoint{}, fmt.Errorf("etcd: ReadCheckpoint: unmarshal record: %w", err)
	}

	// ===== STEP 3: Normalize State =====
	var outState []byte
	if len(rv.State) > 0 {
		outState = make([]byte, len(rv.State))
		copy(outState, rv.State)
	}

	return backend.Checkpoint{
		State:        outState,
		PrevExit:     exitModeFromString(rv.PrevExit),
		PrevHolderID: rv.PrevHolderID,
	}, nil
}

func (eb *etcdBackend) Forget(ctx context.Context, record backend.LeaseRecord) error {
	// ===== Check Context =====
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("etcd: Forget: %w", err)
	}

	fenceKey := eb.fenceKey(record.WorkID)
	recordKey := eb.recordKey(record.WorkID)
	liveKey := eb.liveKey(record.WorkID)

	// ===== STEP 1: CAS Delete All Keys =====
	resp, err := eb.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", int64(record.FencingToken)),
			clientv3.Compare(clientv3.Value(fenceKey), "=", record.HolderID),
		).
		Then(
			clientv3.OpDelete(fenceKey),
			clientv3.OpDelete(recordKey),
			clientv3.OpDelete(liveKey),
		).
		Commit()
	if err != nil {
		return wrapCtx("Forget", err, ctx)
	}

	if !resp.Succeeded {
		return backend.ErrFenced
	}

	// ===== STEP 2: Revoke Lease =====
	if leaseID, ok := eb.getLeaseID(record.WorkID); ok {
		eb.deleteLeaseID(record.WorkID)
		eb.client.Revoke(ctx, leaseID) //nolint:errcheck
	}

	return nil
}

func (eb *etcdBackend) Sweep(ctx context.Context, opts backend.SweepOptions) (int64, error) {
	// ===== Check Context =====
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("etcd: Sweep: %w", err)
	}

	fencePrefix := eb.prefix + "fence/"

	// ===== STEP 1: Scan All Fence Keys =====
	fenceResp, err := eb.client.Get(ctx, fencePrefix, clientv3.WithPrefix())
	if err != nil {
		return 0, wrapCtx("Sweep", err, ctx)
	}

	now := time.Now()
	var deleted int64

	// ===== STEP 2: Evaluate Each Work ID =====
	for _, fenceKv := range fenceResp.Kvs {
		workID := string(fenceKv.Key)[len(fencePrefix):]
		recordKey := eb.recordKey(workID)
		liveKey := eb.liveKey(workID)

		// Read record and live key.
		readResp, err := eb.client.Txn(ctx).
			Then(
				clientv3.OpGet(recordKey),
				clientv3.OpGet(liveKey),
			).Commit()
		if err != nil {
			return deleted, wrapCtx("Sweep", err, ctx)
		}

		recordKvs := readResp.Responses[0].GetResponseRange().Kvs
		liveKvs := readResp.Responses[1].GetResponseRange().Kvs

		// Currently held — skip.
		if len(liveKvs) > 0 {
			continue
		}

		if len(recordKvs) == 0 {
			continue
		}

		var rv recordJSON
		if err := json.Unmarshal(recordKvs[0].Value, &rv); err != nil {
			continue
		}

		// Retention check — strictly older than retention.
		if now.Sub(rv.UpdatedAt) <= opts.Retention {
			continue
		}

		// Exit mode check.
		em := exitModeFromString(rv.ExitMode)
		if em != backend.ExitRetired && !(opts.IncludeExpired && em == backend.ExitNone) {
			continue
		}

		// ===== STEP 3: CAS Delete — Fence Unchanged and Live Still Absent =====
		delResp, err := eb.client.Txn(ctx).
			If(
				clientv3.Compare(clientv3.ModRevision(string(fenceKv.Key)), "=", fenceKv.ModRevision),
				clientv3.Compare(clientv3.CreateRevision(liveKey), "=", 0),
			).
			Then(
				clientv3.OpDelete(string(fenceKv.Key)),
				clientv3.OpDelete(recordKey),
				clientv3.OpDelete(liveKey),
			).Commit()
		if err != nil {
			return deleted, wrapCtx("Sweep", err, ctx)
		}
		if !delResp.Succeeded {
			continue
		}

		if leaseID, ok := eb.getLeaseID(workID); ok {
			eb.deleteLeaseID(workID)
			eb.client.Revoke(ctx, leaseID) //nolint:errcheck
		}

		deleted++
	}

	return deleted, nil
}

// determineFenceError examines the Else results of a failed txn to return
// the correct sentinel error.
func (eb *etcdBackend) determineFenceError(resp *clientv3.TxnResponse, holderID string, token uint64, checkLive bool) error {
	fenceKvs := resp.Responses[0].GetResponseRange().Kvs
	if len(fenceKvs) == 0 {
		return backend.ErrFenced
	}
	kv := fenceKvs[0]
	if kv.ModRevision != int64(token) || string(kv.Value) != holderID {
		return backend.ErrFenced
	}
	if checkLive && len(resp.Responses) > 1 {
		liveKvs := resp.Responses[1].GetResponseRange().Kvs
		if len(liveKvs) == 0 {
			return backend.ErrLeaseExpired
		}
	}
	return backend.ErrFenced
}
