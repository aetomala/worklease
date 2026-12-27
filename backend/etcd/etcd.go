package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
)

const (
	defaultPrefix  = "worklease/"
	cleanupTimeout = time.Second
	sweepPageSize  = 500

	kindFence   = "fence"
	kindLive    = "live"
	kindExit    = "exit"
	kindPrev    = "prev"
	kindState   = "state"
	kindUpdated = "updated"

	msgClientRequired = "etcd: client is required"
	msgPrefixSlash    = "etcd: prefix must end in /"
)

// The previousExit type is the JSON value of a prev key. It is a stored
// format: fields may be added, never renamed or removed.
type previousExit struct {
	Exit     string `json:"exit"`
	HolderID string `json:"holderID"`
}

// Option configures the backend that New returns.
type Option func(*config)

// The config type holds the resolved options of one New call.
type config struct {
	prefix string
}

// WithPrefix sets the prefix of every key the backend writes. The default is
// "worklease/". The prefix must end in "/", or New returns an error. Backends
// that use the same prefix on the same cluster share leases.
func WithPrefix(prefix string) Option {
	return func(cfg *config) {
		cfg.prefix = prefix
	}
}

// The etcdBackend type implements backend.Backend on etcd. It holds no lease
// state of its own, so all methods are safe for concurrent use.
type etcdBackend struct {
	client *clientv3.Client // Owned by the caller; never closed here
	prefix string           // Prefix of every key; ends in "/"
}

// New returns a backend that stores leases in etcd through client. It sends
// nothing to the cluster. The caller owns client: New does not close it, and
// neither does the backend. New returns an error if client is nil or the prefix
// does not end in "/".
func New(client *clientv3.Client, opts ...Option) (backend.Backend, error) {
	// ===== STEP 1: Validate Required Fields =====
	if client == nil {
		return nil, errors.New(msgClientRequired)
	}

	// ===== STEP 2: Apply Options Over Defaults =====
	cfg := config{prefix: defaultPrefix}
	for _, opt := range opts {
		opt(&cfg)
	}

	// ===== STEP 3: Validate Options =====
	if !strings.HasSuffix(cfg.prefix, "/") {
		return nil, errors.New(msgPrefixSlash)
	}

	// ===== STEP 4: Initialize and Return =====
	return &etcdBackend{client: client, prefix: cfg.prefix}, nil
}

// ===== Keys =====

// The workKeys type names the six keys of one work ID.
type workKeys struct {
	fence   string // Holder ID; its mod revision is the fencing token
	live    string // Renewal ID, attached to an etcd lease; exists while the lease is held
	exit    string // Declared exit; exists only after the current holder declared one
	prev    string // Previous holder's exit and ID, as JSON
	state   string // Checkpoint bytes; absent when the state is nil or empty
	updated string // Time of the last write
}

// The key method returns the key of one kind for workID.
func (b *etcdBackend) key(kind, workID string) string {
	return b.prefix + kind + "/" + workID
}

// The keys method returns all keys of workID.
func (b *etcdBackend) keys(workID string) workKeys {
	return workKeys{
		fence:   b.key(kindFence, workID),
		live:    b.key(kindLive, workID),
		exit:    b.key(kindExit, workID),
		prev:    b.key(kindPrev, workID),
		state:   b.key(kindState, workID),
		updated: b.key(kindUpdated, workID),
	}
}

// ===== Transaction Conditions =====

// The exists function returns the condition that key exists.
func exists(key string) clientv3.Cmp {
	return clientv3.Compare(clientv3.CreateRevision(key), "!=", 0)
}

// The absent function returns the condition that key does not exist.
func absent(key string) clientv3.Cmp {
	return clientv3.Compare(clientv3.CreateRevision(key), "=", 0)
}

// The atRevision function returns the condition that key was last written at
// revision. A revision of 0 means that the key does not exist.
func atRevision(key string, revision int64) clientv3.Cmp {
	return clientv3.Compare(clientv3.ModRevision(key), "=", revision)
}

// The ownedBy function returns the conditions that the fence key still carries
// the token and holder ID of record.
func ownedBy(fenceKey string, record backend.LeaseRecord) []clientv3.Cmp {
	return []clientv3.Cmp{
		atRevision(fenceKey, int64(record.FencingToken)),
		clientv3.Compare(clientv3.Value(fenceKey), "=", record.HolderID),
	}
}

// ===== Replies =====

// The keyValue function returns the key that the get at index i of resp found,
// or nil if the key does not exist.
func keyValue(resp *clientv3.TxnResponse, i int) *mvccpb.KeyValue {
	kvs := resp.Responses[i].GetResponseRange().Kvs
	if len(kvs) == 0 {
		return nil
	}
	return kvs[0]
}

// The revisionOf function returns the mod revision of kv, or 0 if kv is nil.
func revisionOf(kv *mvccpb.KeyValue) int64 {
	if kv == nil {
		return 0
	}
	return kv.ModRevision
}

// The lostReason function explains why a condition on record failed. The first
// response in resp must be a get of the fence key. It returns ErrFenced if that
// key is gone or belongs to another acquisition, and ErrLeaseExpired otherwise.
func lostReason(resp *clientv3.TxnResponse, record backend.LeaseRecord) error {
	fence := keyValue(resp, 0)
	if fence == nil || fence.ModRevision != int64(record.FencingToken) || string(fence.Value) != record.HolderID {
		return backend.ErrFenced
	}
	return backend.ErrLeaseExpired
}

// ===== Values =====

// The leaseSeconds function converts ttl to the whole seconds that etcd leases
// use, rounded up and at least 1, so a lease never ends before ttl.
func leaseSeconds(ttl time.Duration) int64 {
	return max(1, int64(math.Ceil(ttl.Seconds())))
}

// The timestamp function returns the current time as the value of an updated key.
func timestamp() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

// The renewalID function returns the value of a live key for the renewal that
// was granted the etcd lease id. It is a stored format.
func renewalID(id clientv3.LeaseID) string {
	return strconv.FormatInt(int64(id), 16)
}

// The parseExit function maps stored exit text to an ExitMode. Unknown text maps
// to ExitExpired, the cautious answer.
func parseExit(text string) backend.ExitMode {
	switch text {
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

// ===== Errors =====

// The wrapErr function adds the operation name to err. Once ctx is done, the
// result also wraps ctx.Err(), so callers can match the context error with
// errors.Is even when the client returned another error.
func wrapErr(ctx context.Context, op string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return fmt.Errorf("etcd: %s: %w: %w", op, ctxErr, err)
	}
	return fmt.Errorf("etcd: %s: %w", op, err)
}

// ===== Lease Cleanup =====

// The revoke method ends an etcd lease that is no longer needed. It runs even
// when ctx has ended, for at most cleanupTimeout. A failure is ignored: the
// lease then ends by itself after its TTL.
func (b *etcdBackend) revoke(ctx context.Context, id clientv3.LeaseID) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	_, _ = b.client.Revoke(cleanupCtx, id)
}

// The revokeDisplaced method revokes the etcd lease that live, the previous
// value of a live key, was attached to. It does nothing if live is nil or
// attached to no lease.
func (b *etcdBackend) revokeDisplaced(ctx context.Context, live *mvccpb.KeyValue) {
	if live == nil {
		return
	}
	if id := clientv3.LeaseID(live.Lease); id != clientv3.NoLease {
		b.revoke(ctx, id)
	}
}

// The revokeDeleted method revokes the etcd lease of a live key that a
// transaction deleted. The first response in resp must be that delete.
func (b *etcdBackend) revokeDeleted(ctx context.Context, resp *clientv3.TxnResponse) {
	for _, live := range resp.Responses[0].GetResponseDeleteRange().PrevKvs {
		b.revokeDisplaced(ctx, live)
	}
}

// ===== Backend Methods =====

// Acquire takes the lease on workID for holderID. Returns ErrLeaseHeld, without
// writing, if the lease is held. If another call changes the work ID between
// the read and the write, Acquire reads and decides again, until its write
// commits, the lease is held, or a request fails. It never writes the
// checkpoint, so a successor reads the last one that was stored. ExpiresAt is
// based on the TTL that the server granted, which can be longer than ttl; for a
// non-positive ttl the lease ends at once and ExpiresAt is not in the future.
func (b *etcdBackend) Acquire(ctx context.Context, workID, holderID string, ttl time.Duration) (backend.LeaseRecord, error) {
	const op = "Acquire"

	// ===== STEP 1: Check Context =====
	if err := ctx.Err(); err != nil {
		return backend.LeaseRecord{}, wrapErr(ctx, op, err)
	}

	k := b.keys(workID)
	leaseID := clientv3.NoLease // Granted once, before the first write
	var expiresAt time.Time

	succeed := func(token int64) (backend.LeaseRecord, error) {
		if ttl <= 0 {
			b.revoke(ctx, leaseID)
		}
		return backend.LeaseRecord{
			WorkID:       workID,
			HolderID:     holderID,
			FencingToken: uint64(token),
			ExpiresAt:    expiresAt,
		}, nil
	}
	// The caller gets no token, so a lease that did commit would only block others.
	fail := func(err error) (backend.LeaseRecord, error) {
		if leaseID != clientv3.NoLease {
			b.revoke(ctx, leaseID)
		}
		return backend.LeaseRecord{}, err
	}

	for {
		// ===== STEP 2: Read the Work ID =====
		read, err := b.client.Txn(ctx).
			If(absent(k.live)).
			Then(clientv3.OpGet(k.fence), clientv3.OpGet(k.exit), clientv3.OpGet(k.updated)).
			Else(clientv3.OpGet(k.live), clientv3.OpGet(k.fence)).
			Commit()
		if err != nil {
			return fail(wrapErr(ctx, op, err))
		}
		if !read.Succeeded {
			// The live key can be this call's own: the client sent the write
			// twice, and the second copy found the first one committed.
			live := keyValue(read, 0)
			if leaseID != clientv3.NoLease && live != nil && clientv3.LeaseID(live.Lease) == leaseID {
				return succeed(revisionOf(keyValue(read, 1)))
			}
			return fail(backend.ErrLeaseHeld)
		}
		fence, exit, updated := keyValue(read, 0), keyValue(read, 1), keyValue(read, 2)

		// ===== STEP 3: Describe the Previous Holder =====
		prev := previousExit{Exit: backend.ExitNone.String()}
		if fence != nil {
			prev = previousExit{Exit: backend.ExitExpired.String(), HolderID: string(fence.Value)}
			if exit != nil {
				prev.Exit = string(exit.Value)
			}
		}
		prevJSON, err := json.Marshal(prev)
		if err != nil {
			return fail(wrapErr(ctx, op, err))
		}

		// ===== STEP 4: Grant the etcd Lease =====
		if leaseID == clientv3.NoLease {
			start := time.Now()
			grant, err := b.client.Grant(ctx, leaseSeconds(ttl))
			if err != nil {
				return fail(wrapErr(ctx, op, err))
			}
			leaseID = grant.ID
			expiresAt = start.Add(time.Duration(grant.TTL) * time.Second)
			if ttl <= 0 {
				expiresAt = start.Add(ttl)
			}
		}

		// ===== STEP 5: Write if Nothing Changed Since the Read =====
		write, err := b.client.Txn(ctx).
			If(atRevision(k.updated, revisionOf(updated))).
			Then(
				clientv3.OpPut(k.fence, holderID),
				clientv3.OpPut(k.live, renewalID(leaseID), clientv3.WithLease(leaseID)),
				clientv3.OpDelete(k.exit),
				clientv3.OpPut(k.prev, string(prevJSON)),
				clientv3.OpPut(k.updated, timestamp()),
			).
			Commit()
		if err != nil {
			return fail(wrapErr(ctx, op, err))
		}
		if write.Succeeded {
			return succeed(write.Header.Revision)
		}
	}
}

// Checkpoint stores state and extends the lease by ttl. Returns ErrFenced if the
// record no longer matches the stored lease, and ErrLeaseExpired, without
// writing, if the holder has declared an exit with Release. A lease that lapsed
// with no declared exit and no successor is revived. If another call changes the
// work ID between the read and the write, Checkpoint reads and decides again. An
// error from the client does not mean that nothing was written: the write can
// still arrive, and it then commits only if nothing else was written since.
func (b *etcdBackend) Checkpoint(ctx context.Context, record backend.LeaseRecord, state []byte, ttl time.Duration) error {
	const op = "Checkpoint"

	// ===== STEP 1: Check Context =====
	if err := ctx.Err(); err != nil {
		return wrapErr(ctx, op, err)
	}

	k := b.keys(record.WorkID)
	conditions := append(ownedBy(k.fence, record), absent(k.exit))
	writeState := clientv3.OpDelete(k.state)
	if len(state) > 0 {
		writeState = clientv3.OpPut(k.state, string(state))
	}

	for {
		// ===== STEP 2: Read the Work ID =====
		// The read comes before the grant because etcd holds a read until a
		// leader is elected, while a grant sent without a leader can wait for
		// the whole request timeout.
		read, err := b.client.Txn(ctx).
			If(conditions...).
			Then(clientv3.OpGet(k.live), clientv3.OpGet(k.updated)).
			Else(clientv3.OpGet(k.fence)).
			Commit()
		if err != nil {
			return wrapErr(ctx, op, err)
		}
		if !read.Succeeded {
			return lostReason(read, record)
		}
		live, updated := keyValue(read, 0), keyValue(read, 1)

		// ===== STEP 3: Grant a New etcd Lease =====
		grant, err := b.client.Grant(ctx, leaseSeconds(ttl))
		if err != nil {
			return wrapErr(ctx, op, err)
		}

		// ===== STEP 4: Write if Nothing Changed Since the Read =====
		// The renewal ID that was read goes back into the live key, so an
		// overlapping Renew does not lose to this write.
		id := renewalID(grant.ID)
		if live != nil {
			id = string(live.Value)
		}
		write, err := b.client.Txn(ctx).
			If(slices.Concat(conditions, []clientv3.Cmp{atRevision(k.updated, revisionOf(updated))})...).
			Then(
				clientv3.OpPut(k.live, id, clientv3.WithLease(grant.ID)),
				clientv3.OpPut(k.updated, timestamp()),
				writeState,
			).
			Else(clientv3.OpGet(k.live)).
			Commit()
		if err != nil {
			// The write may have committed, or still arrive, so the new lease
			// may carry the live key. Revoking it would end a healthy lease; an
			// unused one ends by itself.
			return wrapErr(ctx, op, err)
		}
		if !write.Succeeded {
			// The live key can be attached to this pass's own lease: the write
			// was sent twice, and the second copy found the first one committed.
			if current := keyValue(write, 0); current == nil || clientv3.LeaseID(current.Lease) != grant.ID {
				b.revoke(ctx, grant.ID)
				continue
			}
		}

		// ===== STEP 5: Revoke the Lease the Write Displaced =====
		b.revokeDisplaced(ctx, live)
		if ttl <= 0 {
			b.revoke(ctx, grant.ID)
		}
		return nil
	}
}

// Renew extends the lease by ttl. Returns ErrFenced if the record no longer
// matches the stored lease, and ErrLeaseExpired if the lease has expired or was
// released. If another renewal is written between the read and the write, Renew
// reads and decides again; an overlapping Checkpoint causes that only if it
// revived a lapsed lease. An error from the client does not mean that nothing was
// written: the write can still arrive, and it then commits only if no other
// renewal was written since.
func (b *etcdBackend) Renew(ctx context.Context, record backend.LeaseRecord, ttl time.Duration) error {
	const op = "Renew"

	// ===== STEP 1: Check Context =====
	if err := ctx.Err(); err != nil {
		return wrapErr(ctx, op, err)
	}

	k := b.keys(record.WorkID)
	owned := ownedBy(k.fence, record)

	for {
		// ===== STEP 2: Read the Renewal ID =====
		// The read comes before the grant because etcd holds a read until a
		// leader is elected, while a grant sent without a leader can wait for
		// the whole request timeout.
		read, err := b.client.Txn(ctx).
			If(slices.Concat(owned, []clientv3.Cmp{exists(k.live)})...).
			Then(clientv3.OpGet(k.live)).
			Else(clientv3.OpGet(k.fence)).
			Commit()
		if err != nil {
			return wrapErr(ctx, op, err)
		}
		if !read.Succeeded {
			return lostReason(read, record)
		}
		last := string(keyValue(read, 0).Value)

		// ===== STEP 3: Grant a New etcd Lease =====
		grant, err := b.client.Grant(ctx, leaseSeconds(ttl))
		if err != nil {
			return wrapErr(ctx, op, err)
		}

		// ===== STEP 4: Write if No Other Renewal Came First =====
		// The condition fails on a missing live key. It does not compare the
		// updated key: a renewal must not lose to the holder's own checkpoints.
		id := renewalID(grant.ID)
		write, err := b.client.Txn(ctx).
			If(slices.Concat(owned, []clientv3.Cmp{clientv3.Compare(clientv3.Value(k.live), "=", last)})...).
			Then(
				clientv3.OpPut(k.live, id, clientv3.WithLease(grant.ID), clientv3.WithPrevKV()),
				clientv3.OpPut(k.updated, timestamp()),
			).
			Else(clientv3.OpGet(k.live)).
			Commit()
		if err != nil {
			// The write may have committed, or still arrive, so the new lease
			// may carry the live key. Revoking it would end a healthy lease; an
			// unused one ends by itself.
			return wrapErr(ctx, op, err)
		}

		// ===== STEP 5: Revoke the Lease the Write Displaced =====
		if write.Succeeded {
			b.revokeDisplaced(ctx, write.Responses[0].GetResponsePut().PrevKv)
		} else if current := keyValue(write, 0); current == nil || string(current.Value) != id {
			b.revoke(ctx, grant.ID)
			continue
		}
		// A live key with this pass's own ID means that the write was sent twice
		// and the first copy committed. The lease it displaced is not known here
		// and ends by itself.
		if ttl <= 0 {
			b.revoke(ctx, grant.ID)
		}
		return nil
	}
}

// Release records mode as the holder's declared exit and frees the lease at
// once. Returns ErrInvalidExitMode for an undeclarable mode, before any other
// check, ErrFenced if the record no longer matches the stored lease, and
// ErrLeaseExpired if it matches but has expired or was released. It neither
// reads nor writes the checkpoint.
func (b *etcdBackend) Release(ctx context.Context, record backend.LeaseRecord, mode backend.ExitMode) error {
	const op = "Release"

	// ===== STEP 1: Validate Mode =====
	if mode != backend.ExitFinished && mode != backend.ExitAbandoned && mode != backend.ExitRetired {
		return backend.ErrInvalidExitMode
	}

	// ===== STEP 2: Check Context =====
	if err := ctx.Err(); err != nil {
		return wrapErr(ctx, op, err)
	}

	// ===== STEP 3: Check the Conditions With a Read =====
	// The write checks them again. This read comes first because etcd holds a
	// read until a leader is elected, while a write sent without a leader can
	// wait for the whole request timeout.
	k := b.keys(record.WorkID)
	conditions := append(ownedBy(k.fence, record), exists(k.live))
	read, err := b.client.Txn(ctx).
		If(conditions...).
		Then(clientv3.OpGet(k.fence)).
		Else(clientv3.OpGet(k.fence)).
		Commit()
	if err != nil {
		return wrapErr(ctx, op, err)
	}
	if !read.Succeeded {
		return lostReason(read, record)
	}

	// ===== STEP 4: Declare the Exit and Delete the Live Key =====
	updatedAt := timestamp()
	write, err := b.client.Txn(ctx).
		If(conditions...).
		Then(
			clientv3.OpDelete(k.live, clientv3.WithPrevKV()),
			clientv3.OpPut(k.exit, mode.String()),
			clientv3.OpPut(k.updated, updatedAt),
		).
		Else(clientv3.OpGet(k.fence), clientv3.OpGet(k.exit), clientv3.OpGet(k.updated)).
		Commit()
	if err != nil {
		return wrapErr(ctx, op, err)
	}
	if !write.Succeeded {
		// The stored exit can be this call's own: the client sent the write
		// twice, and the second copy found the first one committed.
		reason := lostReason(write, record)
		exit, updated := keyValue(write, 1), keyValue(write, 2)
		if errors.Is(reason, backend.ErrLeaseExpired) && exit != nil && updated != nil &&
			string(exit.Value) == mode.String() && string(updated.Value) == updatedAt {
			return nil
		}
		return reason
	}

	// ===== STEP 5: Revoke the etcd Lease =====
	b.revokeDeleted(ctx, write)
	return nil
}

// ReadCheckpoint returns the stored checkpoint and how the previous holder
// exited. Returns ErrFenced if the record's token does not match the stored
// lease or nothing is stored. State is nil if the last checkpoint was nil or
// empty, or if there is none. The returned bytes are the caller's own copy.
func (b *etcdBackend) ReadCheckpoint(ctx context.Context, record backend.LeaseRecord) (backend.Checkpoint, error) {
	const op = "ReadCheckpoint"

	// ===== STEP 1: Check Context =====
	if err := ctx.Err(); err != nil {
		return backend.Checkpoint{}, wrapErr(ctx, op, err)
	}

	// ===== STEP 2: Read if the Token Matches =====
	k := b.keys(record.WorkID)
	read, err := b.client.Txn(ctx).
		If(exists(k.fence), atRevision(k.fence, int64(record.FencingToken))).
		Then(clientv3.OpGet(k.state), clientv3.OpGet(k.prev)).
		Commit()
	if err != nil {
		return backend.Checkpoint{}, wrapErr(ctx, op, err)
	}
	if !read.Succeeded {
		return backend.Checkpoint{}, backend.ErrFenced
	}

	// ===== STEP 3: Return Checkpoint =====
	var checkpoint backend.Checkpoint
	if state := keyValue(read, 0); state != nil {
		checkpoint.State = state.Value
	}
	if kv := keyValue(read, 1); kv != nil {
		var prev previousExit
		if err := json.Unmarshal(kv.Value, &prev); err != nil {
			return backend.Checkpoint{}, wrapErr(ctx, op, err)
		}
		checkpoint.PrevExit = parseExit(prev.Exit)
		checkpoint.PrevHolderID = prev.HolderID
	}
	return checkpoint, nil
}

// Forget deletes everything stored for the record's work ID. Returns ErrFenced
// if the record no longer matches the stored lease or nothing is stored.
func (b *etcdBackend) Forget(ctx context.Context, record backend.LeaseRecord) error {
	const op = "Forget"

	// ===== STEP 1: Check Context =====
	if err := ctx.Err(); err != nil {
		return wrapErr(ctx, op, err)
	}

	// ===== STEP 2: Delete All Keys =====
	k := b.keys(record.WorkID)
	write, err := b.client.Txn(ctx).
		If(ownedBy(k.fence, record)...).
		Then(
			clientv3.OpDelete(k.live, clientv3.WithPrevKV()),
			clientv3.OpDelete(k.fence),
			clientv3.OpDelete(k.exit),
			clientv3.OpDelete(k.prev),
			clientv3.OpDelete(k.state),
			clientv3.OpDelete(k.updated),
		).
		Commit()
	if err != nil {
		return wrapErr(ctx, op, err)
	}
	if !write.Succeeded {
		return backend.ErrFenced
	}

	// ===== STEP 3: Revoke the etcd Lease =====
	b.revokeDeleted(ctx, write)
	return nil
}

// Sweep deletes work IDs whose last write is older than opts.Retention: retired
// ones, and with opts.IncludeExpired also those that lapsed with no declared
// exit. It never deletes a held lease, and it skips a work ID that changes while
// Sweep runs. Returns the number deleted. If a request fails, Sweep returns the
// number deleted so far with the error.
func (b *etcdBackend) Sweep(ctx context.Context, opts backend.SweepOptions) (int64, error) {
	const op = "Sweep"

	// ===== STEP 1: Check Context =====
	if err := ctx.Err(); err != nil {
		return 0, wrapErr(ctx, op, err)
	}

	var deleted int64
	first := b.key(kindUpdated, "")
	end := clientv3.GetPrefixRangeEnd(first)
	for {
		// ===== STEP 2: Read a Page of Update Times =====
		page, err := b.client.Get(ctx, first, clientv3.WithRange(end), clientv3.WithLimit(sweepPageSize))
		if err != nil {
			return deleted, wrapErr(ctx, op, err)
		}

		// ===== STEP 3: Delete What Is Due =====
		n, err := b.sweepDue(ctx, b.findDue(page.Kvs, opts.Retention), opts.IncludeExpired)
		deleted += n
		if err != nil {
			return deleted, wrapErr(ctx, op, err)
		}

		// ===== STEP 4: Continue After the Last Key =====
		if !page.More || len(page.Kvs) == 0 {
			return deleted, nil
		}
		first = string(page.Kvs[len(page.Kvs)-1].Key) + "\x00"
	}
}

// The dueWork type is a work ID whose retention has passed.
type dueWork struct {
	workID   string
	revision int64 // Mod revision of the updated key when it was read
}

// The findDue method returns the work IDs in updated, a list of updated keys,
// whose time is more than retention ago. A value that is not a time is skipped.
func (b *etcdBackend) findDue(updated []*mvccpb.KeyValue, retention time.Duration) []dueWork {
	now := time.Now()
	var due []dueWork
	for _, kv := range updated {
		at, err := time.Parse(time.RFC3339Nano, string(kv.Value))
		if err != nil || now.Sub(at) <= retention {
			continue
		}
		due = append(due, dueWork{
			workID:   strings.TrimPrefix(string(kv.Key), b.key(kindUpdated, "")),
			revision: kv.ModRevision,
		})
	}
	return due
}

// The sweepDue method deletes the work IDs in due, which must be sorted by work
// ID, that are not held and are retired, or that lapsed with no declared exit if
// includeExpired is set. Returns the number deleted, also when a request fails.
func (b *etcdBackend) sweepDue(ctx context.Context, due []dueWork, includeExpired bool) (int64, error) {
	if len(due) == 0 {
		return 0, nil
	}

	// ===== STEP 1: Read Live Keys and Exits of the Whole Range =====
	from, to := due[0].workID, due[len(due)-1].workID+"\x00"
	read, err := b.client.Txn(ctx).
		Then(
			clientv3.OpGet(b.key(kindLive, from), clientv3.WithRange(b.key(kindLive, to)), clientv3.WithKeysOnly()),
			clientv3.OpGet(b.key(kindExit, from), clientv3.WithRange(b.key(kindExit, to))),
		).
		Commit()
	if err != nil {
		return 0, err
	}
	held := make(map[string]bool)
	for _, kv := range read.Responses[0].GetResponseRange().Kvs {
		held[string(kv.Key)] = true
	}
	exits := make(map[string]string)
	for _, kv := range read.Responses[1].GetResponseRange().Kvs {
		exits[string(kv.Key)] = string(kv.Value)
	}

	// ===== STEP 2: Delete Each Work ID That Is Still Unchanged =====
	var deleted int64
	for _, d := range due {
		k := b.keys(d.workID)
		if held[k.live] {
			continue
		}
		exit, declared := exits[k.exit]
		if declared && exit != backend.ExitRetired.String() {
			continue
		}
		if !declared && !includeExpired {
			continue
		}
		write, err := b.client.Txn(ctx).
			If(atRevision(k.updated, d.revision)).
			Then(
				clientv3.OpDelete(k.fence),
				clientv3.OpDelete(k.exit),
				clientv3.OpDelete(k.prev),
				clientv3.OpDelete(k.state),
				clientv3.OpDelete(k.updated),
			).
			Commit()
		if err != nil {
			return deleted, err
		}
		if write.Succeeded {
			deleted++
		}
	}
	return deleted, nil
}
