package etcd_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
	wletcd "github.com/aetomala/worklease/backend/etcd"
)

var _ = Describe("Backend (etcd) with faults", func() {
	const (
		ttl      = time.Minute // Long enough that nothing expires by itself
		lapsed   = -time.Second
		revoked  = int64(-1) // What TimeToLive reports for a lease that is gone
		workID   = "w"
		pageSize = 500 // Work IDs that Sweep reads at a time
	)

	var (
		ctx    context.Context
		b      backend.Backend
		client *clientv3.Client
		prefix string
		f      *faults
	)

	BeforeEach(func() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
		DeferCleanup(cancel)
		b, client, prefix, f = newFaultyBackend()
	})

	AfterEach(func() {
		Expect(f.unused()).To(BeEmpty(), "a fault was set but no request met it")
	})

	succeed := func(err error) {
		GinkgoHelper()
		Expect(err).NotTo(HaveOccurred())
	}
	acquire := func(id, holderID string, ttl time.Duration) backend.LeaseRecord {
		GinkgoHelper()
		rec, err := b.Acquire(ctx, id, holderID, ttl)
		succeed(err)
		return rec
	}
	expectHeld := func(id string) {
		GinkgoHelper()
		_, err := b.Acquire(ctx, id, "other", ttl)
		Expect(err).To(MatchError(backend.ErrLeaseHeld))
	}
	readCheckpoint := func(rec backend.LeaseRecord) backend.Checkpoint {
		GinkgoHelper()
		checkpoint, err := b.ReadCheckpoint(ctx, rec)
		succeed(err)
		return checkpoint
	}
	put := func(key, value string) {
		GinkgoHelper()
		_, err := client.Put(ctx, prefix+key, value)
		succeed(err)
	}
	countKeys := func(under string) int64 {
		GinkgoHelper()
		resp, err := client.Get(ctx, prefix+under, clientv3.WithPrefix(), clientv3.WithCountOnly())
		succeed(err)
		return resp.Count
	}
	timeToLive := func(id clientv3.LeaseID) int64 {
		GinkgoHelper()
		resp, err := client.TimeToLive(ctx, id)
		succeed(err)
		return resp.TTL
	}
	attachedTo := func() clientv3.LeaseID {
		GinkgoHelper()
		resp, err := client.Get(ctx, prefix+"live/"+workID)
		succeed(err)
		Expect(resp.Kvs).To(HaveLen(1))
		return clientv3.LeaseID(resp.Kvs[0].Lease)
	}
	sweep := func(opts backend.SweepOptions) int64 {
		GinkgoHelper()
		n, err := b.Sweep(ctx, opts)
		succeed(err)
		return n
	}

	// ===== Overlapping Calls =====
	Describe("overlapping calls", func() {
		Context("when Checkpoint runs inside Renew", func() {
			It("keeps the lease held", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl)) }
				succeed(b.Renew(ctx, rec, ttl))
				expectHeld(workID)
			})

			It("does not make Renew start again", func() {
				rec := acquire(workID, "a", ttl)
				clear(f.counts)
				f.beforeWrite = func() { succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl)) }
				succeed(b.Renew(ctx, rec, ttl))
				total := 0
				for _, n := range f.counts {
					total += n
				}
				Expect(total).To(Equal(8), "requests by method: %v", f.counts) // Four for each call
			})
		})

		Context("when Renew runs inside Checkpoint", func() {
			It("keeps the lease held", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Renew(ctx, rec, ttl)) }
				succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
				expectHeld(workID)
			})

			It("keeps the lease held when Renew commits before Checkpoint revokes the old lease", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeRevoke = func() { succeed(b.Renew(ctx, rec, ttl)) }
				succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
				expectHeld(workID)
			})

			It("attaches an etcd lease that was granted after the renewal", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Renew(ctx, rec, ttl)) }
				succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
				Expect(f.granted).To(HaveLen(4)) // Acquire, the first pass, Renew, the second pass
				Expect(attachedTo()).To(Equal(f.granted[3]))
				Expect(timeToLive(f.granted[1])).To(Equal(revoked))
			})
		})

		Context("when Renew runs inside Renew", func() {
			It("succeeds for both and attaches the etcd lease that was granted last", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Renew(ctx, rec, ttl)) }
				succeed(b.Renew(ctx, rec, ttl))
				Expect(f.granted).To(HaveLen(4)) // Acquire, the first pass, the inner Renew, the second pass
				Expect(attachedTo()).To(Equal(f.granted[3]))
				Expect(timeToLive(f.granted[1])).To(Equal(revoked))
			})
		})

		Context("when Checkpoint runs inside Checkpoint", func() {
			It("stores the state of the call that commits last", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Checkpoint(ctx, rec, []byte("inner"), ttl)) }
				succeed(b.Checkpoint(ctx, rec, []byte("outer"), ttl))
				Expect(readCheckpoint(rec).State).To(Equal([]byte("outer")))
				expectHeld(workID)
			})
		})

		Context("when two other calls come first", func() {
			// The beforeTwoWrites function runs call before each of the next two
			// writes of the call under test. It sets the second one only after the
			// first has run, because the writes of call would use it up.
			beforeTwoWrites := func(call func()) {
				f.beforeWrite = func() {
					call()
					f.beforeWrite = call
				}
			}

			It("Checkpoint succeeds on the third pass", func() {
				rec := acquire(workID, "a", ttl)
				beforeTwoWrites(func() { succeed(b.Checkpoint(ctx, rec, []byte("inner"), ttl)) })
				succeed(b.Checkpoint(ctx, rec, []byte("outer"), ttl))
				Expect(f.granted).To(HaveLen(6)) // Acquire, three passes, two inner calls
				Expect(readCheckpoint(rec).State).To(Equal([]byte("outer")))
				expectHeld(workID)
			})

			It("Renew succeeds on the third pass", func() {
				rec := acquire(workID, "a", ttl)
				beforeTwoWrites(func() { succeed(b.Renew(ctx, rec, ttl)) })
				succeed(b.Renew(ctx, rec, ttl))
				Expect(f.granted).To(HaveLen(6)) // Acquire, three passes, two inner calls
				Expect(attachedTo()).To(Equal(f.granted[5]))
				expectHeld(workID)
			})

			It("Acquire succeeds on the third pass", func() {
				beforeTwoWrites(func() {
					succeed(b.Release(ctx, acquire(workID, "b", ttl), backend.ExitFinished))
				})
				acquire(workID, "a", ttl)
				Expect(f.granted).To(HaveLen(3)) // One for all passes, two inner calls
				Expect(attachedTo()).To(Equal(f.granted[0]))
				expectHeld(workID)
			})
		})

		Context("when Forget runs inside another call", func() {
			It("makes Checkpoint return ErrFenced", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Forget(ctx, rec)) }
				Expect(b.Checkpoint(ctx, rec, []byte("s"), ttl)).To(MatchError(backend.ErrFenced))
			})

			It("makes Renew return ErrFenced", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Forget(ctx, rec)) }
				Expect(b.Renew(ctx, rec, ttl)).To(MatchError(backend.ErrFenced))
			})
		})

		Context("when a write arrives after its call returned", func() {
			// The holdWrite function runs call with a short deadline and keeps its
			// write from the server. It returns the function that delivers it.
			holdWrite := func(call func(ctx context.Context) error) (deliver func() bool) {
				GinkgoHelper()
				held := make(chan func() bool, 1)
				f.held = held
				callCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
				err := call(callCtx)
				Expect(errors.Is(err, context.DeadlineExceeded)).To(BeTrue(), "error: %v", err)
				Expect(held).To(HaveLen(1))
				return <-held
			}

			It("Checkpoint does not replace a newer checkpoint", func() {
				rec := acquire(workID, "a", ttl)
				deliver := holdWrite(func(ctx context.Context) error { return b.Checkpoint(ctx, rec, []byte("old"), ttl) })
				succeed(b.Checkpoint(ctx, rec, []byte("new"), ttl))
				deliver()
				Expect(readCheckpoint(rec).State).To(Equal([]byte("new")))
				expectHeld(workID)
			})

			It("Checkpoint does not displace a newer renewal", func() {
				rec := acquire(workID, "a", ttl)
				deliver := holdWrite(func(ctx context.Context) error { return b.Checkpoint(ctx, rec, []byte("old"), ttl) })
				succeed(b.Renew(ctx, rec, ttl))
				deliver()
				Expect(attachedTo()).To(Equal(f.granted[2]))
			})

			It("Renew does not displace a newer renewal", func() {
				rec := acquire(workID, "a", ttl)
				deliver := holdWrite(func(ctx context.Context) error { return b.Renew(ctx, rec, ttl) })
				succeed(b.Renew(ctx, rec, ttl))
				deliver()
				Expect(attachedTo()).To(Equal(f.granted[2]))
			})

			It("Checkpoint takes effect when nothing was written since", func() {
				rec := acquire(workID, "a", ttl)
				deliver := holdWrite(func(ctx context.Context) error { return b.Checkpoint(ctx, rec, []byte("late"), ttl) })
				Expect(deliver()).To(BeTrue())
				Expect(readCheckpoint(rec).State).To(Equal([]byte("late")))
			})

			It("Renew takes effect when nothing was written since", func() {
				rec := acquire(workID, "a", ttl)
				deliver := holdWrite(func(ctx context.Context) error { return b.Renew(ctx, rec, ttl) })
				Expect(deliver()).To(BeTrue())
				Expect(attachedTo()).To(Equal(f.granted[1]))
			})
		})

		Context("when a write is sent again around an overlapping extension", func() {
			// The sendAgainAround function runs outer. When its write has
			// committed, inner runs up to its revoke, outer's write is sent again,
			// and inner's revoke goes out after outer has returned.
			sendAgainAround := func(outer, inner func() error) {
				GinkgoHelper()
				atRevoke, resume := make(chan struct{}), make(chan struct{})
				innerResult := make(chan error, 1)
				f.onReply = func() {
					f.beforeRevoke = func() {
						close(atRevoke)
						select {
						case <-resume:
						case <-ctx.Done():
						}
					}
					go func() { innerResult <- inner() }()
					select {
					case <-atRevoke:
					case <-ctx.Done():
					}
					f.replyError = errResend
				}
				err := outer()
				close(resume)
				succeed(err)
				select {
				case err := <-innerResult:
					succeed(err)
				case <-ctx.Done():
					Fail("the overlapping call did not return")
				}
			}

			It("Renew keeps the lease held", func() {
				rec := acquire(workID, "a", ttl)
				sendAgainAround(
					func() error { return b.Renew(ctx, rec, ttl) },
					func() error { return b.Checkpoint(ctx, rec, []byte("s"), ttl) })
				expectHeld(workID)
				Expect(f.granted).To(HaveLen(3)) // Acquire, Renew, Checkpoint: Renew did not start again
				succeed(b.Renew(ctx, rec, ttl))
			})

			It("Checkpoint keeps the lease held", func() {
				rec := acquire(workID, "a", ttl)
				sendAgainAround(
					func() error { return b.Checkpoint(ctx, rec, []byte("s"), ttl) },
					func() error { return b.Renew(ctx, rec, ttl) })
				expectHeld(workID)
				succeed(b.Renew(ctx, rec, ttl))
			})
		})

		Context("when Release runs inside Renew", func() {
			It("returns ErrLeaseExpired and lets a successor acquire at once", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Release(ctx, rec, backend.ExitFinished)) }
				Expect(b.Renew(ctx, rec, ttl)).To(MatchError(backend.ErrLeaseExpired))
				acquire(workID, "b", ttl)
			})
		})

		Context("when Release runs inside Checkpoint", func() {
			It("returns ErrLeaseExpired, leaves the lease free, and refuses a second Release", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Release(ctx, rec, backend.ExitFinished)) }
				Expect(b.Checkpoint(ctx, rec, []byte("s"), ttl)).To(MatchError(backend.ErrLeaseExpired))
				Expect(b.Release(ctx, rec, backend.ExitAbandoned)).To(MatchError(backend.ErrLeaseExpired))
				acquire(workID, "b", ttl)
			})
		})

		Context("when Checkpoint runs inside Release", func() {
			It("hands the successor the new state and the declared exit", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Checkpoint(ctx, rec, []byte("new"), ttl)) }
				succeed(b.Release(ctx, rec, backend.ExitFinished))
				Expect(readCheckpoint(acquire(workID, "b", ttl))).To(Equal(backend.Checkpoint{
					State: []byte("new"), PrevExit: backend.ExitFinished, PrevHolderID: "a",
				}))
			})
		})

		Context("when another operation runs inside Acquire", func() {
			var first backend.LeaseRecord // A holder whose lease has lapsed

			BeforeEach(func() {
				first = acquire(workID, "a", lapsed)
				succeed(b.Checkpoint(ctx, first, []byte("old"), lapsed))
			})

			It("returns ErrLeaseHeld when another holder acquires", func() {
				f.beforeWrite = func() { acquire(workID, "c", ttl) }
				expectHeld(workID)
			})

			It("returns ErrLeaseHeld when the lapsed holder revives its lease", func() {
				f.beforeWrite = func() { succeed(b.Checkpoint(ctx, first, []byte("new"), ttl)) }
				expectHeld(workID)
			})

			It("records the last holder when another holder comes and goes", func() {
				f.beforeWrite = func() { succeed(b.Release(ctx, acquire(workID, "c", ttl), backend.ExitAbandoned)) }
				Expect(readCheckpoint(acquire(workID, "b", ttl))).To(Equal(backend.Checkpoint{
					State: []byte("old"), PrevExit: backend.ExitAbandoned, PrevHolderID: "c",
				}))
			})

			It("records the last holder when another holder acquires and crashes", func() {
				f.beforeWrite = func() { acquire(workID, "c", lapsed) }
				Expect(readCheckpoint(acquire(workID, "b", ttl))).To(Equal(backend.Checkpoint{
					State: []byte("old"), PrevExit: backend.ExitExpired, PrevHolderID: "c",
				}))
			})

			It("reads the new state and exit when the lapsed holder revives its lease and releases it", func() {
				f.beforeWrite = func() {
					succeed(b.Checkpoint(ctx, first, []byte("new"), ttl))
					succeed(b.Release(ctx, first, backend.ExitFinished))
				}
				Expect(readCheckpoint(acquire(workID, "b", ttl))).To(Equal(backend.Checkpoint{
					State: []byte("new"), PrevExit: backend.ExitFinished, PrevHolderID: "a",
				}))
			})
		})

		Context("when the reply to a write is lost", func() {
			It("Renew returns an error and the lease stays held", func() {
				rec := acquire(workID, "a", ttl)
				f.replyError = errLostReply
				Expect(b.Renew(ctx, rec, ttl)).To(MatchError(ContainSubstring("request timed out")))
				expectHeld(workID)
				succeed(b.Renew(ctx, rec, ttl))
			})

			It("Checkpoint returns an error and the lease stays held", func() {
				rec := acquire(workID, "a", ttl)
				f.replyError = errLostReply
				Expect(b.Checkpoint(ctx, rec, []byte("s"), ttl)).To(MatchError(ContainSubstring("request timed out")))
				expectHeld(workID)
				succeed(b.Renew(ctx, rec, ttl))
			})

			It("Acquire returns an error and the lease is free", func() {
				f.replyError = errLostReply
				_, err := b.Acquire(ctx, workID, "a", ttl)
				Expect(err).To(MatchError(ContainSubstring("request timed out")))
				acquire(workID, "b", ttl)
			})
		})

		Context("when the client sends a committed write again", func() {
			It("Acquire succeeds and reports the true previous holder", func() {
				succeed(b.Release(ctx, acquire(workID, "a", ttl), backend.ExitRetired))
				f.replyError = errResend
				rec := acquire(workID, "b", ttl)
				Expect(readCheckpoint(rec)).To(Equal(backend.Checkpoint{
					PrevExit: backend.ExitRetired, PrevHolderID: "a",
				}))
				succeed(b.Renew(ctx, rec, ttl))
			})

			It("Checkpoint succeeds and the lease stays held", func() {
				rec := acquire(workID, "a", ttl)
				f.replyError = errResend
				succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
				expectHeld(workID)
			})

			It("Renew succeeds and the lease stays held", func() {
				rec := acquire(workID, "a", ttl)
				f.replyError = errResend
				succeed(b.Renew(ctx, rec, ttl))
				expectHeld(workID)
			})

			It("Release succeeds, and a second Release returns ErrLeaseExpired", func() {
				rec := acquire(workID, "a", ttl)
				f.replyError = errResend
				succeed(b.Release(ctx, rec, backend.ExitFinished))
				Expect(b.Release(ctx, rec, backend.ExitFinished)).To(MatchError(backend.ErrLeaseExpired))
			})
		})

		Context("when Release runs inside Release with the same mode", func() {
			It("returns nil from the first to commit and ErrLeaseExpired from the other", func() {
				rec := acquire(workID, "a", ttl)
				f.beforeWrite = func() { succeed(b.Release(ctx, rec, backend.ExitFinished)) }
				Expect(b.Release(ctx, rec, backend.ExitFinished)).To(MatchError(backend.ErrLeaseExpired))
			})
		})
	})

	// ===== Requests =====
	Describe("requests", func() {
		It("sends the documented number of requests per method", func() {
			expectRequests := func(want int, call func()) {
				GinkgoHelper()
				clear(f.counts)
				call()
				total := 0
				for _, n := range f.counts {
					total += n
				}
				Expect(total).To(Equal(want), "requests by method: %v", f.counts)
			}

			var rec backend.LeaseRecord
			expectRequests(3, func() { rec = acquire(workID, "a", ttl) })
			expectRequests(1, func() { expectHeld(workID) })
			expectRequests(4, func() { succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl)) })
			expectRequests(4, func() { succeed(b.Renew(ctx, rec, ttl)) })
			expectRequests(1, func() { readCheckpoint(rec) })
			expectRequests(3, func() { succeed(b.Release(ctx, rec, backend.ExitFinished)) })
			rec = acquire(workID, "a", ttl)
			expectRequests(2, func() { succeed(b.Forget(ctx, rec)) })
		})

		It("grants no lease when Acquire finds the lease held", func() {
			acquire(workID, "a", ttl)
			expectHeld(workID)
			Expect(f.granted).To(HaveLen(1))
		})

		It("grants no lease when a fenced holder calls Renew or Checkpoint", func() {
			rec := acquire(workID, "a", ttl)
			rec.FencingToken++
			Expect(b.Renew(ctx, rec, ttl)).To(MatchError(backend.ErrFenced))
			Expect(b.Checkpoint(ctx, rec, []byte("s"), ttl)).To(MatchError(backend.ErrFenced))
			Expect(f.granted).To(HaveLen(1))
		})
	})

	// ===== etcd Leases =====
	Describe("etcd leases", func() {
		It("revokes the lease that Renew and Checkpoint displace", func() {
			rec := acquire(workID, "a", ttl)
			succeed(b.Renew(ctx, rec, ttl))
			Expect(timeToLive(f.granted[0])).To(Equal(revoked))
			succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
			Expect(timeToLive(f.granted[1])).To(Equal(revoked))
			Expect(timeToLive(f.granted[2])).To(BeNumerically(">", 0))
		})

		It("revokes the lease that Checkpoint displaced when its write was sent twice", func() {
			rec := acquire(workID, "a", ttl)
			f.replyError = errResend
			succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
			Expect(f.granted).To(HaveLen(2))
			Expect(attachedTo()).To(Equal(f.granted[1]))
			Expect(timeToLive(f.granted[0])).To(Equal(revoked))
		})

		It("revokes its own grant when the write's conditions fail", func() {
			rec := acquire(workID, "a", ttl)
			f.beforeWrite = func() { succeed(b.Release(ctx, rec, backend.ExitFinished)) }
			Expect(b.Renew(ctx, rec, ttl)).To(MatchError(backend.ErrLeaseExpired))
			Expect(f.granted).To(HaveLen(2))
			Expect(timeToLive(f.granted[1])).To(Equal(revoked))
		})

		It("revokes the displaced lease after the caller's context ends", func() {
			rec := acquire(workID, "a", ttl)
			callCtx, cancel := context.WithCancel(ctx)
			f.onReply = cancel
			succeed(b.Renew(callCtx, rec, ttl))
			Expect(callCtx.Err()).To(HaveOccurred())
			Expect(timeToLive(f.granted[0])).To(Equal(revoked))
		})

		It("rounds a TTL up to whole seconds", func() {
			const fraction = 2500 * time.Millisecond
			start := time.Now()
			Expect(acquire(workID, "a", fraction).ExpiresAt).To(BeTemporally(">=", start.Add(fraction)))
		})

		It("leaves no unused grant when Acquire loses a race and then succeeds", func() {
			f.beforeWrite = func() { succeed(b.Release(ctx, acquire(workID, "c", ttl), backend.ExitFinished)) }
			acquire(workID, "b", ttl)

			live, err := client.Get(ctx, prefix+"live/"+workID)
			succeed(err)
			Expect(live.Kvs).To(HaveLen(1))
			attached := clientv3.LeaseID(live.Kvs[0].Lease)
			Expect(f.granted).To(ContainElement(attached))
			for _, id := range f.granted {
				if id == attached {
					Expect(timeToLive(id)).To(BeNumerically(">", 0))
				} else {
					Expect(timeToLive(id)).To(Equal(revoked))
				}
			}
		})

		It("revokes its own grant when Acquire loses the lease to another holder", func() {
			f.beforeWrite = func() { acquire(workID, "c", ttl) }
			expectHeld(workID)
			Expect(f.granted).To(HaveLen(2)) // The other holder's grant came second
			Expect(timeToLive(f.granted[0])).To(Equal(revoked))
			Expect(timeToLive(f.granted[1])).To(BeNumerically(">", 0))
		})

		It("frees the lease when the context ends before Acquire gets its reply", func() {
			callCtx, cancel := context.WithCancel(ctx)
			f.onReply = cancel
			f.replyError = errLostReply
			_, err := b.Acquire(callCtx, workID, "a", ttl)
			Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "error: %v", err)
			acquire(workID, "b", ttl)
		})

		It("ends the lease at once when Renew gets a non-positive TTL", func() {
			rec := acquire(workID, "a", ttl)
			succeed(b.Renew(ctx, rec, -time.Second))
			acquire(workID, "b", ttl)
		})

		It("reports an expiry in the past when Acquire gets a negative TTL", func() {
			start := time.Now()
			Expect(acquire(workID, "a", lapsed).ExpiresAt).To(BeTemporally("<", start))
		})

		It("limits a revoke to one second", func() {
			rec := acquire(workID, "a", ttl)
			succeed(b.Renew(ctx, rec, ttl))
			Expect(f.revokeLeft).To(BeNumerically(">", 0))
			Expect(f.revokeLeft).To(BeNumerically("<=", time.Second))
		})

		// A server with default settings raises a TTL of 1 s to 2 s.
		It("reports an expiry based on the TTL the server granted", func() {
			start := time.Now()
			Expect(acquire(workID, "a", time.Second).ExpiresAt).To(BeTemporally(">=", start.Add(2*time.Second)))
		})
	})

	// ===== Sweep =====
	Describe("Sweep", func() {
		// Everything written before a Sweep is older than this.
		const noRetention = time.Nanosecond

		// The putOld function stores n work IDs last written an hour ago,
		// retired or with no declared exit.
		putOld := func(n int, retired bool) {
			GinkgoHelper()
			at := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
			var ops []clientv3.Op
			for i := range n {
				id := fmt.Sprintf("old-%04d", i)
				ops = append(ops, clientv3.OpPut(prefix+"fence/"+id, "a"), clientv3.OpPut(prefix+"updated/"+id, at))
				if retired {
					ops = append(ops, clientv3.OpPut(prefix+"exit/"+id, "retired"))
				}
				if len(ops) > 90 || i == n-1 { // etcd accepts 128 operations in a transaction
					_, err := client.Txn(ctx).Then(ops...).Commit()
					succeed(err)
					ops = nil
				}
			}
		}

		It("counts a renewal as an update", func() {
			rec := acquire(workID, "a", 2*time.Second)
			time.Sleep(700 * time.Millisecond)
			succeed(b.Renew(ctx, rec, 2*time.Second))
			_, err := client.Delete(ctx, prefix+"live/"+workID)
			succeed(err)
			Expect(sweep(backend.SweepOptions{Retention: 600 * time.Millisecond, IncludeExpired: true})).To(BeZero())
		})

		It("keeps a held lease that is older than the retention", func() {
			acquire(workID, "a", ttl)
			Expect(sweep(backend.SweepOptions{Retention: noRetention, IncludeExpired: true})).To(BeZero())
			expectHeld(workID)
		})

		It("keeps a work ID that is revived while Sweep runs", func() {
			rec := acquire(workID, "a", lapsed)
			f.beforeWrite = func() { succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl)) }
			Expect(sweep(backend.SweepOptions{Retention: noRetention, IncludeExpired: true})).To(BeZero())
			Expect(readCheckpoint(rec).State).To(Equal([]byte("s")))
		})

		It("keeps a work ID that is revived and released while Sweep runs", func() {
			rec := acquire(workID, "a", lapsed)
			f.beforeWrite = func() {
				succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
				succeed(b.Release(ctx, rec, backend.ExitRetired))
			}
			Expect(sweep(backend.SweepOptions{Retention: noRetention, IncludeExpired: true})).To(BeZero())
			Expect(readCheckpoint(rec).State).To(Equal([]byte("s")))
		})

		It("keeps a work ID that is acquired again while Sweep runs", func() {
			acquire(workID, "a", lapsed)
			var rec backend.LeaseRecord
			f.beforeWrite = func() { rec = acquire(workID, "b", ttl) }
			Expect(sweep(backend.SweepOptions{Retention: noRetention, IncludeExpired: true})).To(BeZero())
			Expect(readCheckpoint(rec).PrevHolderID).To(Equal("a"))
		})

		It("deletes only retired work IDs by default", func() {
			for _, mode := range []backend.ExitMode{backend.ExitFinished, backend.ExitAbandoned, backend.ExitRetired} {
				succeed(b.Release(ctx, acquire(mode.String(), "a", ttl), mode))
			}
			acquire("lapsed", "a", lapsed)
			Expect(sweep(backend.SweepOptions{Retention: noRetention})).To(Equal(int64(1)))
			Expect(countKeys("fence/")).To(Equal(int64(3)))
			Expect(countKeys("fence/retired")).To(BeZero())
		})

		It("deletes every due work ID when there is more than one page", func() {
			putOld(pageSize+1, true)
			Expect(sweep(backend.SweepOptions{Retention: time.Minute})).To(Equal(int64(pageSize + 1)))
			Expect(countKeys("")).To(BeZero())
		})

		// The second ID sorts right after the last one of the first page, before
		// any ID that continues with a letter or a digit.
		It("continues with the very next work ID after a full page", func() {
			putOld(pageSize, true)
			next := fmt.Sprintf("old-%04d!", pageSize-1)
			put("exit/"+next, "retired")
			put("updated/"+next, time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano))
			Expect(sweep(backend.SweepOptions{Retention: time.Minute})).To(Equal(int64(pageSize + 1)))
			Expect(countKeys("")).To(BeZero())
		})

		It("deletes each work ID once when four sweeps run together", func() {
			const workIDs, sweeps = 200, 4
			putOld(workIDs, true)

			type result struct {
				deleted int64
				err     error
			}
			results := make(chan result, sweeps)
			for range sweeps {
				go func() {
					n, err := b.Sweep(ctx, backend.SweepOptions{Retention: time.Minute})
					results <- result{n, err}
				}()
			}
			var total int64
			for range sweeps {
				r := <-results
				succeed(r.err)
				total += r.deleted
			}
			Expect(total).To(Equal(int64(workIDs)))
		})

		It("reads old work IDs in pages", func() {
			putOld(pageSize+1, false)
			clear(f.counts)
			Expect(sweep(backend.SweepOptions{Retention: 24 * time.Hour})).To(BeZero())
			Expect(f.counts[methodRange]).To(Equal(2))
		})

		It("keeps a work ID whose update time does not parse", func() {
			put("updated/"+workID, "not a time")
			Expect(sweep(backend.SweepOptions{Retention: noRetention, IncludeExpired: true})).To(BeZero())
			Expect(countKeys("updated/" + workID)).To(Equal(int64(1)))
		})

		It("returns the count so far when a request fails", func() {
			acquire("w1", "a", lapsed)
			acquire("w2", "a", lapsed)
			callCtx, cancel := context.WithCancel(ctx)
			f.onReply = cancel // After the first delete
			n, err := b.Sweep(callCtx, backend.SweepOptions{Retention: noRetention, IncludeExpired: true})
			Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "error: %v", err)
			Expect(n).To(Equal(int64(1)))
		})
	})

	// ===== Stored Values =====
	Describe("stored values", func() {
		// The key names and values here are literals on purpose: they are a
		// stored format, and a change to them must fail this spec.
		It("writes the documented keys and values", func() {
			type stored struct {
				value  string
				leased bool
			}
			readAll := func() map[string]stored {
				GinkgoHelper()
				resp, err := client.Get(ctx, prefix, clientv3.WithPrefix())
				succeed(err)
				all := make(map[string]stored)
				for _, kv := range resp.Kvs {
					all[string(kv.Key)[len(prefix):]] = stored{string(kv.Value), kv.Lease != 0}
				}
				return all
			}

			rec := acquire("w", "a", ttl)
			succeed(b.Checkpoint(ctx, rec, []byte("\x00raw"), ttl))
			succeed(b.Release(ctx, rec, backend.ExitFinished))
			Expect(readAll()).To(HaveKeyWithValue("exit/w", stored{"finished", false}))

			start := time.Now().Round(0)
			acquire("w", "b", ttl)
			end := time.Now().Round(0)
			all := readAll()
			updated := all["updated/w"].value
			delete(all, "updated/w")
			Expect(all).To(Equal(map[string]stored{
				"fence/w": {"b", false},
				"live/w":  {strconv.FormatInt(int64(f.granted[len(f.granted)-1]), 16), true},
				"prev/w":  {`{"exit":"finished","holderID":"a"}`, false},
				"state/w": {"\x00raw", false},
			}))
			at, err := time.Parse(time.RFC3339Nano, updated)
			succeed(err)
			Expect(updated).To(HaveSuffix("Z"))
			Expect(at).To(BeTemporally(">=", start))
			Expect(at).To(BeTemporally("<=", end))
		})

		It("keeps the renewal ID in the live key across checkpoints", func() {
			expectRenewalID := func(grant int) {
				GinkgoHelper()
				resp, err := client.Get(ctx, prefix+"live/"+workID)
				succeed(err)
				Expect(resp.Kvs).To(HaveLen(1))
				Expect(string(resp.Kvs[0].Value)).To(Equal(strconv.FormatInt(int64(f.granted[grant]), 16)))
			}

			rec := acquire(workID, "a", ttl)
			expectRenewalID(0)
			succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
			expectRenewalID(0)
			succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
			expectRenewalID(0)
			succeed(b.Renew(ctx, rec, ttl))
			expectRenewalID(3)
			succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
			expectRenewalID(3)
			_, err := client.Delete(ctx, prefix+"live/"+workID)
			succeed(err)
			succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
			expectRenewalID(5)
		})

		It("uses worklease/ when no prefix is given", func() {
			unprefixed, err := wletcd.New(etcdClient)
			succeed(err)
			id := fmt.Sprintf("%sdefault", processPrefix)
			rec, err := unprefixed.Acquire(ctx, id, "a", ttl)
			succeed(err)
			DeferCleanup(func() { succeed(unprefixed.Forget(context.Background(), rec)) })

			resp, err := etcdClient.Get(ctx, "worklease/fence/"+id)
			succeed(err)
			Expect(resp.Kvs).To(HaveLen(1))
		})

		It("leaves no key under the prefix after Forget or Sweep", func() {
			retire := func(id string) backend.LeaseRecord {
				GinkgoHelper()
				rec := acquire(id, "a", ttl)
				succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
				succeed(b.Release(ctx, rec, backend.ExitRetired))
				Expect(countKeys("")).To(Equal(int64(5)))
				return rec
			}

			succeed(b.Forget(ctx, retire("w1")))
			Expect(countKeys("")).To(BeZero())

			retire("w2")
			Expect(sweep(backend.SweepOptions{Retention: time.Nanosecond})).To(Equal(int64(1)))
			Expect(countKeys("")).To(BeZero())
		})

		It("reads an unknown exit as ExitExpired", func() {
			rec := acquire(workID, "b", ttl)
			put("prev/"+workID, `{"exit":"paused","holderID":"a"}`)
			Expect(readCheckpoint(rec).PrevExit).To(Equal(backend.ExitExpired))
		})

		It("ignores an unknown field in the previous exit", func() {
			rec := acquire(workID, "b", ttl)
			put("prev/"+workID, `{"exit":"finished","holderID":"a","reason":"done"}`)
			Expect(readCheckpoint(rec)).To(Equal(backend.Checkpoint{
				PrevExit: backend.ExitFinished, PrevHolderID: "a",
			}))
		})
	})

	// ===== Fencing =====
	Describe("fencing", func() {
		It("ReadCheckpoint returns ErrFenced when nothing is stored, even for token 0", func() {
			_, err := b.ReadCheckpoint(ctx, backend.LeaseRecord{WorkID: workID})
			Expect(err).To(MatchError(backend.ErrFenced))
		})

		It("ReadCheckpoint compares the token and not the holder ID", func() {
			rec := acquire(workID, "a", ttl)
			succeed(b.Checkpoint(ctx, rec, []byte("s"), ttl))
			rec.HolderID = "someone else"
			Expect(readCheckpoint(rec).State).To(Equal([]byte("s")))
		})
	})

	// ===== Context =====
	Describe("context", func() {
		It("names the method in an error", func() {
			rec := acquire(workID, "a", ttl)
			ended, cancel := context.WithCancel(ctx)
			cancel()
			for method, call := range map[string]func() error{
				"Acquire":        func() error { _, err := b.Acquire(ended, workID, "b", ttl); return err },
				"Checkpoint":     func() error { return b.Checkpoint(ended, rec, []byte("s"), ttl) },
				"Renew":          func() error { return b.Renew(ended, rec, ttl) },
				"Release":        func() error { return b.Release(ended, rec, backend.ExitFinished) },
				"ReadCheckpoint": func() error { _, err := b.ReadCheckpoint(ended, rec); return err },
				"Forget":         func() error { return b.Forget(ended, rec) },
				"Sweep":          func() error { _, err := b.Sweep(ended, backend.SweepOptions{Retention: ttl}); return err },
			} {
				err := call()
				Expect(err).To(MatchError(HavePrefix("etcd: " + method + ": ")))
				Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "error: %v", err)
			}
		})

		It("returns an error that matches the context error when the context ends during a request", func() {
			rec := acquire(workID, "a", ttl)

			cancelCtx, cancel := context.WithCancel(ctx)
			f.beforeWrite = cancel
			err := b.Renew(cancelCtx, rec, ttl)
			Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "error: %v", err)

			deadlineCtx, cancelDeadline := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancelDeadline()
			f.beforeWrite = func() { <-deadlineCtx.Done() }
			err = b.Renew(deadlineCtx, rec, ttl)
			Expect(errors.Is(err, context.DeadlineExceeded)).To(BeTrue(), "error: %v", err)
		})

		It("keeps the server's error when the context ends before the reply arrives", func() {
			rec := acquire(workID, "a", ttl)
			callCtx, cancel := context.WithCancel(ctx)
			f.onReply = cancel
			f.replyError = errLostReply
			err := b.Renew(callCtx, rec, ttl)
			Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "error: %v", err)
			Expect(err).To(MatchError(HavePrefix("etcd: Renew: ")))
			Expect(err).To(MatchError(ContainSubstring("etcdserver: request timed out")))
		})

		It("rejects an undeclarable exit mode before it checks the context", func() {
			rec := acquire(workID, "a", ttl)
			callCtx, cancel := context.WithCancel(ctx)
			cancel()
			Expect(b.Release(callCtx, rec, backend.ExitExpired)).To(MatchError(backend.ErrInvalidExitMode))
		})
	})
})
