// Package overlap holds specs for calls that overlap on one work ID. Every
// backend in this module runs them. They are separate from backend/conformance,
// which third-party backends also run and which tightens only in a major
// release.
package overlap

import (
	"context"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/worklease/backend"
)

const (
	ttl        = time.Minute // Long enough that nothing expires by itself
	extensions = 200         // Calls of each kind while one lease is held
	workIDs    = 100         // Work IDs per spec that ends a lease
)

// RunSuite returns the specs for use with Describe. The newBackend function is
// called once per spec and returns a clean backend.
func RunSuite(newBackend func() backend.Backend) func() {
	return func() {
		var (
			ctx context.Context
			b   backend.Backend
		)

		BeforeEach(func() {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
			DeferCleanup(cancel)
			b = newBackend()
		})

		acquire := func(workID, holderID string) backend.LeaseRecord {
			GinkgoHelper()
			rec, err := b.Acquire(ctx, workID, holderID, ttl)
			Expect(err).NotTo(HaveOccurred())
			return rec
		}

		It("keeps the lease held while Renew and Checkpoint run together", func() {
			rec := acquire("w", "a")
			renewErr, checkpointErr := together(
				repeat(extensions, func() error { return b.Renew(ctx, rec, ttl) }),
				repeat(extensions, func() error { return b.Checkpoint(ctx, rec, []byte("s"), ttl) }),
			)
			Expect(renewErr).NotTo(HaveOccurred())
			Expect(checkpointErr).NotTo(HaveOccurred())

			_, err := b.Acquire(ctx, "w", "b", ttl)
			Expect(err).To(MatchError(backend.ErrLeaseHeld))
		})

		It("stores the last state of one of them when two Checkpoint calls run together", func() {
			rec := acquire("w", "a")
			series := func(name string) func() error {
				i := 0
				return repeat(extensions, func() error {
					i++
					return b.Checkpoint(ctx, rec, fmt.Appendf(nil, "%s%d", name, i), ttl)
				})
			}
			xErr, yErr := together(series("x"), series("y"))
			Expect(xErr).NotTo(HaveOccurred())
			Expect(yErr).NotTo(HaveOccurred())

			Expect(b.Release(ctx, rec, backend.ExitFinished)).To(Succeed())
			got, err := b.ReadCheckpoint(ctx, acquire("w", "b"))
			Expect(err).NotTo(HaveOccurred())
			Expect(string(got.State)).To(Or(Equal("x200"), Equal("y200")))
		})

		It("leaves the lease free when Renew and Release run together", func() {
			for i := range workIDs {
				workID := fmt.Sprintf("w%d", i)
				rec := acquire(workID, "a")
				renewErr, releaseErr := together(
					func() error { return b.Renew(ctx, rec, ttl) },
					func() error { return b.Release(ctx, rec, backend.ExitFinished) },
				)
				if renewErr != nil {
					Expect(renewErr).To(MatchError(backend.ErrLeaseExpired))
				}
				Expect(releaseErr).NotTo(HaveOccurred())
				acquire(workID, "b")
			}
		})

		It("keeps the declared exit when Checkpoint and Release run together", func() {
			for i := range workIDs {
				workID := fmt.Sprintf("w%d", i)
				rec := acquire(workID, "a")
				checkpointErr, releaseErr := together(
					func() error { return b.Checkpoint(ctx, rec, []byte("new"), ttl) },
					func() error { return b.Release(ctx, rec, backend.ExitAbandoned) },
				)
				Expect(releaseErr).NotTo(HaveOccurred())
				Expect(b.Release(ctx, rec, backend.ExitFinished)).To(MatchError(backend.ErrLeaseExpired))

				// A checkpoint that was acknowledged is stored; one that was
				// refused left nothing behind.
				want := backend.Checkpoint{PrevExit: backend.ExitAbandoned, PrevHolderID: "a"}
				if checkpointErr == nil {
					want.State = []byte("new")
				} else {
					Expect(checkpointErr).To(MatchError(backend.ErrLeaseExpired))
				}
				got, err := b.ReadCheckpoint(ctx, acquire(workID, "b"))
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(Equal(want))
			}
		})

		It("hands over the last acknowledged checkpoint and the declared exit while a successor polls", func() {
			type handoff struct {
				checkpoint backend.Checkpoint
				err        error
			}
			for i := range workIDs {
				workID := fmt.Sprintf("w%d", i)
				rec := acquire(workID, "a")

				received := make(chan handoff, 1)
				go func() {
					successor, err := poll(ctx, b, workID, "b")
					if err != nil {
						received <- handoff{err: err}
						return
					}
					checkpoint, err := b.ReadCheckpoint(ctx, successor)
					received <- handoff{checkpoint, err}
				}()

				Expect(b.Checkpoint(ctx, rec, []byte("final"), ttl)).To(Succeed())
				Expect(b.Release(ctx, rec, backend.ExitFinished)).To(Succeed())

				got := <-received
				Expect(got.err).NotTo(HaveOccurred())
				Expect(got.checkpoint).To(Equal(backend.Checkpoint{
					State: []byte("final"), PrevExit: backend.ExitFinished, PrevHolderID: "a",
				}))
			}
		})
	}
}

// The together function runs f and g at the same time and returns their errors.
func together(f, g func() error) (fErr, gErr error) {
	start := make(chan struct{})
	run := func(call func() error) <-chan error {
		result := make(chan error, 1)
		go func() {
			<-start
			result <- call()
		}()
		return result
	}
	fResult, gResult := run(f), run(g)
	close(start)
	return <-fResult, <-gResult
}

// The repeat function returns a function that calls f n times and stops at the
// first error.
func repeat(n int, f func() error) func() error {
	return func() error {
		for range n {
			if err := f(); err != nil {
				return err
			}
		}
		return nil
	}
}

// The poll function tries to acquire workID every millisecond while the lease
// is held.
func poll(ctx context.Context, b backend.Backend, workID, holderID string) (backend.LeaseRecord, error) {
	for {
		rec, err := b.Acquire(ctx, workID, holderID, ttl)
		if !errors.Is(err, backend.ErrLeaseHeld) {
			return rec, err
		}
		time.Sleep(time.Millisecond)
	}
}
