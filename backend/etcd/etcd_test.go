package etcd_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
	"github.com/aetomala/worklease/backend/conformance"
	wletcd "github.com/aetomala/worklease/backend/etcd"
	"github.com/aetomala/worklease/internal/overlap"
)

var specCounter uint64

// The processPrefix variable keeps two test processes that share one etcd apart.
var processPrefix = fmt.Sprintf("test/%d-%d/", os.Getpid(), time.Now().UnixNano())

func newIsolatedBackend() backend.Backend {
	n := atomic.AddUint64(&specCounter, 1)
	prefix := fmt.Sprintf("%s%d/", processPrefix, n)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := etcdClient.Delete(ctx, prefix, clientv3.WithPrefix())
	Expect(err).NotTo(HaveOccurred())

	b, err := wletcd.New(etcdClient, wletcd.WithPrefix(prefix))
	Expect(err).NotTo(HaveOccurred())
	return b
}

var _ = Describe("conformance", conformance.RunSuite(newIsolatedBackend))

var _ = Describe("overlapping calls", overlap.RunSuite(newIsolatedBackend))

var _ = Describe("Backend (etcd)", func() {
	var (
		ctx    context.Context
		cancel context.CancelFunc
		b      backend.Backend
	)

	BeforeEach(func() {
		ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
		b = newIsolatedBackend()
	})

	AfterEach(func() {
		cancel()
	})

	// ===== Contention =====
	Describe("contention", func() {
		It("lets ten contenders complete full cycles without reading another holder's checkpoint", func() {
			const (
				workers   = 10
				duration  = 5 * time.Second
				ttl       = 5 * time.Second
				minCycles = 20 // Total over all contenders
			)

			type result struct {
				cycles     int      // Cycles that ended with a successful Release
				wrongReads []string // Checkpoints read back that this contender did not write
				unexpected []error  // Errors that contention does not explain
			}

			results := make(chan result, workers)
			deadline := time.Now().Add(duration)

			for i := range workers {
				go func() {
					holderID := fmt.Sprintf("holder-%d", i)
					var res result

					// The failed function reports whether err ends the cycle.
					failed := func(err error) bool {
						if err != nil && !errors.Is(err, backend.ErrLeaseHeld) &&
							!errors.Is(err, backend.ErrLeaseExpired) && !errors.Is(err, backend.ErrFenced) {
							res.unexpected = append(res.unexpected, err)
						}
						return err != nil
					}

					for time.Now().Before(deadline) {
						rec, err := b.Acquire(ctx, "contested", holderID, ttl)
						if failed(err) {
							continue
						}
						if failed(b.Checkpoint(ctx, rec, []byte(holderID), ttl)) {
							continue
						}
						cp, err := b.ReadCheckpoint(ctx, rec)
						if failed(err) {
							continue
						}
						if string(cp.State) != holderID {
							res.wrongReads = append(res.wrongReads, string(cp.State))
						}
						if failed(b.Release(ctx, rec, backend.ExitFinished)) {
							continue
						}
						res.cycles++
					}
					results <- res
				}()
			}

			cycles := 0
			for range workers {
				res := <-results
				Expect(res.unexpected).To(BeEmpty())
				Expect(res.wrongReads).To(BeEmpty(), "a contender read a checkpoint that it did not write")
				cycles += res.cycles
			}
			GinkgoWriter.Printf("full cycles: %d\n", cycles)
			Expect(cycles).To(BeNumerically(">=", minCycles))
		})
	})
})
