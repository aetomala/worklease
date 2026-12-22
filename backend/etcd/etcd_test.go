package etcd_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
	"github.com/aetomala/worklease/backend/conformance"
	wletcd "github.com/aetomala/worklease/backend/etcd"
)

var specCounter uint64

func newIsolatedBackend() backend.Backend {
	n := atomic.AddUint64(&specCounter, 1)
	prefix := fmt.Sprintf("test/%d/", n)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := etcdClient.Delete(ctx, prefix, clientv3.WithPrefix())
	Expect(err).NotTo(HaveOccurred())

	b, err := wletcd.New(etcdClient, wletcd.WithPrefix(prefix))
	Expect(err).NotTo(HaveOccurred())
	return b
}

var _ = Describe("conformance", conformance.RunSuite(newIsolatedBackend))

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

	// ===== Checkpoint Atomicity (P-2) =====
	Describe("P-2: Checkpoint atomicity under concurrency", func() {
		It("10 goroutines, 30 seconds, zero split-brain reads", func() {
			const (
				workers  = 10
				duration = 30 * time.Second
			)

			type result struct {
				holderID   string
				splitBrain bool
				err        error
			}

			results := make(chan result, workers)

			for i := 0; i < workers; i++ {
				go func(id int) {
					holderID := fmt.Sprintf("holder-%d", id)
					res := result{holderID: holderID}

					deadline := time.After(duration)
					for {
						select {
						case <-deadline:
							results <- res
							return
						default:
						}

						rec, err := b.Acquire(ctx, "contested", holderID, 5*time.Second)
						if err != nil {
							continue
						}

						state := []byte(fmt.Sprintf("state-from-%s", holderID))
						if err := b.Checkpoint(ctx, rec, state, 5*time.Second); err != nil {
							continue
						}

						cp, err := b.ReadCheckpoint(ctx, rec)
						if err != nil {
							continue
						}
						if string(cp.State) != string(state) {
							res.splitBrain = true
							results <- res
							return
						}

						_ = b.Release(ctx, rec, backend.ExitFinished)
					}
				}(i)
			}

			for i := 0; i < workers; i++ {
				r := <-results
				Expect(r.splitBrain).To(BeFalse(), "split-brain detected for %s", r.holderID)
			}
		})
	})

	// ===== Checkpoint Latency (P-3) =====
	Describe("P-3: Checkpoint latency", func() {
		It("p99 ≤ 50 ms over 1000 checkpoints", func() {
			rec, err := b.Acquire(ctx, "latency-test", "holder", 60*time.Second)
			Expect(err).NotTo(HaveOccurred())

			const count = 1000
			durations := make([]time.Duration, count)

			for i := 0; i < count; i++ {
				state := []byte(fmt.Sprintf("checkpoint-%d", i))
				start := time.Now()
				err := b.Checkpoint(ctx, rec, state, 60*time.Second)
				durations[i] = time.Since(start)
				Expect(err).NotTo(HaveOccurred())
			}

			// Sort for percentile.
			sortDurations(durations)
			p99 := durations[int(float64(count)*0.99)]

			GinkgoWriter.Printf("Checkpoint latency: p50=%v p99=%v max=%v\n",
				durations[count/2], p99, durations[count-1])

			Expect(p99).To(BeNumerically("<=", 50*time.Millisecond),
				"p99 checkpoint latency %v exceeds 50ms", p99)
		})
	})

	// ===== Write Amplification (P-4) =====
	Describe("P-4: Write amplification", func() {
		It("documents etcd round-trips per method using Grant + CAS + Revoke", func() {
			GinkgoWriter.Println("Write amplification per Acquire call:")
			GinkgoWriter.Println("  1 read txn (fence + record)")
			GinkgoWriter.Println("  1 lease Grant")
			GinkgoWriter.Println("  1 write txn (Put fence + Put live + Put record)")
			GinkgoWriter.Println("  Total: 3 round-trips (+ 1 Revoke if reacquiring old lease)")
			GinkgoWriter.Println("  With expired TTL: + 1 Revoke(new) = 4-5")
			GinkgoWriter.Println("")
			GinkgoWriter.Println("Write amplification per Checkpoint call:")
			GinkgoWriter.Println("  1 read txn (fence CAS + record read)")
			GinkgoWriter.Println("  1 lease Grant")
			GinkgoWriter.Println("  1 write txn (Put record + Put live)")
			GinkgoWriter.Println("  1 Revoke (old lease)")
			GinkgoWriter.Println("  Total: 4 round-trips")
			GinkgoWriter.Println("  With expired TTL: + 1 Revoke(new) = 5")
			GinkgoWriter.Println("")
			GinkgoWriter.Println("Write amplification per Renew call:")
			GinkgoWriter.Println("  1 read txn (fence CAS + live key read)")
			GinkgoWriter.Println("  1 lease Grant")
			GinkgoWriter.Println("  1 write txn (Put live)")
			GinkgoWriter.Println("  1 Revoke (old lease)")
			GinkgoWriter.Println("  Total: 4 round-trips")
			GinkgoWriter.Println("  With expired TTL: + 1 Revoke(new) = 5")
		})
	})
})

func sortDurations(d []time.Duration) {
	n := len(d)
	for i := 1; i < n; i++ {
		key := d[i]
		j := i - 1
		for j >= 0 && d[j] > key {
			d[j+1] = d[j]
			j--
		}
		d[j+1] = key
	}
}
