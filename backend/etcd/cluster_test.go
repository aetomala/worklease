package etcd_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease"
	wletcd "github.com/aetomala/worklease/backend/etcd"
)

// The envEtcdBin constant names the environment variable that holds the path of
// the etcd binary the leader-loss spec starts its cluster from.
const envEtcdBin = "WORKLEASE_TEST_ETCD_BIN"

// The renewalGaps type is a lease observer that counts the failed renewal
// attempts and records the longest time between two points at which one lease
// was known to be healthy: its acquisition, each successful renewal, and the end
// of the load. The time after the last renewal of a lost lease is not counted.
type renewalGaps struct {
	worklease.NoopObserver
	mu      sync.Mutex
	last    map[string]time.Time // Work ID to the time of its last mark
	longest time.Duration        // Longest time between two marks of one work ID
	failed  int                  // Renewal attempts that returned an error
}

// OnRenew marks the lease when the attempt succeeded and counts it otherwise.
func (g *renewalGaps) OnRenew(_ context.Context, e worklease.RenewEvent) {
	if e.Err != nil {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.failed++
		return
	}
	g.mark(e.Token.WorkID())
}

// The mark method records that workID is healthy now, and the time since its
// last mark if that is the longest so far.
func (g *renewalGaps) mark(workID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if last, ok := g.last[workID]; ok {
		g.longest = max(g.longest, now.Sub(last))
	}
	g.last[workID] = now
}

// The startCluster function starts an etcd cluster of three nodes from the
// binary bin on free loopback ports. It returns the client URL and the process
// of each node, in the same order. It registers the cleanup that kills the
// nodes.
func startCluster(bin string) (endpoints []string, nodes []*exec.Cmd) {
	const size = 3

	// ===== STEP 1: Pick Ports =====
	// All ports stay open until the last one is known, so they are distinct.
	urls := make([]string, 0, 2*size)
	listeners := make([]net.Listener, 0, 2*size)
	for range 2 * size {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		listeners = append(listeners, l)
		urls = append(urls, "http://"+l.Addr().String())
	}
	for _, l := range listeners {
		Expect(l.Close()).To(Succeed())
	}
	endpoints, peers := urls[:size], urls[size:]

	members := make([]string, size)
	for i, peer := range peers {
		members[i] = fmt.Sprintf("n%d=%s", i, peer)
	}

	// ===== STEP 2: Register the Cleanup =====
	dir := GinkgoT().TempDir()
	DeferCleanup(func() {
		for _, node := range nodes {
			_ = node.Process.Kill()
			_ = node.Wait()
		}
	})

	// ===== STEP 3: Start the Nodes =====
	for i := range size {
		name := fmt.Sprintf("n%d", i)
		node := exec.Command(bin,
			"--name", name,
			"--data-dir", filepath.Join(dir, name),
			"--listen-client-urls", endpoints[i],
			"--advertise-client-urls", endpoints[i],
			"--listen-peer-urls", peers[i],
			"--initial-advertise-peer-urls", peers[i],
			"--initial-cluster", strings.Join(members, ","),
			"--log-level", "error",
		)
		node.Stdout, node.Stderr = GinkgoWriter, GinkgoWriter
		Expect(node.Start()).To(Succeed())
		nodes = append(nodes, node)
	}
	return endpoints, nodes
}

var _ = Describe("leader loss", func() {
	It("keeps 64 healthy leases when the leader is killed", func() {
		const (
			holders         = 64
			ttl             = 30 * time.Second
			renewEvery      = 3 * time.Second
			checkpointEvery = time.Second
			startSpread     = 3 * time.Second
			killAfter       = 12 * time.Second
			load            = 45 * time.Second // Ends after killAfter plus ttl, so a holder that cannot renew after the kill loses its lease
			rivalEvery      = 100 * time.Millisecond
			rivalDeadline   = 2 * time.Second
			livePrefix      = "worklease/live/"
			endMarker       = "end-of-load" // Written under livePrefix when the load is over
		)

		type holderResult struct {
			workID         string
			lost           error // Why the lease was lost, or nil
			checkpointErrs int   // Failed Checkpoint calls; expected while there is no leader
		}
		type rivalResult struct {
			workID   string
			acquired int // Attempts that got the lease
			held     int // Attempts refused with ErrLeaseHeld
		}
		type watchResult struct {
			deleted []string // Work IDs whose live key was deleted
			err     error
		}

		bin := os.Getenv(envEtcdBin)
		if bin == "" {
			Skip(envEtcdBin + " not set — skipping the leader-loss spec")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		// ===== STEP 1: Start the Cluster =====
		endpoints, nodes := startCluster(bin)
		newClient := func() *clientv3.Client {
			c, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(c.Close)
			return c
		}
		holderClient, rivalClient, watchClient := newClient(), newClient(), newClient()

		// The leaderNode function returns the index of the node that leads. Every
		// node must answer.
		leaderNode := func() (int, error) {
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			leader := -1
			for i, endpoint := range endpoints {
				st, err := watchClient.Status(callCtx, endpoint)
				if err != nil {
					return -1, err
				}
				if st.Leader == st.Header.MemberId {
					leader = i
				}
			}
			if leader < 0 {
				return -1, errors.New("no node reports that it is the leader")
			}
			return leader, nil
		}
		Eventually(func() error {
			_, err := leaderNode()
			return err
		}, 20*time.Second, 200*time.Millisecond).Should(Succeed())

		holderBackend, err := wletcd.New(holderClient)
		Expect(err).NotTo(HaveOccurred())
		rivalBackend, err := wletcd.New(rivalClient)
		Expect(err).NotTo(HaveOccurred())
		rival, err := worklease.New(rivalBackend, worklease.Config{TTL: ttl, HolderID: "rival"})
		Expect(err).NotTo(HaveOccurred())

		gaps := &renewalGaps{last: make(map[string]time.Time)}
		leases := make([]worklease.Lease, holders)
		for i := range holders {
			leases[i], err = worklease.New(holderBackend, worklease.Config{TTL: ttl, HolderID: fmt.Sprintf("holder-%d", i), Observer: gaps})
			Expect(err).NotTo(HaveOccurred())
		}

		// ===== STEP 2: Watch the Live Keys =====
		before, err := watchClient.Get(ctx, livePrefix, clientv3.WithPrefix())
		Expect(err).NotTo(HaveOccurred())
		Expect(before.Kvs).To(BeEmpty())
		events := watchClient.Watch(ctx, livePrefix, clientv3.WithPrefix(), clientv3.WithRev(before.Header.Revision+1))
		watched := make(chan watchResult, 1)
		go func() {
			var res watchResult
			for r := range events {
				if res.err = r.Err(); res.err != nil {
					break
				}
				for _, e := range r.Events {
					workID := strings.TrimPrefix(string(e.Kv.Key), livePrefix)
					if workID == endMarker {
						watched <- res
						return
					}
					if e.Type == clientv3.EventTypeDelete {
						res.deleted = append(res.deleted, workID)
					}
				}
			}
			res.err = errors.Join(errors.New("the watch ended before the end marker"), res.err)
			watched <- res
		}()

		// ===== STEP 3: Hold the Leases, and Try to Take Them =====
		start := time.Now()
		end := start.Add(load)
		held := make(chan holderResult, holders)
		tried := make(chan rivalResult, holders)
		for i := range holders {
			workID := fmt.Sprintf("work-%d", i)
			acquired := make(chan struct{})

			go func() {
				res := holderResult{workID: workID}
				defer func() { held <- res }()

				time.Sleep(time.Duration(i) * startSpread / holders)
				token, err := leases[i].Acquire(ctx, workID)
				close(acquired)
				if err != nil {
					res.lost = err
					return
				}
				gaps.mark(workID)

				renewCtx, stop := leases[i].StartRenewal(ctx, token, worklease.WithRenewalInterval(renewEvery))
				defer stop()
				for time.Now().Before(end) && renewCtx.Err() == nil {
					if leases[i].Checkpoint(renewCtx, token, []byte(workID)) != nil {
						res.checkpointErrs++
					}
					time.Sleep(checkpointEvery)
				}
				if renewCtx.Err() != nil {
					res.lost = context.Cause(renewCtx)
					return
				}
				gaps.mark(workID)
			}()

			go func() {
				res := rivalResult{workID: workID}
				defer func() { tried <- res }()

				<-acquired
				for time.Now().Before(end) && ctx.Err() == nil {
					callCtx, cancel := context.WithTimeout(ctx, rivalDeadline)
					_, err := rival.Acquire(callCtx, workID)
					cancel()
					switch {
					case err == nil:
						res.acquired++
					case errors.Is(err, worklease.ErrLeaseHeld):
						res.held++
					}
					time.Sleep(rivalEvery)
				}
			}()
		}

		// ===== STEP 4: Kill the Leader =====
		time.Sleep(time.Until(start.Add(killAfter)))
		leader, err := leaderNode()
		Expect(err).NotTo(HaveOccurred())
		Expect(nodes[leader].Process.Kill()).To(Succeed())

		// ===== STEP 5: Collect the Results =====
		var lost, taken, unopposed []string
		checkpointErrs := 0
		for range holders {
			h, r := <-held, <-tried
			checkpointErrs += h.checkpointErrs
			if h.lost != nil {
				lost = append(lost, fmt.Sprintf("%s: %v", h.workID, h.lost))
			}
			if r.acquired > 0 {
				taken = append(taken, r.workID)
			}
			if r.held == 0 {
				unopposed = append(unopposed, r.workID)
			}
		}
		_, err = watchClient.Put(ctx, livePrefix+endMarker, "")
		Expect(err).NotTo(HaveOccurred())
		watch := <-watched

		GinkgoWriter.Printf("longest gap between successful renewals: %v; failed renewal attempts: %d; failed checkpoints: %d\n",
			gaps.longest.Round(time.Millisecond), gaps.failed, checkpointErrs)
		Expect(lost).To(BeEmpty(), "a renewal context ended")
		Expect(watch.err).NotTo(HaveOccurred())
		Expect(watch.deleted).To(BeEmpty(), "a live key was deleted while its holder was healthy")
		Expect(taken).To(BeEmpty(), "another holder acquired a held lease")
		Expect(unopposed).To(BeEmpty(), "no attempt of the other holder was refused for these leases")
	})
})
