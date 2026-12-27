package etcd_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/aetomala/worklease/backend"
	wletcd "github.com/aetomala/worklease/backend/etcd"
)

// Full gRPC method names, as the interceptor sees them.
const (
	methodRange  = "/etcdserverpb.KV/Range"
	methodRevoke = "/etcdserverpb.Lease/LeaseRevoke"
)

// The faults type is a gRPC interceptor state for one client. The fields from
// beforeWrite to replyError are faults: each is used once and then cleared, so
// it affects one request. The fields after them record the client's requests and
// their results.
type faults struct {
	mu           sync.Mutex
	beforeWrite  func()             // Runs before the next transaction that puts or deletes a key is sent
	beforeRevoke func()             // Runs before the next lease revoke is sent
	onReply      func()             // Runs after the next such transaction commits, before its reply is returned
	held         chan func() bool   // Receives the next such transaction in place of the server; the call then waits for its context to end
	replyError   error              // Replaces the reply of the next such transaction that commits
	counts       map[string]int     // Requests by full gRPC method name
	granted      []clientv3.LeaseID // Leases granted through this client, in order
	revokeLeft   time.Duration      // Time left on the context of the last lease revoke
}

// Errors for replyError. The client returns errLostReply to its caller and
// sends the request again on errResend.
var (
	errLostReply = status.Error(codes.Unavailable, "etcdserver: request timed out")
	errResend    = status.Error(codes.DeadlineExceeded, "context deadline exceeded")
)

// The newFaultyBackend function returns a backend on its own client, the client,
// the backend's prefix, and the faults that act on that client. The prefix is
// unique per call and per process. It registers the cleanup that closes the client.
func newFaultyBackend() (b backend.Backend, client *clientv3.Client, prefix string, f *faults) {
	f = &faults{counts: make(map[string]int)}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   etcdClient.Endpoints(),
		DialTimeout: 5 * time.Second,
		// A chained interceptor runs inside the client's own retry, so it sees
		// every copy of a request. WithUnaryInterceptor would replace the retry.
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(f.intercept)},
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(client.Close)

	prefix = fmt.Sprintf("%sfaults/%d/", processPrefix, atomic.AddUint64(&specCounter, 1))
	b, err = wletcd.New(client, wletcd.WithPrefix(prefix))
	Expect(err).NotTo(HaveOccurred())
	return b, client, prefix, f
}

// The intercept method counts the request, applies the faults that are set, and
// records granted leases.
func (f *faults) intercept(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	f.mu.Lock()
	f.counts[method]++
	f.mu.Unlock()

	write := isWrite(req)
	if write {
		f.run(&f.beforeWrite)
		f.mu.Lock()
		held := f.held
		f.held = nil
		f.mu.Unlock()
		if held != nil {
			held <- func() bool {
				var late etcdserverpb.TxnResponse
				err := invoke(context.Background(), method, req, &late, conn, opts...)
				return err == nil && late.Succeeded
			}
			<-ctx.Done()
			return ctx.Err()
		}
	}
	if method == methodRevoke {
		if deadline, ok := ctx.Deadline(); ok {
			f.mu.Lock()
			f.revokeLeft = time.Until(deadline)
			f.mu.Unlock()
		}
		f.run(&f.beforeRevoke)
	}

	if err := invoke(ctx, method, req, reply, conn, opts...); err != nil {
		return err
	}

	switch r := reply.(type) {
	case *etcdserverpb.LeaseGrantResponse:
		f.mu.Lock()
		f.granted = append(f.granted, clientv3.LeaseID(r.ID))
		f.mu.Unlock()
	case *etcdserverpb.TxnResponse:
		if write && r.Succeeded {
			f.run(&f.onReply)
			f.mu.Lock()
			defer f.mu.Unlock()
			err := f.replyError
			f.replyError = nil
			return err
		}
	}
	return nil
}

// The run method clears *hook and then calls it, so a request that the hook
// itself sends does not run it again. It does nothing if no hook is set.
func (f *faults) run(hook *func()) {
	f.mu.Lock()
	h := *hook
	*hook = nil
	f.mu.Unlock()
	if h != nil {
		h()
	}
}

// The unused method returns the names of the faults that are set but have not
// acted on a request yet.
func (f *faults) unused() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var names []string
	if f.beforeWrite != nil {
		names = append(names, "beforeWrite")
	}
	if f.beforeRevoke != nil {
		names = append(names, "beforeRevoke")
	}
	if f.onReply != nil {
		names = append(names, "onReply")
	}
	if f.held != nil {
		names = append(names, "held")
	}
	if f.replyError != nil {
		names = append(names, "replyError")
	}
	return names
}

// The isWrite function reports whether req is a transaction that puts or
// deletes a key when its conditions hold.
func isWrite(req any) bool {
	txn, ok := req.(*etcdserverpb.TxnRequest)
	if !ok {
		return false
	}
	for _, op := range txn.Success {
		if op.GetRequestPut() != nil || op.GetRequestDeleteRange() != nil {
			return true
		}
	}
	return false
}
