// Package etcd implements the worklease Backend on etcd.
//
// The caller creates the client, passes it to New and closes it. TLS,
// authentication, timeouts and keepalive are set on the client. Traces and RPC
// metrics attach to it through gRPC interceptors. Add them with
// grpc.WithChainUnaryInterceptor in the client's DialOptions:
// grpc.WithUnaryInterceptor replaces the interceptor the etcd client uses to
// retry requests and to refresh authentication tokens.
//
//	client, err := clientv3.New(clientv3.Config{
//		Endpoints:   []string{"localhost:2379"},
//		DialTimeout: 5 * time.Second,
//	})
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	b, err := etcd.New(client, etcd.WithPrefix("worklease/billing/"))
//
// # Keys
//
// Each work ID has up to six keys under the prefix. A lease is held exactly
// while its live key exists; etcd deletes that key when the lease expires. The
// other keys stay, so a successor can read the checkpoint and how the previous
// holder exited. Processes that use the same prefix on the same cluster share
// leases, so unrelated applications need different prefixes. One prefix may
// extend another unless the next part is a key name: fence/, live/, exit/,
// prev/, state/ or updated/.
//
// # Choosing a TTL
//
// A request in flight when the etcd leader fails can take the server's request
// timeout to fail: 5 seconds plus twice the election timeout, 7 seconds with
// default settings. A renewal can take longer than one request timeout, because
// it may wait for the election first; in tests with default settings it took up
// to 17 seconds on a busy machine. Keep the TTL minus the renewal interval well
// above that.
// A TTL is rounded up to whole seconds, and the server raises a short one to a
// minimum set by its election timeout, 2 seconds with default settings.
//
// # Limits
//
// The server's request limit bounds the size of a checkpoint. With default
// settings that is just under 1.5 MiB. While the cluster has no leader, a call
// without a deadline can keep trying for minutes.
//
// # Operating the cluster
//
// Turn on automatic compaction, because every checkpoint and renewal adds
// history. Restore snapshots with --bump-revision and --mark-compacted: fencing
// tokens are cluster revisions, and a plain restore can issue them again.
package etcd
