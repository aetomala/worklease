// Package etcd implements the worklease Backend on etcd.
//
// The caller creates the client, passes it to New and closes it. TLS,
// authentication, timeouts and keepalive are set on the client. etcd starts
// without TLS and without authentication. In production, turn both on in the
// cluster first, and then set them on the client: a user name and password alone
// protect nothing while the cluster has authentication off. The user needs read
// and write permission on the prefix and no other. Traces and RPC
// metrics attach to it through gRPC interceptors. Add them with
// grpc.WithChainUnaryInterceptor in the client's DialOptions:
// grpc.WithUnaryInterceptor replaces the interceptor the etcd client uses to
// retry requests and to refresh authentication tokens.
//
//	client, err := clientv3.New(clientv3.Config{
//		Endpoints:            []string{"localhost:2379"},
//		DialTimeout:          5 * time.Second,
//		DialKeepAliveTime:    10 * time.Second,
//		DialKeepAliveTimeout: 3 * time.Second,
//	})
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	b, err := etcd.New(client, etcd.WithPrefix("worklease/billing/"))
//
// Set both keepalive values. Without them the client does not notice a node that
// stops answering while its connections stay open, such as a paused machine. It
// keeps sending that node its share of the requests, and renewals get stuck
// until the lease is lost. The values above drop such a connection after about
// 13 seconds. A TTL below 30 seconds also needs fast storage and a limit per
// request; the module's README has an example.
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
// above that, unless the client limits each request.
// A TTL is rounded up to whole seconds, and the server raises a short one to a
// minimum set by its election timeout, 2 seconds with default settings.
//
// # Limits
//
// The server's request limit bounds the size of a checkpoint. With default
// settings that is just under 1.5 MiB. While the cluster has no leader, a call
// without a deadline can keep trying for minutes. A write that was sent before
// the deadline can still arrive after it. A late Checkpoint takes effect only if
// nothing else was written for the work ID in the meantime.
//
// # Operating the cluster
//
// Turn on automatic compaction, because every checkpoint and renewal adds
// history. Restore snapshots with --bump-revision and --mark-compacted: fencing
// tokens are cluster revisions, and a plain restore can issue them again.
package etcd
