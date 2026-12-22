package etcd_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clientv3 "go.etcd.io/etcd/client/v3"
)

var etcdClient *clientv3.Client

func TestEtcd(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "etcd Backend Suite")
}

var _ = BeforeSuite(func() {
	endpoints := os.Getenv("WORKLEASE_TEST_ETCD_ENDPOINTS")
	if endpoints == "" {
		if os.Getenv("WORKLEASE_REQUIRE_ETCD") != "" {
			Fail("WORKLEASE_REQUIRE_ETCD is set but WORKLEASE_TEST_ETCD_ENDPOINTS is not")
		}
		Skip("WORKLEASE_TEST_ETCD_ENDPOINTS not set — skipping etcd integration tests")
	}
	var err error
	etcdClient, err = clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(endpoints, ","),
		DialTimeout: 5 * time.Second,
	})
	Expect(err).NotTo(HaveOccurred())

	// Verify connectivity.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = etcdClient.Status(ctx, strings.Split(endpoints, ",")[0])
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if etcdClient != nil {
		etcdClient.Close()
	}
})
