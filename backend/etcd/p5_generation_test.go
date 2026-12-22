package etcd_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
	wletcd "github.com/aetomala/worklease/backend/etcd"
)

func testdataDir() string {
	_, thisFile, _, _ := runtime.Caller(0)
	return filepath.Dir(thisFile)
}

var _ = Describe("P-5: Generation number round-trip across snapshot/restore", func() {
	It("new tokens exceed all pre-restore tokens after --bump-revision 1000", func() {
		if os.Getenv("WORKLEASE_TEST_P5") == "" {
			Skip("WORKLEASE_TEST_P5 not set — skipping generation number test (requires Docker admin)")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		endpoints := os.Getenv("WORKLEASE_TEST_ETCD_ENDPOINTS")

		// ===== STEP 1: Acquire Several Leases to Establish Baseline Tokens =====
		n := atomic.AddUint64(&specCounter, 1)
		prefix := fmt.Sprintf("p5/%d/", n)

		b, err := wletcd.New(etcdClient, wletcd.WithPrefix(prefix))
		Expect(err).NotTo(HaveOccurred())

		var maxTokenBefore uint64
		for i := 0; i < 10; i++ {
			rec, err := b.Acquire(ctx, fmt.Sprintf("gen-work-%d", i), "holder", 30*time.Second)
			Expect(err).NotTo(HaveOccurred())
			if rec.FencingToken > maxTokenBefore {
				maxTokenBefore = rec.FencingToken
			}
		}
		GinkgoWriter.Printf("Max fencing token before restore: %d\n", maxTokenBefore)

		// ===== STEP 2: Snapshot =====
		homeDir, err := os.UserHomeDir()
		Expect(err).NotTo(HaveOccurred())
		workDir, err := os.MkdirTemp(homeDir, "worklease-p5-*")
		Expect(err).NotTo(HaveOccurred())
		defer os.RemoveAll(workDir)

		run := func(name string, args ...string) (string, error) {
			cmd := exec.CommandContext(ctx, args[0], args[1:]...)
			out, err := cmd.CombinedOutput()
			GinkgoWriter.Printf("%s: %s\n", name, strings.TrimSpace(string(out)))
			return string(out), err
		}

		_, err = run("snapshot-save",
			"docker", "exec", "worklease-etcd1",
			"etcdctl", "snapshot", "save", "/tmp/snapshot.db")
		Expect(err).NotTo(HaveOccurred())

		snapPath := filepath.Join(workDir, "snapshot.db")
		_, err = run("snapshot-cp",
			"docker", "cp", "worklease-etcd1:/tmp/snapshot.db", snapPath)
		Expect(err).NotTo(HaveOccurred())

		// ===== STEP 3: Stop and Remove Cluster =====
		composePath := filepath.Join(testdataDir(), "docker-compose.yml")
		var restoreComposePath string

		DeferCleanup(func() {
			if restoreComposePath != "" {
				run("compose-down-restored",
					"docker-compose", "-f", restoreComposePath, "down")
			}
			run("compose-up-original",
				"docker-compose", "-f", composePath,
				"up", "-d")
		})

		_, err = run("compose-down",
			"docker-compose", "-f", composePath,
			"down")
		Expect(err).NotTo(HaveOccurred())

		// ===== STEP 4: Restore Each Node with --bump-revision 1000 =====
		for _, name := range []string{"etcd1", "etcd2", "etcd3"} {
			dataDir := filepath.Join(workDir, name+".data")

			// Mount the workDir as /work so the snapshot file is accessible.
			_, err = run("restore-"+name,
				"docker", "run", "--rm",
				"--mount", fmt.Sprintf("type=bind,source=%s,target=/work", workDir),
				"quay.io/coreos/etcd:v3.5.21",
				"etcdctl", "snapshot", "restore", "/work/snapshot.db",
				"--name", name,
				"--initial-cluster", "etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380",
				"--initial-advertise-peer-urls", fmt.Sprintf("http://%s:2380", name),
				"--data-dir", fmt.Sprintf("/work/%s.data", name),
				"--bump-revision", "1000",
				"--mark-compacted",
			)
			Expect(err).NotTo(HaveOccurred(), "restore %s failed", name)

			// Verify data directory was created.
			info, err := os.Stat(dataDir)
			Expect(err).NotTo(HaveOccurred())
			Expect(info.IsDir()).To(BeTrue())
		}

		// ===== STEP 5: Start Cluster with Restored Data =====
		// Write a temporary compose file that mounts the restored data directories.
		restoreCompose := fmt.Sprintf(`services:
  etcd1:
    image: quay.io/coreos/etcd:v3.5.21
    container_name: worklease-etcd1
    volumes:
      - %s/etcd1.data:/var/etcd
    command:
      - etcd
      - --name=etcd1
      - --data-dir=/var/etcd
      - --initial-advertise-peer-urls=http://etcd1:2380
      - --listen-peer-urls=http://0.0.0.0:2380
      - --advertise-client-urls=http://etcd1:2379
      - --listen-client-urls=http://0.0.0.0:2379
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=existing
      - --initial-cluster-token=worklease-spike
    ports:
      - "2379:2379"
  etcd2:
    image: quay.io/coreos/etcd:v3.5.21
    container_name: worklease-etcd2
    volumes:
      - %s/etcd2.data:/var/etcd
    command:
      - etcd
      - --name=etcd2
      - --data-dir=/var/etcd
      - --initial-advertise-peer-urls=http://etcd2:2380
      - --listen-peer-urls=http://0.0.0.0:2380
      - --advertise-client-urls=http://etcd2:2379
      - --listen-client-urls=http://0.0.0.0:2379
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=existing
      - --initial-cluster-token=worklease-spike
    ports:
      - "2381:2379"
  etcd3:
    image: quay.io/coreos/etcd:v3.5.21
    container_name: worklease-etcd3
    volumes:
      - %s/etcd3.data:/var/etcd
    command:
      - etcd
      - --name=etcd3
      - --data-dir=/var/etcd
      - --initial-advertise-peer-urls=http://etcd3:2380
      - --listen-peer-urls=http://0.0.0.0:2380
      - --advertise-client-urls=http://etcd3:2379
      - --listen-client-urls=http://0.0.0.0:2379
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=existing
      - --initial-cluster-token=worklease-spike
    ports:
      - "2382:2379"
`, workDir, workDir, workDir)

		restoreComposePath = filepath.Join(workDir, "docker-compose.yml")
		Expect(os.WriteFile(restoreComposePath, []byte(restoreCompose), 0644)).To(Succeed())

		_, err = run("compose-up",
			"docker-compose", "-f", restoreComposePath, "up", "-d")
		Expect(err).NotTo(HaveOccurred())

		// Wait for cluster health.
		Eventually(func() error {
			checkCtx, checkCancel := context.WithTimeout(ctx, 2*time.Second)
			defer checkCancel()
			c, err := clientv3.New(clientv3.Config{
				Endpoints:   strings.Split(endpoints, ","),
				DialTimeout: 2 * time.Second,
			})
			if err != nil {
				return err
			}
			defer c.Close()
			_, err = c.Status(checkCtx, strings.Split(endpoints, ",")[0])
			return err
		}, 30*time.Second, time.Second).Should(Succeed())

		// ===== STEP 6: Verify Tokens =====
		newClient, err := clientv3.New(clientv3.Config{
			Endpoints:   strings.Split(endpoints, ","),
			DialTimeout: 5 * time.Second,
		})
		Expect(err).NotTo(HaveOccurred())
		defer newClient.Close()

		b2, err := wletcd.New(newClient, wletcd.WithPrefix(prefix+"post-restore/"))
		Expect(err).NotTo(HaveOccurred())

		rec, err := b2.Acquire(ctx, "post-restore-work", "holder", 30*time.Second)
		Expect(err).NotTo(HaveOccurred())

		GinkgoWriter.Printf("Post-restore fencing token: %d (pre-restore max: %d, expected bump: 1000)\n",
			rec.FencingToken, maxTokenBefore)
		Expect(rec.FencingToken).To(BeNumerically(">", maxTokenBefore+500),
			"post-restore token %d must exceed pre-restore max %d by at least 500 (bump was 1000)",
			rec.FencingToken, maxTokenBefore)

		_ = b2.Release(ctx, rec, backend.ExitFinished)
	})
})
