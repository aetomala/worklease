package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
	"github.com/aetomala/worklease/backend/etcd"
	"github.com/aetomala/worklease/backend/memory"
	"github.com/aetomala/worklease/backend/postgres"
)

func TestIntegration(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Integration Suite")
}

// envPostgresDriver names the environment variable that selects the
// database/sql driver the PostgreSQL specs open: "postgres" for
// github.com/lib/pq (the default when unset) or "pgx" for
// github.com/jackc/pgx/v5/stdlib.
const envPostgresDriver = "WORKLEASE_TEST_POSTGRES_DRIVER"

// The postgresDriver function returns the driver name from envPostgresDriver,
// "postgres" when it is unset, and fails the suite on any other value.
func postgresDriver() string {
	switch d := os.Getenv(envPostgresDriver); d {
	case "", "postgres":
		return "postgres"
	case "pgx":
		return "pgx"
	default:
		Fail(envPostgresDriver + " must be postgres or pgx, got " + d)
		return ""
	}
}

// Integration suite constants: the PostgreSQL schema the suite runs in, the
// canonical DDL it applies, and the environment variables that select and
// require the PostgreSQL run.
const (
	integrationSchema  = "worklease_integration"
	schemaPath         = "../backend/postgres/schema.sql"
	envPostgresDSN     = "WORKLEASE_TEST_POSTGRES_DSN"
	envRequirePostgres = "WORKLEASE_REQUIRE_POSTGRES"
)

// Harness names, used as the top-level Describe titles, and the messages for a
// missing PostgreSQL DSN.
const (
	harnessNameMemory   = "memory backend"
	harnessNamePostgres = "postgres backend"
	msgSkipPostgres     = "WORKLEASE_TEST_POSTGRES_DSN not set — skipping postgres integration specs"
	msgRequirePostgres  = "WORKLEASE_REQUIRE_POSTGRES is set but WORKLEASE_TEST_POSTGRES_DSN is not"
)

// The etcd environment variables, the harness name, and the messages for
// missing etcd endpoints.
const (
	envEtcdEndpoints = "WORKLEASE_TEST_ETCD_ENDPOINTS"
	envRequireEtcd   = "WORKLEASE_REQUIRE_ETCD"
	harnessNameEtcd  = "etcd backend"
	msgSkipEtcd      = "WORKLEASE_TEST_ETCD_ENDPOINTS not set — skipping etcd integration specs"
	msgRequireEtcd   = "WORKLEASE_REQUIRE_ETCD is set but WORKLEASE_TEST_ETCD_ENDPOINTS is not"
)

// SQL the PostgreSQL harness runs. The search_path of every pooled
// connection is integrationSchema, so none of these touch other schemas.
const (
	queryCreateSchema = "CREATE SCHEMA IF NOT EXISTS " + integrationSchema
	queryResetSchema  = "DROP TABLE IF EXISTS worklease_leases;"
	queryExpireLease  = "UPDATE worklease_leases SET expires_at = NOW() - INTERVAL '1 second' WHERE work_id = $1"
)

// The testEnv type is one spec's backend and a function that expires a held
// lease in it.
type testEnv struct {
	backend backend.Backend
	expire  func(workID string)
}

// The harness type names a backend and builds a fresh testEnv for each spec.
// The optional beforeEach runs before every spec registered for the harness.
type harness struct {
	name       string
	newEnv     func() testEnv
	beforeEach func()
}

// The runIntegration function registers every integration spec against h, in
// a top-level container titled h.name.
func runIntegration(h harness) bool {
	return Describe(h.name, func() {
		if h.beforeEach != nil {
			BeforeEach(h.beforeEach)
		}
		leaderSpecs(h)
		poolSpecs(h)
		workerSpecs(h)
	})
}

var _ = runIntegration(memoryHarness())

var _ = runIntegration(postgresHarness())

var _ = runIntegration(etcdHarness())

// The memoryHarness function returns the harness named "memory backend".
func memoryHarness() harness {
	return harness{
		name: harnessNameMemory,
		newEnv: func() testEnv {
			clk := &offsetClock{}
			return testEnv{
				backend: memory.New(memory.WithClock(clk)),
				expire:  func(string) { clk.advance(time.Hour) },
			}
		},
	}
}

// The postgresHarness function returns the harness named "postgres backend".
// It reads pgDB and schemaSQL when a spec runs, not when it is called.
func postgresHarness() harness {
	return harness{
		name: harnessNamePostgres,
		newEnv: func() testEnv {
			_, err := pgDB.Exec(queryResetSchema)
			Expect(err).NotTo(HaveOccurred())
			_, err = pgDB.Exec(string(schemaSQL))
			Expect(err).NotTo(HaveOccurred())
			b, err := postgres.New(pgDB)
			Expect(err).NotTo(HaveOccurred())
			return testEnv{
				backend: b,
				expire: func(workID string) {
					res, err := pgDB.Exec(queryExpireLease, workID)
					Expect(err).NotTo(HaveOccurred())
					Expect(res.RowsAffected()).To(Equal(int64(1)))
				},
			}
		},
		beforeEach: func() {
			if pgDB == nil {
				Skip(msgSkipPostgres)
			}
		},
	}
}

// The etcdHarness function returns the harness named "etcd backend". Each spec
// gets its own client and a fresh prefix under "integration/". The expire
// function revokes the etcd lease that holds the live key, which deletes the key
// as its expiry would.
func etcdHarness() harness {
	var client *clientv3.Client
	return harness{
		name: harnessNameEtcd,
		newEnv: func() testEnv {
			prefix := fmt.Sprintf("integration/%d-%d/", os.Getpid(), time.Now().UnixNano())
			b, err := etcd.New(client, etcd.WithPrefix(prefix))
			Expect(err).NotTo(HaveOccurred())
			return testEnv{
				backend: b,
				expire: func(workID string) {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					live, err := client.Get(ctx, prefix+"live/"+workID)
					Expect(err).NotTo(HaveOccurred())
					Expect(live.Kvs).To(HaveLen(1))
					_, err = client.Revoke(ctx, clientv3.LeaseID(live.Kvs[0].Lease))
					Expect(err).NotTo(HaveOccurred())
				},
			}
		},
		beforeEach: func() {
			endpoints := os.Getenv(envEtcdEndpoints)
			if endpoints == "" {
				if os.Getenv(envRequireEtcd) != "" {
					Fail(msgRequireEtcd)
				}
				Skip(msgSkipEtcd)
			}
			var err error
			client, err = clientv3.New(clientv3.Config{
				Endpoints:   strings.Split(endpoints, ","),
				DialTimeout: 5 * time.Second,
			})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(client.Close)
		},
	}
}

// Package-level PostgreSQL state, set by BeforeSuite. The pgDB variable is nil
// when no DSN is configured.
var (
	pgDB      *sql.DB
	schemaSQL []byte
)

var _ = BeforeSuite(func() {
	dsn := os.Getenv(envPostgresDSN)
	if dsn == "" {
		if os.Getenv(envRequirePostgres) != "" {
			Fail(msgRequirePostgres)
		}
		return
	}

	admin, err := sql.Open(postgresDriver(), dsn)
	Expect(err).NotTo(HaveOccurred())
	Expect(admin.Ping()).To(Succeed())
	_, err = admin.Exec(queryCreateSchema)
	Expect(err).NotTo(HaveOccurred())
	Expect(admin.Close()).To(Succeed())

	dsn2, err := dsnWithSearchPath(dsn)
	Expect(err).NotTo(HaveOccurred())
	pgDB, err = sql.Open(postgresDriver(), dsn2)
	Expect(err).NotTo(HaveOccurred())
	Expect(pgDB.Ping()).To(Succeed())

	schemaSQL, err = os.ReadFile(schemaPath)
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if pgDB != nil {
		Expect(pgDB.Close()).To(Succeed())
	}
})

// The offsetClock type is a memory.Clock that follows real time plus an
// offset. The advance method moves the offset forward.
type offsetClock struct {
	mu     sync.Mutex
	offset time.Duration
}

func (c *offsetClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.offset)
}

func (c *offsetClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset += d
}

// The dsnWithSearchPath function returns dsn in key/value form with
// search_path set to integrationSchema.
func dsnWithSearchPath(dsn string) (string, error) {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		kv, err := pq.ParseURL(dsn)
		if err != nil {
			return "", err
		}
		dsn = kv
	}
	return dsn + " search_path=" + integrationSchema, nil
}
