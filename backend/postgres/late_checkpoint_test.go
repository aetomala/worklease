package postgres_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/worklease/backend"
	wlpostgres "github.com/aetomala/worklease/backend/postgres"
)

// The checkpointFaults type opens connections of the suite's driver and changes
// what happens to the next statement that stores a checkpoint. Each fault is
// cleared before it acts.
type checkpointFaults struct {
	base driver.Driver
	dsn  string

	mu     sync.Mutex
	writes int                              // Statements that store a checkpoint
	before func()                           // Runs before the next one is sent
	hold   func(send func() (int64, error)) // Gets the next one instead of the server
	resend func()                           // Runs after the next one, which then reports a bad connection
}

func (f *checkpointFaults) Driver() driver.Driver { return f.base }

func (f *checkpointFaults) Connect(context.Context) (driver.Conn, error) {
	c, err := f.base.Open(f.dsn)
	if err != nil {
		return nil, err
	}
	return &faultConn{Conn: c, f: f}, nil
}

func (f *checkpointFaults) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writes
}

type faultConn struct {
	driver.Conn
	f *checkpointFaults
}

func (c *faultConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}

func (c *faultConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	exec := c.Conn.(driver.ExecerContext).ExecContext
	if !strings.Contains(q, "SET checkpoint") {
		return exec(ctx, q, args)
	}
	c.f.mu.Lock()
	c.f.writes++
	before, hold, resend := c.f.before, c.f.hold, c.f.resend
	c.f.before, c.f.hold, c.f.resend = nil, nil, nil
	c.f.mu.Unlock()

	if before != nil {
		before()
	}
	if hold != nil {
		hold(func() (int64, error) {
			late, err := c.f.base.Open(c.f.dsn)
			if err != nil {
				return 0, err
			}
			defer late.Close()
			result, err := late.(driver.ExecerContext).ExecContext(context.Background(), q, args)
			if err != nil {
				return 0, err
			}
			return result.RowsAffected()
		})
		<-ctx.Done()
		return nil, ctx.Err()
	}
	result, err := exec(ctx, q, args)
	if resend != nil {
		resend()
		return nil, driver.ErrBadConn
	}
	return result, err
}

var _ = Describe("a Checkpoint whose write is late, repeated or overtaken (#171)", func() {
	var (
		ctx    context.Context
		faults *checkpointFaults
		b      backend.Backend // Its writes go through faults
		other  backend.Backend // Without faults, for calls made inside a fault
		rec    backend.LeaseRecord
	)

	BeforeEach(func() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		DeferCleanup(cancel)
		other = newCleanBackend()
		faults = &checkpointFaults{base: db.Driver(), dsn: os.Getenv("WORKLEASE_TEST_POSTGRES_DSN")}
		fdb := sql.OpenDB(faults)
		DeferCleanup(fdb.Close)
		var err error
		b, err = wlpostgres.New(fdb)
		Expect(err).NotTo(HaveOccurred())
		rec, err = b.Acquire(ctx, "w", "a", time.Minute)
		Expect(err).NotTo(HaveOccurred())
		Expect(b.Checkpoint(ctx, rec, []byte("first"), time.Minute)).To(Succeed())
		faults.writes = 0
	})

	stored := func() string {
		GinkgoHelper()
		var state []byte
		Expect(db.QueryRowContext(ctx, "SELECT checkpoint FROM worklease_leases WHERE work_id = 'w'").Scan(&state)).To(Succeed())
		return string(state)
	}
	expectHeld := func() {
		GinkgoHelper()
		_, err := other.Acquire(ctx, "w", "b", time.Minute)
		Expect(err).To(MatchError(backend.ErrLeaseHeld))
	}

	Context("when the write arrives after the call returned", func() {
		var send func() (int64, error)

		BeforeEach(func() {
			held := make(chan func() (int64, error), 1)
			faults.hold = func(send func() (int64, error)) { held <- send }
			short, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			Expect(b.Checkpoint(short, rec, []byte("late"), time.Minute)).To(MatchError(context.DeadlineExceeded))
			Expect(held).To(Receive(&send), "the deadline passed before the write was sent")
		})

		It("does not replace a newer checkpoint", func() {
			Expect(b.Checkpoint(ctx, rec, []byte("newer"), time.Minute)).To(Succeed())
			Expect(send()).To(BeZero())
			Expect(stored()).To(Equal("newer"))
		})

		It("changes nothing when a renewal was written since", func() {
			Expect(b.Renew(ctx, rec, time.Minute)).To(Succeed())
			Expect(send()).To(BeZero())
			Expect(stored()).To(Equal("first"))
		})

		It("takes effect when nothing was written since", func() {
			Expect(send()).To(Equal(int64(1)))
			Expect(stored()).To(Equal("late"))
		})
	})

	Context("when another call writes between its read and its write", func() {
		checkpoint := func(call func()) error {
			faults.before = call
			return b.Checkpoint(ctx, rec, []byte("outer"), time.Minute)
		}

		It("succeeds on the next pass after a Renew", func() {
			Expect(checkpoint(func() { Expect(other.Renew(ctx, rec, time.Minute)).To(Succeed()) })).To(Succeed())
			Expect(faults.count()).To(Equal(2))
			Expect(stored()).To(Equal("outer"))
			expectHeld()
		})

		It("stores the state of the Checkpoint that commits last", func() {
			Expect(checkpoint(func() {
				Expect(other.Checkpoint(ctx, rec, []byte("inner"), time.Minute)).To(Succeed())
			})).To(Succeed())
			Expect(faults.count()).To(Equal(2))
			Expect(stored()).To(Equal("outer"))
			expectHeld()
		})

		It("succeeds on the third pass when two other calls came first", func() {
			renew := func() { Expect(other.Renew(ctx, rec, time.Minute)).To(Succeed()) }
			Expect(checkpoint(func() {
				renew()
				faults.before = renew
			})).To(Succeed())
			Expect(faults.count()).To(Equal(3))
			Expect(stored()).To(Equal("outer"))
			expectHeld()
		})

		It("returns ErrLeaseExpired after a Release and leaves the state", func() {
			Expect(checkpoint(func() {
				Expect(other.Release(ctx, rec, backend.ExitFinished)).To(Succeed())
			})).To(MatchError(backend.ErrLeaseExpired))
			Expect(stored()).To(Equal("first"))
		})

		It("returns ErrFenced after a Forget", func() {
			Expect(checkpoint(func() { Expect(other.Forget(ctx, rec)).To(Succeed()) })).To(MatchError(backend.ErrFenced))
			var rows int
			Expect(db.QueryRowContext(ctx, "SELECT count(*) FROM worklease_leases").Scan(&rows)).To(Succeed())
			Expect(rows).To(BeZero())
		})

		It("returns ErrFenced after a successor acquired and leaves the state", func() {
			Expect(checkpoint(func() {
				Expect(other.Release(ctx, rec, backend.ExitFinished)).To(Succeed())
				_, err := other.Acquire(ctx, "w", "b", time.Minute)
				Expect(err).NotTo(HaveOccurred())
			})).To(MatchError(backend.ErrFenced))
			Expect(stored()).To(Equal("first"))
		})
	})

	Context("when the write is sent again after it took effect", func() {
		It("succeeds and stores the state", func() {
			faults.resend = func() {}
			Expect(b.Checkpoint(ctx, rec, []byte("sent"), time.Minute)).To(Succeed())
			Expect(faults.count()).To(Equal(3)) // The first copy, the second copy, the next pass
			Expect(stored()).To(Equal("sent"))
			expectHeld()
		})

		It("returns ErrLeaseExpired after a Release in between, and the successor reads the state", func() {
			faults.resend = func() { Expect(other.Release(ctx, rec, backend.ExitFinished)).To(Succeed()) }
			Expect(b.Checkpoint(ctx, rec, []byte("sent"), time.Minute)).To(MatchError(backend.ErrLeaseExpired))
			successor, err := other.Acquire(ctx, "w", "b", time.Minute)
			Expect(err).NotTo(HaveOccurred())
			Expect(other.ReadCheckpoint(ctx, successor)).To(Equal(backend.Checkpoint{
				State: []byte("sent"), PrevExit: backend.ExitFinished, PrevHolderID: "a",
			}))
		})
	})

	It("returns an error instead of trying forever when the database refuses the update", func() {
		_, err := db.ExecContext(ctx, `
CREATE OR REPLACE FUNCTION worklease_skip_update() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END';
CREATE TRIGGER worklease_skip_update BEFORE UPDATE ON worklease_leases
FOR EACH ROW EXECUTE FUNCTION worklease_skip_update()`)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_, err := db.Exec("DROP FUNCTION worklease_skip_update() CASCADE")
			Expect(err).NotTo(HaveOccurred())
		})
		err = b.Checkpoint(ctx, rec, []byte("skipped"), time.Minute)
		Expect(err).To(MatchError(ContainSubstring("changed no row")))
		Expect(err).NotTo(MatchError(backend.ErrFenced))
		Expect(err).NotTo(MatchError(backend.ErrLeaseExpired))
		Expect(faults.count()).To(Equal(1))
	})
})
