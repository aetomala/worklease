package etcd_test

import (
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/aetomala/worklease/backend"
	wletcd "github.com/aetomala/worklease/backend/etcd"
)

// TestNew checks what New accepts. The client points at a closed port, so a New
// that sent a request would not return in time.
func TestNew(t *testing.T) {
	const (
		clientRequired = "etcd: client is required"
		prefixSlash    = "etcd: prefix must end in /"
	)
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{"http://127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	for _, tc := range []struct {
		name    string
		client  *clientv3.Client
		opts    []wletcd.Option
		wantErr string // Empty when New must succeed
	}{
		{"nil client is rejected", nil, nil, clientRequired},
		{"empty prefix is rejected", client, []wletcd.Option{wletcd.WithPrefix("")}, prefixSlash},
		{"prefix without a trailing slash is rejected", client, []wletcd.Option{wletcd.WithPrefix("a")}, prefixSlash},
		{"nil client is reported before a bad prefix", nil, []wletcd.Option{wletcd.WithPrefix("a")}, clientRequired},
		{"default prefix is accepted", client, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b backend.Backend
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				b, err = wletcd.New(tc.client, tc.opts...)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("New did not return within 5 s")
			}

			if tc.wantErr == "" {
				if err != nil || b == nil {
					t.Fatalf("New() = %v, %v, want a backend and no error", b, err)
				}
				return
			}
			if err == nil || err.Error() != tc.wantErr || b != nil {
				t.Fatalf("New() = %v, %v, want no backend and %q", b, err, tc.wantErr)
			}
		})
	}
}
