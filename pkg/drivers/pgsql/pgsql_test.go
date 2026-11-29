package pgsql

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
)

// TestCreateOnFilledRevision requires a database server, and is skipped unless
// KINE_ENDPOINT is set to a postgres endpoint. It uses its own database.
func TestCreateOnFilledRevision(t *testing.T) {
	endpoint := os.Getenv("KINE_ENDPOINT")
	if !strings.HasPrefix(endpoint, "postgres://") {
		t.Skip("KINE_ENDPOINT is not set to a postgres endpoint")
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("kine_test_%d", time.Now().UnixNano())
	u.Path = "/" + name
	t.Cleanup(func() {
		if _, err := admin.Exec(`DROP DATABASE IF EXISTS "` + name + `"`); err != nil {
			t.Logf("failed to drop database %s: %v", name, err)
		}
		admin.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	_, backend, err := New(ctx, wg, &drivers.Config{
		DataSourceName:   strings.TrimPrefix(u.String(), "postgres://"),
		CompactBatchSize: 1000,
		CompactTimeout:   5 * time.Second,
		PollInterval:     time.Second,
		PollBatchSize:    500,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Start(ctx); err != nil {
		t.Fatal(err)
	}

	// The poll loop fills a revision that it has not seen in time with a placeholder
	// row. If the insert that reserved the revision has not written its row yet, it
	// finds the revision taken. Take the next revision here to do the same.
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.ExecContext(ctx, `
		INSERT INTO kine(id, name, created, deleted, create_revision, prev_revision, lease)
		SELECT last_value + 1, 'gap-' || (last_value + 1), 0, 1, 0, 0, 0 FROM kine_id_seq`); err != nil {
		t.Fatal(err)
	}

	rev, err := backend.Create(ctx, "/test/key", []byte("value"), 0)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}
	_, kv, err := backend.Get(ctx, "/test/key", 0, false)
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if kv == nil {
		t.Fatalf("create returned revision %d without error, but the key does not exist", rev)
	}
	if kv.ModRevision != rev || string(kv.Value) != "value" {
		t.Errorf("created at revision %d, but got revision %d with value %q", rev, kv.ModRevision, kv.Value)
	}
}
