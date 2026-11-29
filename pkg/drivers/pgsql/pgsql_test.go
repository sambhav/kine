package pgsql

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/k3s-io/kine/pkg/drivers/generic"
	"github.com/k3s-io/kine/pkg/logstructured/sqllog"
	"github.com/k3s-io/kine/pkg/query"
)

var postgresTestOptions = query.Options{ParamCharacter: "$", Numbered: true, IntegerType: "INTEGER", ConflictPost: "ON CONFLICT DO NOTHING"}

// A temporary table shadows any existing Kine log on this connection.
func postgresReadFixture(t testing.TB) (*sql.Tx, *generic.Generic) {
	t.Helper()
	dsn := os.Getenv("KINE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set KINE_TEST_POSTGRES_DSN to run against PostgreSQL")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	dialect, err := generic.OpenDB(ctx, &wg, "pgx", stdlib.GetConnector(*config), generic.ConnectionPoolConfig{}, postgresTestOptions, nil)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := dialect.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	if _, err := tx.Exec(strings.Replace(schema[0], "CREATE TABLE IF NOT EXISTS", "CREATE TEMP TABLE", 1)); err != nil {
		t.Fatal(err)
	}
	for _, index := range schema[1:] {
		if _, err := tx.Exec(index); err != nil {
			t.Fatal(err)
		}
	}
	return tx, dialect
}

func TestPostgresRevisionReads(t *testing.T) {
	tx, _ := postgresReadFixture(t)
	_, err := tx.Exec(`INSERT INTO kine(id,name,created,deleted,create_revision,prev_revision,lease,value,old_value) VALUES
		(1,'compact_rev_key',1,0,0,2,0,NULL,NULL), (2,'a',1,0,0,0,0,'one',NULL),
		(3,'a',0,1,2,2,0,NULL,'one'), (4,'b',1,0,0,0,0,'two',NULL), (5,'a',1,0,0,3,0,'three',NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	count := query.New(countSQL("WHERE name >= ? AND name < ? AND id <= ?", true), postgresTestOptions, "CountRevision")
	for _, tc := range []struct {
		revision, want int64
	}{{1, 0}, {2, 1}, {3, 0}, {4, 1}, {5, 2}} {
		var head, compact, got int64
		if err := tx.QueryRow(count.Query, "a", "c", tc.revision, false).Scan(&head, &compact, &got); err != nil {
			t.Fatal(err)
		}
		if head != 5 || compact != 2 || got != tc.want {
			t.Fatalf("count at %d: revisions %d/%d, got %d, want %d", tc.revision, head, compact, got, tc.want)
		}
	}
	for _, tc := range []struct {
		key            string
		at, want       int64
		includeDeleted bool
		value          string
	}{
		{"a", 0, 5, false, "three"}, {"absent", 0, 0, false, ""},
		{"a", 2, 2, false, "one"}, {"a", 3, 0, false, ""},
		{"a", 4, 3, true, ""}, {"b", 3, 0, true, ""},
	} {
		for _, keysOnly := range []bool{false, true} {
			columns := generic.WithVal
			if keysOnly {
				columns = generic.Columns
			}
			filter := ""
			args := []any{tc.key}
			if tc.at != 0 {
				filter = "AND id <= ?"
				args = append(args, tc.at)
			}
			q := query.New(singleKeySQL(columns, filter), postgresTestOptions, "GetSingle")
			rows, err := tx.Query(q.Query, append(args, tc.includeDeleted)...)
			if err != nil {
				t.Fatal(err)
			}
			batch, compact, err := sqllog.RowsToEvents(rows, !keysOnly, false)
			if err != nil || batch.CurrentRev != 5 || compact != 2 {
				t.Fatalf("get %s at %d: revisions %d/%d, err %v", tc.key, tc.at, batch.CurrentRev, compact, err)
			}
			if tc.want == 0 {
				if len(batch.Events) != 0 {
					t.Fatalf("get %s at %d: expected an empty result", tc.key, tc.at)
				}
				continue
			}
			if len(batch.Events) != 1 {
				t.Fatalf("get %s at %d: got %d events", tc.key, tc.at, len(batch.Events))
			}
			ev := batch.Events[0]
			if ev.KV.ModRevision != tc.want || ev.Delete != (tc.want == 3) || (keysOnly && ev.KV.Value != nil) || (!keysOnly && string(ev.KV.Value) != tc.value) {
				t.Fatalf("get %s at %d (keysOnly=%t): unexpected event %+v, KV %+v", tc.key, tc.at, keysOnly, ev, ev.KV)
			}
		}
	}
	for _, tc := range []struct {
		predicate string
		args      []any
		limit     int64
		want      []int64
	}{
		{"id > ?", []any{2}, 2, []int64{3, 4}},
		{"id > ?", []any{5}, 1, nil},
		{"name = ? AND id > ?", []any{"a", 2}, 0, []int64{3, 5}},
		{"name >= ? AND name < ? AND id > ?", []any{"a", "c", 3}, 1, []int64{4}},
	} {
		q := query.New(afterSQL(tc.predicate), postgresTestOptions, "After").WithLimit(tc.limit)
		rows, err := tx.Query(q.Query, tc.args...)
		if err != nil {
			t.Fatal(err)
		}
		batch, compact, err := sqllog.RowsToEvents(rows, true, true)
		if err != nil {
			t.Fatal(err)
		}
		var ids []int64
		for _, event := range batch.Events {
			ids = append(ids, event.KV.ModRevision)
		}
		if !slices.Equal(ids, tc.want) || batch.CurrentRev != 5 || compact != 2 {
			t.Fatalf("%s %v: revisions %d/%d, events %v, want %v", tc.predicate, tc.args, batch.CurrentRev, compact, ids, tc.want)
		}
	}
}

func TestPostgresCompareAndAppend(t *testing.T) {
	tx, _ := postgresReadFixture(t)
	q := query.New(insertReturningSQL, postgresTestOptions, "InsertReturning")
	appendRow := func(key string, create, del int, prev int64, value string, wantWrite bool) int64 {
		t.Helper()
		var rev int64
		err := tx.QueryRow(q.Query, create<<1|del, prev, key, create, del, prev, 0, []byte(value), key, prev).Scan(&rev)
		if !wantWrite && errors.Is(err, sql.ErrNoRows) {
			return 0
		}
		if err != nil || !wantWrite || rev <= prev {
			t.Fatalf("append %s (create=%d delete=%d prev=%d): revision %d, err %v", key, create, del, prev, rev, err)
		}
		return rev
	}
	checkRow := func(id, create, prev int64, value, oldValue string, hasOldValue bool) {
		t.Helper()
		var gotCreate, gotPrev int64
		var gotValue, gotOld []byte
		if err := tx.QueryRow("SELECT create_revision, prev_revision, value, old_value FROM kine WHERE id = $1", id).
			Scan(&gotCreate, &gotPrev, &gotValue, &gotOld); err != nil {
			t.Fatal(err)
		}
		if gotCreate != create || gotPrev != prev || string(gotValue) != value || (gotOld != nil) != hasOldValue || string(gotOld) != oldValue {
			t.Fatalf("row %d: create=%d prev=%d value=%q old=%q", id, gotCreate, gotPrev, gotValue, gotOld)
		}
	}
	appendRow("a", 0, 0, 0, "update missing", false)
	first := appendRow("a", 1, 0, 0, "one", true)
	checkRow(first, 0, 0, "one", "", false)
	other := appendRow("b", 1, 0, 0, "other", true)
	appendRow("a", 0, 0, other, "wrong key", false)
	appendRow("a", 1, 0, first, "duplicate", false)
	// Existing log rows can have a NULL create_revision.
	if _, err := tx.Exec("UPDATE kine SET create_revision = NULL WHERE id = $1", first); err != nil {
		t.Fatal(err)
	}
	next := appendRow("a", 0, 0, first, "two", true)
	checkRow(next, first, first, "two", "one", true)
	appendRow("a", 0, 1, first, "", false)
	deleted := appendRow("a", 0, 1, next, "", true)
	checkRow(deleted, first, next, "", "two", true)
	appendRow("a", 0, 0, deleted, "after delete", false)
	recreated := appendRow("a", 1, 0, deleted, "new", true)
	checkRow(recreated, 0, deleted, "new", "", false)
	final := appendRow("a", 0, 0, recreated, "last", true)
	checkRow(final, recreated, recreated, "last", "new", true)
}

func BenchmarkPostgresRevisionReads(b *testing.B) {
	tx, baseline := postgresReadFixture(b)
	_, err := tx.Exec(`INSERT INTO kine(name,created,deleted,create_revision,prev_revision,lease,value,old_value)
		SELECT lpad(k::text,5,'0'), (r=0)::int, (r=5 AND k%7=0)::int,
			CASE WHEN r=0 THEN 0 ELSE k END, CASE WHEN r=0 THEN 0 ELSE (r-1)*25000+k END,
			0, repeat('v',512)::bytea, CASE WHEN r>0 THEN repeat('w',512)::bytea END
		FROM generate_series(0,5) r CROSS JOIN generate_series(1,25000) k ORDER BY r,k`)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := tx.Exec(`ANALYZE kine`); err != nil {
		b.Fatal(err)
	}
	// Compare the generic queries and the PostgreSQL overrides on the same table.
	for _, variant := range []struct {
		name                      string
		after, count, get, insert *query.Named
	}{
		{"Generic", baseline.AfterAllOldValSQL, baseline.CountCurrentSQL, baseline.GetSingleValSQL, baseline.InsertReturningSQL},
		{"Postgres", query.New(afterSQL("id > ?"), postgresTestOptions, "After"),
			query.New(countSQL("WHERE name >= ? AND name < ?", false), postgresTestOptions, "CountCurrent"),
			query.New(singleKeySQL(generic.WithVal, ""), postgresTestOptions, "GetSingleVal"),
			query.New(insertReturningSQL, postgresTestOptions, "InsertReturning")},
	} {
		b.Run("WatchBacklog500/"+variant.name, func(b *testing.B) {
			q := variant.after.WithLimit(500)
			for b.Loop() {
				rows, err := tx.Query(q.Query, 1)
				if err != nil {
					b.Fatal(err)
				}
				batch, _, err := sqllog.RowsToEvents(rows, true, true)
				if err != nil || len(batch.Events) != 500 {
					b.Fatalf("read %d events: %v", len(batch.Events), err)
				}
			}
		})
		b.Run("CountRange/"+variant.name, func(b *testing.B) {
			for b.Loop() {
				var head, count int64
				if err := tx.QueryRow(variant.count.Query, "0", ":", false).Scan(&head, &count); err != nil {
					b.Fatal(err)
				}
				if count != 21429 || head != 150000 {
					b.Fatalf("got head %d, count %d", head, count)
				}
			}
		})
		b.Run("GetSingle/"+variant.name, func(b *testing.B) {
			for b.Loop() {
				rows, err := tx.Query(variant.get.Query, "00001", false)
				if err != nil {
					b.Fatal(err)
				}
				batch, _, err := sqllog.RowsToEvents(rows, true, false)
				if err != nil || len(batch.Events) != 1 || batch.Events[0].KV.ModRevision != 125001 {
					b.Fatalf("get: %v, err %v", batch, err)
				}
			}
		})
		b.Run("CompareAndAppend/"+variant.name, func(b *testing.B) {
			// Roll back the appended revisions before running the next variant.
			if _, err := tx.Exec("SAVEPOINT bench_append"); err != nil {
				b.Fatal(err)
			}
			defer func() {
				if _, err := tx.Exec("ROLLBACK TO SAVEPOINT bench_append"); err != nil {
					b.Fatal(err)
				}
			}()
			prev := int64(125001)
			value := make([]byte, 512)
			for b.Loop() {
				var rev int64
				if err := tx.QueryRow(variant.insert.Query, 0, prev, "00001", 0, 0, prev, 0, value, "00001", prev).Scan(&rev); err != nil {
					b.Fatal(err)
				}
				prev = rev
			}
		})
	}
}
