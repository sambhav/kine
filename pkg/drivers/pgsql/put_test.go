package pgsql

import (
	"context"
	"testing"

	"github.com/k3s-io/kine/pkg/logstructured"
	"github.com/k3s-io/kine/pkg/server"
)

// Each failed append is followed by a read that observes another writer's row.
type changingPutLog struct {
	logstructured.Log
	t       *testing.T
	history []*server.Event
	prevKV  bool
	writes  []server.Event
}

func (l *changingPutLog) Append(_ context.Context, event *server.Event) (int64, error) {
	l.writes = append(l.writes, *event)
	if len(l.writes) <= len(l.history) {
		return 0, nil
	}
	return 12, nil
}

func (l *changingPutLog) List(_ context.Context, key, end string, limit, at int64, includeDeletes, keysOnly bool) (server.EventBatch, error) {
	l.t.Helper()
	if key != "key" || end != "" || limit != 1 || at != 0 || !includeDeletes || keysOnly == l.prevKV {
		l.t.Fatal("expected the latest revision of the key, including tombstones")
	}
	return server.EventBatch{Events: []*server.Event{l.history[len(l.writes)-1]}}, nil
}

func TestPutReturnsTheValueItReplaced(t *testing.T) {
	first := &server.Event{KV: &server.KeyValue{Key: "key", ModRevision: 3, Value: []byte("first")}}
	deleted := &server.Event{Delete: true, KV: &server.KeyValue{Key: "key", ModRevision: 6}}
	latest := &server.Event{Create: true, KV: &server.KeyValue{Key: "key", ModRevision: 8, Value: []byte("latest"), Lease: 5}}
	for _, tc := range []struct {
		name    string
		history []*server.Event
		prevKV  bool
		want    *server.KeyValue
	}{
		{"create", nil, true, nil},
		{"update raced with recreation", []*server.Event{first, deleted, latest}, true, latest.KV},
		{"recreate after deletion", []*server.Event{first, deleted}, true, nil},
		{"overwrite without previous value", []*server.Event{first}, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &changingPutLog{t: t, history: tc.history, prevKV: tc.prevKV}
			b := &postgresBackend{log: log}
			rev, prev, err := b.Put(t.Context(), "key", []byte("new"), 19, tc.prevKV)
			if err != nil || rev != 12 || prev != tc.want || len(log.writes) != len(tc.history)+1 {
				t.Fatalf("put: revision %d, previous %+v, attempts %d, err %v", rev, prev, len(log.writes), err)
			}
			if !log.writes[0].Create || log.writes[0].PrevKV != nil {
				t.Fatal("expected an initial create")
			}
			for i, row := range tc.history {
				write := log.writes[i+1]
				if write.Create != row.Delete || write.PrevKV != row.KV || write.KV.Lease != 19 || string(write.KV.Value) != "new" {
					t.Fatalf("attempt %d did not compare against revision %d", i+1, row.KV.ModRevision)
				}
			}
		})
	}
}
