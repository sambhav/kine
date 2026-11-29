package server

import (
	"bytes"
	"context"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// A backend can implement unconditional Put directly and return the value it replaced.
type putBackend interface {
	Put(ctx context.Context, key string, value []byte, lease int64, prevKV bool) (int64, *KeyValue, error)
}

func (l *LimitedServer) Put(ctx context.Context, r *etcdserverpb.PutRequest) (*etcdserverpb.PutResponse, error) {
	if r.IgnoreValue {
		return nil, unsupported("ignoreValue")
	}
	if r.IgnoreLease {
		return nil, unsupported("ignoreLease")
	}

	// redirect apiserver get to the substitute compact revision key
	// response is fixed up in toKV()
	if bytes.Equal(r.Key, compactRevKey) {
		r.Key = compactRevAPI
	}

	key := string(r.Key)
	var (
		rev int64
		kv  *KeyValue
		err error
	)
	if b, ok := l.backend.(putBackend); ok {
		rev, kv, err = b.Put(ctx, key, r.Value, r.Lease, r.PrevKv)
	} else {
		rev, err = l.backend.Create(ctx, key, r.Value, r.Lease)
		if err == ErrKeyExists {
			rev, kv, err = l.backend.Get(ctx, key, rev, false)
			if err != nil {
				return nil, err
			}
			rev, _, _, err = l.backend.Update(ctx, key, r.Value, kv.ModRevision, r.Lease)
			if !r.PrevKv {
				kv = nil
			}
		}
	}

	return &etcdserverpb.PutResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: rev},
		PrevKv: toKV(kv),
	}, err
}
