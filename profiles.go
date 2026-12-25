package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5/pgxpool"
)

const cacheTimeout = time.Second

type profiles struct {
	db       *pgxpool.Pool
	cache    pb.CacheGatewayClient // nil: use PostgreSQL directly
	users    int
	prefix   string
	versions []atomic.Int64
	filling  sync.Map
}

func (s *profiles) get(ctx context.Context, id int) (data []byte, source string, err error) {
	begin := time.Now()
	defer func() { observe("service", "read", begin, err != nil) }()
	miss := false
	if s.cache != nil {
		key := s.key(id, s.versions[id].Load())
		start := time.Now()
		req, cancel := context.WithTimeout(ctx, cacheTimeout)
		hit, err := s.cache.Get(req, &pb.GetRequest{Key: key})
		cancel()
		observeGet(start, hit.GetStatus())
		if err == nil && hit.Status == pb.GetStatus_GET_STATUS_HIT {
			return hit.Data, "cache", nil
		}
		miss = err == nil && hit.Status == pb.GetStatus_GET_STATUS_MISS
	}

	var version int64
	start := time.Now()
	err = s.db.QueryRow(ctx, `SELECT row_to_json(p), version FROM profiles p WHERE id=$1`, id).Scan(&data, &version)
	observe("postgres", "read", start, err != nil)
	if err == nil && miss {
		s.put(ctx, id, version, data, "fill")
	}
	return data, "postgres", err
}

func (s *profiles) update(ctx context.Context, id int, bio string) (data []byte, err error) {
	begin := time.Now()
	defer func() { observe("service", "write", begin, err != nil) }()
	var version int64
	start := time.Now()
	err = s.db.QueryRow(ctx, `UPDATE profiles p SET bio=$2 WHERE id=$1 RETURNING row_to_json(p), version`, id, bio).Scan(&data, &version)
	observe("postgres", "write", start, err != nil)
	if err == nil && s.cache != nil {
		s.put(ctx, id, version, data, "update")
	}
	return data, err
}

func (s *profiles) put(ctx context.Context, id int, version int64, data []byte, reason string) {
	s.advance(id, version)
	if version != s.versions[id].Load() {
		return
	}
	key := s.key(id, version)
	// Concurrent misses for one hot key need only one Raft write.
	if reason == "fill" {
		if _, busy := s.filling.LoadOrStore(key, true); busy {
			return
		}
		defer s.filling.Delete(key)
	}
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	start := time.Now()
	res, err := s.cache.Put(ctx, &pb.PutRequest{Key: key, Data: data})
	ok := err == nil && res.Status == pb.PutStatus_PUT_STATUS_OK
	observe("oracache", "write", start, !ok)
	if ok {
		puts.WithLabelValues(reason).Inc()
	}
}

// A late SELECT can only fill its own version, never overwrite a newer profile.
func (s *profiles) key(id int, version int64) string {
	return fmt.Sprintf("profile:%s:%d:%d", s.prefix, id, version)
}

func (s *profiles) advance(id int, version int64) {
	current := &s.versions[id]
	for old := current.Load(); old < version; old = current.Load() {
		if current.CompareAndSwap(old, version) {
			return
		}
	}
}
