package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const cacheTimeout = time.Second

type profiles struct {
	db        *pgxpool.Pool
	cache     pb.CacheGatewayClient // nil: use PostgreSQL directly
	users     int
	prefix    string
	state     []profileState
	localPIDs sync.Map // PostgreSQL backends owned by this service instance
}

type profileState struct {
	version atomic.Int64 // highest known DB version, even if the cache write failed
	filling atomic.Bool
}

func newProfiles(ctx context.Context, users int) (*profiles, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	s := &profiles{users: users}
	cfg.AfterConnect = func(_ context.Context, c *pgx.Conn) error {
		s.localPIDs.Store(c.PgConn().PID(), struct{}{})
		return nil
	}
	cfg.BeforeClose = func(c *pgx.Conn) { s.localPIDs.Delete(c.PgConn().PID()) }
	s.db, err = pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *profiles) get(ctx context.Context, id int) (data []byte, source string, err error) {
	begin := time.Now()
	defer func() { observe("service", "read", begin, err != nil) }()
	var current *pb.GetResponse
	if s.cache != nil {
		current = s.lookup(ctx, id, "read")
		if current.GetStatus() == pb.GetStatus_GET_STATUS_HIT {
			return current.Data, "cache", nil
		}
	}
	data, version, err := s.readDB(ctx, id)
	if err == nil && current != nil {
		s.put(ctx, id, version, data, "fill", current)
	}
	return data, "postgres", err
}

func (s *profiles) readDB(ctx context.Context, id int) (data []byte, version int64, err error) {
	start := time.Now()
	err = s.db.QueryRow(ctx, `SELECT row_to_json(p), version FROM profiles p WHERE id=$1`, id).Scan(&data, &version)
	observe("postgres", "read", start, err != nil)
	return data, version, err
}

func (s *profiles) update(ctx context.Context, id int, bio string) (data []byte, err error) {
	begin := time.Now()
	defer func() { observe("service", "write", begin, err != nil) }()
	var version int64
	start := time.Now()
	err = s.db.QueryRow(ctx, `UPDATE profiles p SET bio=$2 WHERE id=$1 RETURNING row_to_json(p), version`, id, bio).Scan(&data, &version)
	observe("postgres", "write", start, err != nil)
	if err == nil && s.cache != nil {
		s.put(ctx, id, version, data, "update", nil)
	}
	return data, err
}

func (s *profiles) key(id int) string {
	return fmt.Sprintf("profile:%s:%d", s.prefix, id)
}

func (s *profiles) lookup(ctx context.Context, id int, op string) *pb.GetResponse {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	start := time.Now()
	res, err := s.cache.Get(ctx, &pb.GetRequest{Key: s.key(id)})
	if err != nil || (res.GetStatus() != pb.GetStatus_GET_STATUS_HIT && res.GetStatus() != pb.GetStatus_GET_STATUS_MISS) {
		res = nil
	}
	if op == "read" {
		if res.GetStatus() == pb.GetStatus_GET_STATUS_HIT && res.GetVersion() < s.state[id].version.Load() {
			res = &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS, LatestRev: res.LatestRev}
		}
		observeGet(start, res.GetStatus())
	} else {
		observe("oracache", op, start, res == nil)
	}
	return res
}

func (s *profiles) put(ctx context.Context, id int, version int64, data []byte, reason string, current *pb.GetResponse) {
	s.advance(id, version)
	key := s.key(id)
	// Concurrent misses for one hot key need only one Raft write.
	if reason == "fill" {
		if s.state[id].filling.Swap(true) {
			return
		}
		defer s.state[id].filling.Store(false)
	}
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	const maxAttempts = 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if current == nil || attempt > 1 {
			current = s.lookup(ctx, id, "cas")
		}
		if current == nil || version < s.state[id].version.Load() || (current.Version != nil && *current.Version >= version) {
			return
		}
		start := time.Now()
		res, err := s.cache.Put(ctx, &pb.PutRequest{Key: key, Data: data, Version: &version, ExpectedRev: &current.LatestRev})
		retry := err == nil && res.GetStatus() == pb.PutStatus_PUT_STATUS_CONFLICT && attempt < maxAttempts
		ok := err == nil && res.GetStatus() == pb.PutStatus_PUT_STATUS_OK
		observe("oracache", "write", start, !ok && !retry)
		if ok {
			puts.WithLabelValues(reason).Inc()
		}
		if !retry {
			return
		}
	}
}

func (s *profiles) advance(id int, version int64) {
	current := &s.state[id].version
	for old := current.Load(); old < version; old = current.Load() {
		if current.CompareAndSwap(old, version) {
			return
		}
	}
}
