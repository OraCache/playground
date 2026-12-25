package main

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func listen(ctx context.Context, db *pgxpool.Pool) (*pgxpool.Conn, error) {
	c, err := db.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := c.Exec(ctx, "LISTEN profiles"); err != nil {
		c.Release()
		return nil, err
	}
	return c, nil
}

// shortcut: LISTEN has no replay; restart with a fresh prefix on disconnect.
func (s *profiles) invalidate(ctx context.Context, conn *pgx.Conn) error {
	var deletes sync.WaitGroup
	defer deletes.Wait()
	slots := make(chan struct{}, 128)
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		user, value, _ := strings.Cut(n.Payload, ":")
		id, e1 := strconv.Atoi(user)
		version, e2 := strconv.ParseInt(value, 10, 64)
		if e1 != nil || e2 != nil || id < 1 || id > s.users || version < 1 {
			continue
		}
		s.advance(id, version)
		slots <- struct{}{}
		deletes.Go(func() {
			defer func() { <-slots }()
			req, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
			defer cancel()
			start := time.Now()
			res, err := s.cache.Delete(req, &pb.DeleteRequest{Key: s.key(id, version-1)})
			observe("oracache", "delete", start, err != nil || (res.Status != pb.DeleteStatus_DELETE_STATUS_DELETED && res.Status != pb.DeleteStatus_DELETE_STATUS_NOT_FOUND))
		})
	}
}
