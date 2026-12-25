package main

import (
	"context"
	"strconv"
	"strings"
	"sync"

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
func (s *profiles) watch(ctx context.Context, conn *pgx.Conn) error {
	var updates sync.WaitGroup
	defer updates.Wait()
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
		// NOTIFY may beat UPDATE ... RETURNING. Remember the version, but let update publish the row.
		if _, local := s.localPIDs.Load(n.PID); local {
			continue
		}
		slots <- struct{}{}
		updates.Go(func() {
			defer func() { <-slots }()
			req, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheTimeout)
			defer cancel()
			current := s.lookup(req, id, "cas")
			if current == nil || current.GetStatus() == pb.GetStatus_GET_STATUS_HIT && current.GetVersion() >= version {
				return
			}
			// Notifications may arrive late: publish the row and version from the same SELECT.
			data, latest, err := s.readDB(req, id)
			if err == nil {
				s.put(req, id, latest, data, "cdc", current)
			}
		})
	}
}
