//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestProfileFlow(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Use a dedicated test profile, never edit an existing one.
	if _, err = db.Exec(ctx, `INSERT INTO profiles(id,name) VALUES(1000001,'integration')`); err != nil {
		t.Fatal(err)
	}
	defer db.Exec(context.Background(), `DELETE FROM profiles WHERE id=1000001`)
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `UPDATE profiles SET id=1000002 WHERE id=1000001`)
	if rollbackErr := tx.Rollback(ctx); rollbackErr != nil {
		t.Fatal(rollbackErr)
	}
	if err == nil || !strings.Contains(err.Error(), "profile id is immutable") {
		t.Fatalf("expected immutable profile id, got %v", err)
	}
	s := &profiles{db: db, users: 1000001}
	h := s.routes()
	request := func(method, body, source, bio string) int64 {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, method, "/profiles/1000001", strings.NewReader(body)))
		var p struct {
			Bio     string
			Version int64
		}
		if w.Code != 200 || w.Header().Get("X-Source") != source || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Bio != bio {
			t.Fatalf("want %s %q; got %d %v %s", source, bio, w.Code, w.Header(), w.Body)
		}
		return p.Version
	}
	request("PUT", `{"bio":"first"}`, "postgres", "first")
	request("GET", "", "postgres", "first")
	conn, err := grpc.NewClient(gateway, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	s.prefix, s.versions = rand.Text(), make([]atomic.Int64, s.users+1)
	slow := &slowCache{}
	s.cache = slow
	request("GET", "", "postgres", "first")
	if slow.calls.Load() != 0 {
		t.Fatal("a timed-out lookup triggered another cache call")
	}
	s.cache = pb.NewCacheGatewayClient(conn)
	listener, err := listen(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Release()
	done := make(chan error, 1)
	go func() { done <- s.invalidate(ctx, listener.Conn()) }()
	defer func() { cancel(); <-done }()
	first := request("GET", "", "postgres", "first")
	request("GET", "", "cache", "first")
	second := request("PUT", `{"bio":"second"}`, "postgres", "second")
	s.put(ctx, 1000001, first, []byte(`{"bio":"late"}`), "fill")
	request("GET", "", "cache", "second")
	if _, err = db.Exec(ctx, `UPDATE profiles SET bio='outside' WHERE id=1000001`); err != nil {
		t.Fatal(err)
	}
	for _, v := range []int64{first, second} {
		for {
			resp, err := s.cache.Get(ctx, &pb.GetRequest{Key: s.key(1000001, v)})
			if err != nil {
				t.Fatal(err)
			}
			if resp.Status == pb.GetStatus_GET_STATUS_MISS {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	request("GET", "", "postgres", "outside")
	request("GET", "", "cache", "outside")
}
