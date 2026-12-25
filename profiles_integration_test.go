//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestProfileFlow(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s, err := newProfiles(ctx, 1000001)
	if err != nil {
		t.Fatal(err)
	}
	db := s.db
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
	s.prefix, s.state = rand.Text(), make([]profileState, s.users+1)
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
	key := &pb.GetRequest{Key: "profile:" + s.prefix + ":1000001"}
	cached := func() *pb.GetResponse {
		t.Helper()
		got, err := s.cache.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	miss := cached()
	first := request("GET", "", "postgres", "first")
	request("GET", "", "cache", "first")
	second := request("PUT", `{"bio":"second"}`, "postgres", "second")
	hit := cached()
	if second != first+1 || hit.Version == nil || *hit.Version != second {
		t.Fatalf("after PUT: %v", hit)
	}
	s.put(ctx, 1000001, first, []byte(`{"bio":"late"}`), "fill", miss)
	request("GET", "", "cache", "second")
	// Both notifications reach the listener. Only the external edit needs a CAS lookup.
	casReads := func() uint64 {
		var m dto.Metric
		if err := latency.WithLabelValues(mode, "oracache", "cas").(prometheus.Metric).Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetHistogram().GetSampleCount()
	}
	before := casReads()
	done := make(chan error, 1)
	go func() { done <- s.watch(ctx, listener.Conn()) }()
	defer func() {
		cancel()
		<-done
		if got := casReads() - before; got != 1 {
			t.Errorf("CDC made %d CAS lookups, want only one for the external edit", got)
		}
	}()
	external, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer external.Close()
	if _, err = external.Exec(ctx, `UPDATE profiles SET bio='outside' WHERE id=1000001`); err != nil {
		t.Fatal(err)
	}
	// Poll the Gateway directly: an HTTP GET could hide a missed notification by filling the cache.
	for cached().GetVersion() != second+1 {
		time.Sleep(10 * time.Millisecond)
	}
	request("GET", "", "cache", "outside")
	outside := cached()
	s.put(ctx, 1000001, second+1, outside.Data, "cdc", outside)
	if cached().LatestRev != outside.LatestRev {
		t.Fatal("duplicate CDC caused another revision")
	}
}
