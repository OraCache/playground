package main

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

type slowCache struct {
	pb.CacheGatewayClient
	calls atomic.Int64
}

func (c *slowCache) Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error) {
	return nil, context.DeadlineExceeded
}

func (c *slowCache) Put(context.Context, *pb.PutRequest, ...grpc.CallOption) (*pb.PutResponse, error) {
	c.calls.Add(1)
	time.Sleep(time.Millisecond)
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
}

func TestConcurrentFills(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := &slowCache{}
		s := &profiles{cache: cache, state: make([]profileState, 2)}
		miss := &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}
		for range 10 {
			go s.put(t.Context(), 1, 0, nil, "fill", miss)
		}
		synctest.Wait()
		if n := cache.calls.Load(); n != 1 {
			t.Errorf("got %d simultaneous fills for one key", n)
		}
		s.put(t.Context(), 1, 1, nil, "update", miss)
		synctest.Wait()
		if cache.calls.Load() != 2 {
			t.Fatal("an in-flight fill suppressed a newer update")
		}
	})
}

type conflictCache struct {
	pb.CacheGatewayClient
	current   *pb.GetResponse
	writes    []*pb.PutRequest
	conflicts int
}

func (c *conflictCache) Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error) {
	return c.current, nil
}

func (c *conflictCache) Put(_ context.Context, req *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	c.writes = append(c.writes, req)
	if len(c.writes) <= c.conflicts {
		c.current = &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS, LatestRev: c.current.LatestRev + 1}
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT}, nil
	}
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
}

func TestProfileCAS(t *testing.T) {
	for _, tc := range []struct {
		reason          string
		version         int64
		conflicts, want int
		wantErrors      uint64
	}{
		{"fill", 0, 0, 1, 0},
		{"update", 5, 1, 2, 0},
		{"cdc", 7, 10, 3, 1},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			c := &conflictCache{current: &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS, LatestRev: 41}, conflicts: tc.conflicts}
			s := &profiles{prefix: "demo", cache: c, state: make([]profileState, 2)}
			errors := failures.WithLabelValues(mode, "oracache", "write")
			before := count(errors)
			initial := c.current
			if tc.reason == "update" {
				initial = nil
			}
			s.put(t.Context(), 1, tc.version, []byte("row"), tc.reason, initial)
			if got := count(errors) - before; got != tc.wantErrors {
				t.Fatalf("got %d errors, want %d", got, tc.wantErrors)
			}
			if len(c.writes) != tc.want {
				t.Fatalf("got %d writes, want %d", len(c.writes), tc.want)
			}
			for i, req := range c.writes {
				if req.Key != "profile:demo:1" || string(req.Data) != "row" ||
					req.Version == nil || *req.Version != tc.version ||
					req.ExpectedRev == nil || *req.ExpectedRev != uint64(41+i) {
					t.Fatalf("attempt %d: %v", i, req)
				}
			}
		})
	}
}

func TestLateOrDuplicateWrite(t *testing.T) {
	version := int64(6)
	c := &conflictCache{current: &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Version: &version, Data: []byte("row"), LatestRev: 41}}
	s := &profiles{cache: c, state: make([]profileState, 2)}
	s.put(t.Context(), 1, 5, []byte("old"), "update", c.current)
	s.put(t.Context(), 1, 6, []byte("row"), "cdc", c.current)
	if len(c.writes) != 0 {
		t.Fatal("rewrote current profile")
	}
}

func TestStaleHitDoesNotCountAsServiceHit(t *testing.T) {
	version := int64(1)
	c := &conflictCache{current: &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Version: &version, LatestRev: 42}}
	s := &profiles{cache: c, state: make([]profileState, 2)}
	s.advance(1, 3)
	s.advance(1, 2)
	misses := gets.WithLabelValues("miss")
	before := count(misses)
	current := s.lookup(t.Context(), 1, "read")
	if current.GetStatus() != pb.GetStatus_GET_STATUS_MISS || current.LatestRev != 42 || count(misses) != before+1 {
		t.Fatalf("known stale hit must be a miss retaining CAS revision: %v", current)
	}
}

func TestInvalidProfileRequests(t *testing.T) {
	h := (&profiles{users: 10}).routes()
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/profiles/0", "", 404},
		{"GET", "/profiles/11", "", 404},
		{"GET", "/profiles/me", "", 404},
		{"PUT", "/profiles/1", `{}`, 400},
		{"PUT", "/profiles/1", `{"bio":null}`, 400},
		{"PUT", "/profiles/1", `{"bio":"hello"} {}`, 400},
		{"PUT", "/profiles/1", `{"bio":"hello","id":2}`, 400},
		{"PUT", "/profiles/1", `{"bio":"` + strings.Repeat("a", 5000) + `"}`, 400},
		{"POST", "/profiles/1", "", 405},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(c.method, c.path, strings.NewReader(c.body)))
		if w.Code != c.want {
			t.Errorf("%s %s: got %d, want %d", c.method, c.path, w.Code, c.want)
		}
	}
}
