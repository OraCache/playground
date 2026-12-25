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
		s := &profiles{cache: cache, versions: make([]atomic.Int64, 2)}
		for range 10 {
			go s.put(t.Context(), 1, 0, nil, "fill")
		}
		synctest.Wait()
		if n := cache.calls.Load(); n != 1 {
			t.Errorf("got %d simultaneous fills for one key", n)
		}
		s.put(t.Context(), 1, 1, nil, "update")
		synctest.Wait()
		if cache.calls.Load() != 2 {
			t.Fatal("an in-flight fill suppressed a newer update")
		}
	})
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
