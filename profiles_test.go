package main

import (
	"net/http/httptest"
	"strings"
	"testing"
)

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
