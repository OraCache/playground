package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func (s *profiles) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /profiles/{id}", s.serve)
	mux.HandleFunc("PUT /profiles/{id}", s.serve)
	return mux
}

func (s *profiles) serve(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 || id > s.users {
		http.NotFound(w, r)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var data []byte
	source := "postgres"
	if r.Method == http.MethodPut {
		var body struct {
			Bio *string `json:"bio"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if dec.Decode(&body) != nil || dec.Decode(new(any)) != io.EOF || body.Bio == nil || strings.ContainsRune(*body.Bio, 0) {
			http.Error(w, `expected {"bio":"..."} (max 4096 bytes)`, http.StatusBadRequest)
			return
		}
		data, err = s.update(ctx, id, *body.Bio)
	} else {
		data, source, err = s.get(ctx, id)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		http.NotFound(w, r)
	} else if err != nil {
		http.Error(w, "profile unavailable", http.StatusServiceUnavailable)
	} else {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Source", source)
		w.Write(data)
	}
}
