package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	databaseURL = "postgres://demo:demo@127.0.0.1:15432/social?sslmode=disable&pool_max_conns=16&connect_timeout=5"
	gateway     = "127.0.0.1:28080"
	address     = "127.0.0.1:8080"
)

func main() {
	var load loadConfig
	cache := flag.Bool("cache", true, "use OraCache; false runs PostgreSQL only")
	load.flags()
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected argument: ", flag.Arg(0))
	}
	if err := load.validate(); err != nil {
		log.Fatal(err)
	}
	if *cache {
		mode = "cache"
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, load); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(parent context.Context, load loadConfig) error {
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer ln.Close()
	db, err := pgxpool.New(parent, databaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	_, err = db.Exec(parent, `INSERT INTO profiles(id,name) SELECT id, 'user-' || id FROM generate_series(1,$1::int) id ON CONFLICT DO NOTHING`, load.users)
	if err != nil {
		return fmt.Errorf("PostgreSQL: %w (run docker compose up -d --wait)", err)
	}
	s := &profiles{db: db, users: load.users}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	var tasks sync.WaitGroup
	if mode == "cache" {
		conn, err := grpc.NewClient(gateway, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		s.cache = pb.NewCacheGatewayClient(conn)
		s.prefix, s.versions = rand.Text(), make([]atomic.Int64, load.users+1)
		listener, err := listen(ctx, db)
		if err != nil {
			return err
		}
		defer listener.Release()
		tasks.Go(func() { cancel(s.invalidate(ctx, listener.Conn())) })
	}
	server := &http.Server{Handler: s.routes(), ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 30 * time.Second}
	tasks.Go(func() {
		if err := server.Serve(ln); err != http.ErrServerClosed {
			cancel(err)
		}
	})
	metricsCtx, finish := context.WithCancel(context.Background())
	var reporting sync.WaitGroup
	reporting.Go(func() { report(metricsCtx, load.reads, load.writes) })
	log.Printf("http://%s/profiles/1 mode=%s users=%d target: reads %d/s updates %d/s; Grafana http://127.0.0.1:3000", address, mode, load.users, load.reads, load.writes)
	load.run(ctx, s)
	shutdown, stop := context.WithTimeout(context.Background(), 4*time.Second)
	defer stop()
	if closeErr := server.Shutdown(shutdown); closeErr != nil {
		server.Close()
		cancel(closeErr)
	}
	cancel(nil)
	tasks.Wait()
	finish()
	reporting.Wait()
	return context.Cause(ctx)
}
