package main

import (
	"context"
	"errors"
	"flag"
	"math/rand"
	"strconv"
	"sync"
	"time"
)

type loadConfig struct {
	users, reads, writes int
	distribution         string
	seed                 int64
	duration             time.Duration
}

func (load *loadConfig) flags() {
	flag.IntVar(&load.users, "users", 2000, "number of profiles")
	flag.IntVar(&load.reads, "reads", 10000, "profile reads per second")
	flag.IntVar(&load.writes, "writes", 500, "profile updates per second")
	flag.StringVar(&load.distribution, "distribution", "zipf", "profile reads: zipf or uniform")
	flag.Int64Var(&load.seed, "seed", 42, "random seed")
	flag.DurationVar(&load.duration, "duration", 0, "load duration, e.g. 1m (0: until Ctrl+C)")
}

func (c loadConfig) validate() error {
	switch {
	case c.users < 1 || c.users > 1_000_000:
		return errors.New("users must be between 1 and 1000000")
	case c.reads < 0 || c.reads > 100_000 || c.writes < 0 || c.writes > 100_000:
		return errors.New("reads and writes must each be between 0 and 100000 per second")
	case c.distribution != "uniform" && c.distribution != "zipf":
		return errors.New("distribution must be uniform or zipf")
	case c.duration < 0:
		return errors.New("duration must not be negative")
	}
	return nil
}

// Use the same methods as the HTTP handlers, without benchmarking loopback HTTP.
func (c loadConfig) run(ctx context.Context, s *profiles) {
	if c.reads == 0 && c.writes == 0 {
		if c.duration > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, c.duration)
			defer cancel()
		}
		<-ctx.Done()
		return
	}
	var streams sync.WaitGroup
	streams.Go(func() {
		c.stream(ctx, "read", c.reads, func(ctx context.Context, id int, _ int64) error {
			_, _, err := s.get(ctx, id)
			return err
		})
	})
	c.stream(ctx, "write", c.writes, func(ctx context.Context, id int, seq int64) error {
		_, err := s.update(ctx, id, "edit "+strconv.FormatInt(seq, 10))
		return err
	})
	streams.Wait()
}

func (c loadConfig) picker(op string) func() int {
	seed := c.seed
	if op == "write" {
		seed = ^seed
	}
	rng := rand.New(rand.NewSource(seed))
	if op == "read" && c.distribution == "zipf" {
		zipf := rand.NewZipf(rng, 1.1, 1, uint64(c.users-1))
		return func() int { return 1 + int(zipf.Uint64()) }
	}
	return func() int { return 1 + rng.Intn(c.users) }
}

func (c loadConfig) stream(ctx context.Context, op string, rate int, call func(context.Context, int, int64) error) {
	if rate == 0 {
		return
	}
	pick := c.picker(op)
	// Independent limits: slow reads must not stall edits.
	slots := make(chan struct{}, min(rate, 4096))
	var requests sync.WaitGroup
	defer requests.Wait()
	start := time.Now()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	var sent int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		elapsed := time.Since(start)
		finished := c.duration > 0 && elapsed >= c.duration
		if finished {
			elapsed = c.duration
		}
		due := int64(elapsed/time.Second)*int64(rate) + int64(elapsed%time.Second)*int64(rate)/int64(time.Second)
		for sent < due {
			sent++
			id, seq := pick(), sent
			select {
			case slots <- struct{}{}:
				requests.Go(func() {
					defer func() { <-slots }()
					request, cancel := context.WithTimeout(ctx, 2*time.Second)
					defer cancel()
					if call(request, id, seq) != nil {
						record(op, "error")
					} else {
						record(op, "ok")
					}
				})
			default:
				record(op, "dropped")
			}
		}
		if finished {
			return
		}
	}
}
