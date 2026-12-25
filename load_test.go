package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestProfileSelection(t *testing.T) {
	sample := func(distribution, op string) (counts [21]int) {
		c := loadConfig{users: 20, distribution: distribution, seed: 42}
		pick := c.picker(op)
		for range 2000 {
			id := pick()
			if id < 1 || id > c.users {
				t.Fatalf("id %d", id)
			}
			counts[id]++
		}
		return counts
	}
	hot := sample("zipf", "read")
	if hot != sample("zipf", "read") || hot[1] < 2*sample("uniform", "read")[1] {
		t.Fatal("expected repeatable hot reads")
	}
	if sample("zipf", "write") != sample("uniform", "write") {
		t.Fatal("read skew affected updates")
	}
}

func TestSchedule(t *testing.T) {
	c := loadConfig{users: 1, reads: 400, distribution: "zipf", duration: 100 * time.Millisecond}
	var calls atomic.Int64
	c.stream(t.Context(), "read", c.reads, func(ctx context.Context, id int, seq int64) error {
		if id != 1 || seq < 1 || seq > 40 {
			t.Errorf("id %d seq %d", id, seq)
		}
		calls.Add(1)
		return nil
	})
	if n := calls.Load(); n != 40 {
		t.Fatalf("got %d calls", n)
	}
}

func TestBlockedRequestsAreCounted(t *testing.T) {
	c := loadConfig{users: 2, writes: 40000, distribution: "uniform", duration: 150 * time.Millisecond}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	counter := requests.WithLabelValues(mode, "write", "dropped")
	before := count(counter)
	var calls atomic.Uint64
	c.stream(ctx, "write", c.writes, func(ctx context.Context, id int, seq int64) error {
		calls.Add(1)
		<-ctx.Done()
		return ctx.Err()
	})
	if n, missed := calls.Load(), count(counter)-before; n == 0 || missed == 0 || n+missed != 6000 {
		t.Fatalf("called %d, dropped %d", n, missed)
	}
}

func TestLoadStartupErrors(t *testing.T) {
	good := loadConfig{users: 1_000_000, reads: 100_000, writes: 100_000, distribution: "uniform"}
	if err := good.validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*loadConfig){
		func(c *loadConfig) { c.users = 0 }, func(c *loadConfig) { c.users++ },
		func(c *loadConfig) { c.reads = -1 }, func(c *loadConfig) { c.reads++ },
		func(c *loadConfig) { c.writes = -1 }, func(c *loadConfig) { c.writes++ },
		func(c *loadConfig) { c.distribution = "random" },
		func(c *loadConfig) { c.duration = -time.Second },
	} {
		c := good
		change(&c)
		if err := c.validate(); err == nil {
			t.Errorf("accepted invalid config: %+v", c)
		}
	}
}
