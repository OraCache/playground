package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/push"
	dto "github.com/prometheus/client_model/go"
)

var (
	registry = prometheus.NewRegistry()
	metrics  = promauto.With(registry)
	mode     = "direct"
	active   = metrics.NewGaugeVec(prometheus.GaugeOpts{Name: "social_active", Help: "Current service mode."}, []string{"mode"})
	target   = metrics.NewGaugeVec(prometheus.GaugeOpts{Name: "social_target_rps", Help: "Offered operations per second."}, []string{"op"})
	requests = metrics.NewCounterVec(prometheus.CounterOpts{Name: "social_requests_total", Help: "Generator outcomes."}, []string{"mode", "op", "result"})
	gets     = metrics.NewCounterVec(prometheus.CounterOpts{Name: "social_cache_total", Help: "Cache lookup outcomes."}, []string{"result"})
	puts     = metrics.NewCounterVec(prometheus.CounterOpts{Name: "social_puts_total", Help: "Successful cache writes by cause."}, []string{"reason"})
	failures = metrics.NewCounterVec(prometheus.CounterOpts{Name: "social_errors_total", Help: "Failed calls."}, []string{"mode", "layer", "op"})
	latency  = metrics.NewHistogramVec(prometheus.HistogramOpts{Name: "social_duration_seconds", Help: "Call duration including failures.", Buckets: prometheus.ExponentialBuckets(0.00005, 1.6, 25)}, []string{"mode", "layer", "op"})
)

func observe(layer, op string, start time.Time, failed bool) {
	latency.WithLabelValues(mode, layer, op).Observe(time.Since(start).Seconds())
	if failed {
		failures.WithLabelValues(mode, layer, op).Inc()
	}
}

func observeGet(start time.Time, status pb.GetStatus) {
	result := "error"
	switch status {
	case pb.GetStatus_GET_STATUS_HIT:
		result = "hit"
	case pb.GetStatus_GET_STATUS_MISS:
		result = "miss"
	}
	gets.WithLabelValues(result).Inc()
	observe("oracache", "read", start, result == "error")
}

func record(op, result string) { requests.WithLabelValues(mode, op, result).Inc() }

func count(c prometheus.Counter) uint64 {
	var m dto.Metric
	c.Write(&m)
	return uint64(m.GetCounter().GetValue())
}

func report(ctx context.Context, reads, writes int) {
	active.WithLabelValues("cache").Set(0)
	active.WithLabelValues("direct").Set(0)
	active.WithLabelValues(mode).Set(1)
	for op, rps := range map[string]int{"read": reads, "write": writes} {
		target.WithLabelValues(op).Set(float64(rps))
		for _, result := range []string{"ok", "dropped", "error"} {
			requests.WithLabelValues(mode, op, result)
		}
		for _, layer := range []string{"service", "postgres", "oracache"} {
			failures.WithLabelValues(mode, layer, op)
		}
	}
	failures.WithLabelValues(mode, "oracache", "cas")
	for _, result := range []string{"hit", "miss", "error"} {
		gets.WithLabelValues(result)
	}
	for _, reason := range []string{"fill", "update", "cdc"} {
		puts.WithLabelValues(reason)
	}
	p := push.New("http://127.0.0.1:9091", "profiles").Gatherer(registry).Client(&http.Client{Timeout: time.Second})
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if err := p.Push(); err != nil {
			log.Printf("metrics: %v", err)
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			active.WithLabelValues(mode).Set(0)
			target.Reset()
			if err := p.Push(); err != nil {
				log.Printf("metrics: %v", err)
			}
			for _, op := range []string{"read", "write"} {
				for _, result := range []string{"ok", "error", "dropped"} {
					fmt.Printf("%s_%s=%d ", op, result, count(requests.WithLabelValues(mode, op, result)))
				}
				fmt.Println()
			}
			if mode == "cache" {
				fmt.Printf("hit=%d miss=%d get_error=%d put_update=%d put_fill=%d put_cdc=%d put_error=%d cas_get_error=%d\n",
					count(gets.WithLabelValues("hit")), count(gets.WithLabelValues("miss")), count(gets.WithLabelValues("error")),
					count(puts.WithLabelValues("update")), count(puts.WithLabelValues("fill")), count(puts.WithLabelValues("cdc")),
					count(failures.WithLabelValues(mode, "oracache", "write")), count(failures.WithLabelValues(mode, "oracache", "cas")))
			}
			return
		}
	}
}
