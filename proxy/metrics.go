package proxy

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics is a tiny Prometheus text-format exporter (no client library).
type Metrics struct {
	mu        sync.Mutex
	requests  map[[2]string]*atomic.Int64 // {backend, status class}
	limited   atomic.Int64
	noBackend atomic.Int64
	retries   atomic.Int64
	buckets   []float64
	histo     []atomic.Int64 // cumulative counts per bucket (+Inf last)
	sumMicros atomic.Int64
	count     atomic.Int64
}

func NewMetrics() *Metrics {
	b := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
	return &Metrics{requests: map[[2]string]*atomic.Int64{}, buckets: b, histo: make([]atomic.Int64, len(b)+1)}
}

func (m *Metrics) Request(backend string, status int, d time.Duration) {
	key := [2]string{backend, fmt.Sprintf("%dxx", status/100)}
	m.mu.Lock()
	c, ok := m.requests[key]
	if !ok {
		c = &atomic.Int64{}
		m.requests[key] = c
	}
	m.mu.Unlock()
	c.Add(1)
	s := d.Seconds()
	for i, ub := range m.buckets {
		if s <= ub {
			m.histo[i].Add(1)
		}
	}
	m.histo[len(m.buckets)].Add(1)
	m.sumMicros.Add(d.Microseconds())
	m.count.Add(1)
}

func (m *Metrics) Write(w io.Writer, backends map[string]bool, breakers map[string]string) {
	fmt.Fprintln(w, "# TYPE ratewall_requests_total counter")
	m.mu.Lock()
	keys := make([][2]string, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	m.mu.Unlock()
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+keys[i][1] < keys[j][0]+keys[j][1] })
	for _, k := range keys {
		m.mu.Lock()
		v := m.requests[k].Load()
		m.mu.Unlock()
		fmt.Fprintf(w, "ratewall_requests_total{backend=%q,code=%q} %d\n", k[0], k[1], v)
	}
	fmt.Fprintf(w, "# TYPE ratewall_rate_limited_total counter\nratewall_rate_limited_total %d\n", m.limited.Load())
	fmt.Fprintf(w, "# TYPE ratewall_no_backend_total counter\nratewall_no_backend_total %d\n", m.noBackend.Load())
	fmt.Fprintf(w, "# TYPE ratewall_retries_total counter\nratewall_retries_total %d\n", m.retries.Load())
	fmt.Fprintln(w, "# TYPE ratewall_backend_up gauge")
	names := make([]string, 0, len(backends))
	for n := range backends {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		up := 0
		if backends[n] {
			up = 1
		}
		fmt.Fprintf(w, "ratewall_backend_up{backend=%q,breaker=%q} %d\n", n, breakers[n], up)
	}
	fmt.Fprintln(w, "# TYPE ratewall_request_duration_seconds histogram")
	for i, ub := range m.buckets {
		fmt.Fprintf(w, "ratewall_request_duration_seconds_bucket{le=\"%g\"} %d\n", ub, m.histo[i].Load())
	}
	fmt.Fprintf(w, "ratewall_request_duration_seconds_bucket{le=\"+Inf\"} %d\n", m.histo[len(m.buckets)].Load())
	fmt.Fprintf(w, "ratewall_request_duration_seconds_sum %g\n", float64(m.sumMicros.Load())/1e6)
	fmt.Fprintf(w, "ratewall_request_duration_seconds_count %d\n", m.count.Load())
}
