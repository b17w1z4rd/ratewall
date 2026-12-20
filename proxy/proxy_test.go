package proxy

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func backend(t *testing.T, name string, healthy *atomic.Bool) *httptest.Server {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			if healthy != nil && !healthy.Load() {
				w.WriteHeader(503)
				return
			}
			io.WriteString(w, "ok")
			return
		}
		if r.Header.Get("Connection") != "" || r.Header.Get("X-Hop") != "" {
			http.Error(w, "hop-by-hop header leaked", 500)
			return
		}
		if r.URL.Path == "/boom" {
			http.Error(w, "boom", 500)
			return
		}
		w.Header().Set("Connection", "X-Secret")
		w.Header().Set("X-Secret", "must be stripped")
		fmt.Fprintf(w, "%s %s %s xff=%s", name, r.Method, r.URL.RequestURI(), r.Header.Get("X-Forwarded-For"))
	}))
	t.Cleanup(s.Close)
	return s
}

func newProxy(t *testing.T, cfg *Config) (*Proxy, *httptest.Server) {
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	p.Start()
	front := httptest.NewServer(p)
	t.Cleanup(func() { front.Close(); p.Close() })
	return p, front
}

func get(t *testing.T, url string, hdr map[string]string) (*http.Response, string) {
	req, _ := http.NewRequest("GET", url, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(b)
}

func TestRoundRobinForwarding(t *testing.T) {
	a, b := backend(t, "A", nil), backend(t, "B", nil)
	_, front := newProxy(t, &Config{Backends: []string{a.URL, b.URL}})
	seen := map[string]int{}
	for i := 0; i < 10; i++ {
		resp, body := get(t, front.URL+"/items?x=1", map[string]string{"Connection": "X-Hop", "X-Hop": "1"})
		if resp.StatusCode != 200 {
			t.Fatalf("status %d: %s", resp.StatusCode, body)
		}
		if !strings.Contains(body, " GET /items?x=1 xff=127.0.0.1") {
			t.Fatalf("unexpected upstream view: %q", body)
		}
		if resp.Header.Get("X-Secret") != "" {
			t.Fatal("hop-by-hop response header was forwarded")
		}
		seen[body[:1]]++
	}
	if seen["A"] != 5 || seen["B"] != 5 {
		t.Fatalf("round robin split %v", seen)
	}
}

func TestRateLimitingReturns429(t *testing.T) {
	a := backend(t, "A", nil)
	cfg := &Config{Backends: []string{a.URL}}
	cfg.RateLimit.Algorithm, cfg.RateLimit.Rate, cfg.RateLimit.Burst, cfg.RateLimit.KeyHeader = "token_bucket", 1, 3, "X-API-Key"
	_, front := newProxy(t, cfg)
	codes := []int{}
	for i := 0; i < 5; i++ {
		resp, _ := get(t, front.URL+"/", map[string]string{"X-API-Key": "alice"})
		codes = append(codes, resp.StatusCode)
		if i == 4 && (resp.Header.Get("Retry-After") == "" || resp.Header.Get("X-RateLimit-Remaining") != "0") {
			t.Fatalf("missing rate-limit headers: %v", resp.Header)
		}
	}
	if fmt.Sprint(codes) != "[200 200 200 429 429]" {
		t.Fatalf("codes %v", codes)
	}
	if resp, _ := get(t, front.URL+"/", map[string]string{"X-API-Key": "bob"}); resp.StatusCode != 200 {
		t.Fatal("other API keys must have their own bucket")
	}
}

func TestRetryOnDeadBackend(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close() // connection refused from now on
	a := backend(t, "A", nil)
	cfg := &Config{Backends: []string{deadURL, a.URL}, MaxRetries: 1}
	p, front := newProxy(t, cfg)
	for i := 0; i < 6; i++ {
		resp, body := get(t, front.URL+"/x", nil)
		if resp.StatusCode != 200 || body[:1] != "A" {
			t.Fatalf("request %d: %d %q", i, resp.StatusCode, body)
		}
	}
	if p.metrics.retries.Load() == 0 {
		t.Fatal("expected retries to be counted")
	}
	// POST is not idempotent: it must not be retried.
	codes := map[int]int{}
	for i := 0; i < 4; i++ {
		resp, err := http.Post(front.URL+"/x", "text/plain", strings.NewReader("body"))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		codes[resp.StatusCode]++
	}
	if codes[200] == 0 {
		t.Fatalf("POSTs never reached the live backend: %v", codes)
	}
}

func TestCircuitBreakerOpensOn5xx(t *testing.T) {
	a := backend(t, "A", nil)
	cfg := &Config{Backends: []string{a.URL}}
	cfg.Breaker.Threshold, cfg.Breaker.Cooldown = 3, "1h"
	_, front := newProxy(t, cfg)
	for i := 0; i < 3; i++ {
		if resp, _ := get(t, front.URL+"/boom", nil); resp.StatusCode != 500 {
			t.Fatalf("expected upstream 500, got %d", resp.StatusCode)
		}
	}
	if resp, _ := get(t, front.URL+"/fine", nil); resp.StatusCode != 503 {
		t.Fatalf("breaker should be open (503), got %d", resp.StatusCode)
	}
}

func TestActiveHealthChecks(t *testing.T) {
	var bHealthy atomic.Bool
	bHealthy.Store(true)
	a, b := backend(t, "A", nil), backend(t, "B", &bHealthy)
	cfg := &Config{Backends: []string{a.URL, b.URL}}
	cfg.HealthCheck.Path, cfg.HealthCheck.Interval, cfg.HealthCheck.Rise, cfg.HealthCheck.Fall = "/healthz", "20ms", 2, 2
	_, front := newProxy(t, cfg)
	bHealthy.Store(false)
	time.Sleep(150 * time.Millisecond)
	for i := 0; i < 6; i++ {
		if _, body := get(t, front.URL+"/", nil); body[:1] != "A" {
			t.Fatal("traffic went to a backend failing health checks")
		}
	}
	_, metrics := get(t, front.URL+"/__ratewall/metrics", nil)
	if !strings.Contains(metrics, "ratewall_backend_up{backend=\""+strings.TrimPrefix(b.URL, "http://")+"\",breaker=\"closed\"} 0") {
		t.Fatalf("metrics should show B down:\n%s", metrics)
	}
	bHealthy.Store(true)
	time.Sleep(150 * time.Millisecond)
	seen := map[string]bool{}
	for i := 0; i < 6; i++ {
		_, body := get(t, front.URL+"/", nil)
		seen[body[:1]] = true
	}
	if !seen["B"] {
		t.Fatal("recovered backend did not rejoin the pool")
	}
}

func TestMetricsEndpoint(t *testing.T) {
	a := backend(t, "A", nil)
	_, front := newProxy(t, &Config{Backends: []string{a.URL}})
	get(t, front.URL+"/one", nil)
	get(t, front.URL+"/boom", nil)
	_, m := get(t, front.URL+"/__ratewall/metrics", nil)
	for _, want := range []string{`code="2xx"} 1`, `code="5xx"} 1`, "ratewall_request_duration_seconds_count 2", `le="+Inf"} 2`} {
		if !strings.Contains(m, want) {
			t.Fatalf("metrics missing %q:\n%s", want, m)
		}
	}
}

func TestConfigValidation(t *testing.T) {
	bad := []*Config{
		{},
		{Backends: []string{"not a url"}},
		{Backends: []string{"http://x"}, Strategy: "random-ish"},
	}
	c := &Config{Backends: []string{"http://x"}}
	c.RateLimit.Algorithm = "token_bucket"
	bad = append(bad, c)
	for i, cfg := range bad {
		if _, err := New(cfg); err == nil {
			t.Fatalf("config %d should be rejected", i)
		}
	}
}
