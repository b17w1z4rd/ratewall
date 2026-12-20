// Package proxy wires rate limiting, load balancing, health checking and
// circuit breaking into an HTTP reverse proxy.
package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/b17w1z4rd/ratewall/balancer"
	"github.com/b17w1z4rd/ratewall/limiter"
)

type Config struct {
	Listen    string   `json:"listen"`
	Backends  []string `json:"backends"`
	Strategy  string   `json:"strategy"` // round_robin | least_conn | consistent_hash
	RateLimit struct {
		Algorithm string  `json:"algorithm"` // token_bucket | sliding_window | none
		Rate      float64 `json:"rate"`      // tokens/sec (token bucket)
		Burst     int     `json:"burst"`
		Limit     int     `json:"limit"`  // requests per window (sliding window)
		Window    string  `json:"window"` // e.g. "1m"
		KeyHeader string  `json:"key_header"`
	} `json:"rate_limit"`
	HealthCheck struct {
		Path     string `json:"path"`
		Interval string `json:"interval"`
		Timeout  string `json:"timeout"`
		Rise     int    `json:"rise"` // consecutive successes to mark up
		Fall     int    `json:"fall"` // consecutive failures to mark down
	} `json:"health_check"`
	Breaker struct {
		Threshold int    `json:"threshold"`
		Cooldown  string `json:"cooldown"`
	} `json:"breaker"`
	MaxRetries   int    `json:"max_retries"`
	TrustedProxy bool   `json:"trust_x_forwarded_for"`
	UpstreamTO   string `json:"upstream_timeout"`
}

func LoadConfig(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var c Config
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return &c, nil
}

func dur(s string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return d
	}
	return def
}

type Proxy struct {
	cfg       *Config
	lb        balancer.Balancer
	limiter   limiter.Limiter
	transport *http.Transport
	metrics   *Metrics
	stop      chan struct{}
}

func New(cfg *Config) (*Proxy, error) {
	if len(cfg.Backends) == 0 {
		return nil, errors.New("config: at least one backend is required")
	}
	var bs []*balancer.Backend
	for _, raw := range cfg.Backends {
		b, err := balancer.NewBackend(raw)
		if err != nil {
			return nil, err
		}
		if cfg.Breaker.Threshold > 0 {
			b.Breaker = balancer.NewBreaker(cfg.Breaker.Threshold, dur(cfg.Breaker.Cooldown, 10*time.Second))
		}
		bs = append(bs, b)
	}
	p := &Proxy{cfg: cfg, metrics: NewMetrics(), stop: make(chan struct{})}
	switch cfg.Strategy {
	case "", "round_robin":
		p.lb = balancer.NewRoundRobin(bs)
	case "least_conn":
		p.lb = balancer.NewLeastConn(bs)
	case "consistent_hash":
		p.lb = balancer.NewConsistentHash(bs, 160)
	default:
		return nil, fmt.Errorf("config: unknown strategy %q", cfg.Strategy)
	}
	rl := cfg.RateLimit
	switch rl.Algorithm {
	case "", "none":
	case "token_bucket":
		if rl.Rate <= 0 || rl.Burst <= 0 {
			return nil, errors.New("config: token_bucket needs rate > 0 and burst > 0")
		}
		p.limiter = limiter.NewTokenBucket(rl.Rate, rl.Burst)
	case "sliding_window":
		if rl.Limit <= 0 {
			return nil, errors.New("config: sliding_window needs limit > 0")
		}
		p.limiter = limiter.NewSlidingWindow(rl.Limit, dur(rl.Window, time.Minute))
	default:
		return nil, fmt.Errorf("config: unknown rate limit algorithm %q", rl.Algorithm)
	}
	p.transport = &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: dur(cfg.UpstreamTO, 30*time.Second),
	}
	return p, nil
}

// Start launches background health checking and limiter sweeping.
func (p *Proxy) Start() {
	if p.cfg.HealthCheck.Path != "" {
		go p.healthLoop()
	}
	if tb, ok := p.limiter.(*limiter.TokenBucket); ok {
		go func() {
			t := time.NewTicker(time.Minute)
			defer t.Stop()
			for {
				select {
				case <-p.stop:
					return
				case <-t.C:
					tb.Sweep()
				}
			}
		}()
	}
}

func (p *Proxy) Close() {
	close(p.stop)
	p.transport.CloseIdleConnections()
}

func (p *Proxy) Balancer() balancer.Balancer { return p.lb }

func (p *Proxy) healthLoop() {
	hc := p.cfg.HealthCheck
	interval, timeout := dur(hc.Interval, 5*time.Second), dur(hc.Timeout, time.Second)
	rise, fall := max(hc.Rise, 1), max(hc.Fall, 1)
	client := &http.Client{Timeout: timeout, Transport: p.transport}
	streak := map[*balancer.Backend]int{} // >0 successes, <0 failures
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		for _, b := range p.lb.Backends() {
			ok := false
			resp, err := client.Get(b.URL.String() + hc.Path)
			if err == nil {
				io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
				resp.Body.Close()
				ok = resp.StatusCode < 400
			}
			s := streak[b]
			if ok {
				s = max(s, 0) + 1
			} else {
				s = min(s, 0) - 1
			}
			streak[b] = s
			if ok && !b.Healthy() && s >= rise {
				b.SetHealthy(true)
				log.Printf("ratewall: backend %s is UP", b.Name)
			} else if !ok && b.Healthy() && -s >= fall {
				b.SetHealthy(false)
				log.Printf("ratewall: backend %s is DOWN", b.Name)
			}
		}
		select {
		case <-p.stop:
			return
		case <-t.C:
		}
	}
}

func (p *Proxy) clientKey(r *http.Request) string {
	if h := p.cfg.RateLimit.KeyHeader; h != "" {
		if v := r.Header.Get(h); v != "" {
			return "hdr:" + v
		}
	}
	if p.cfg.TrustedProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			return strings.TrimSpace(strings.Split(xff, ",")[0])
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// Hop-by-hop headers (RFC 9110 §7.6.1) must not be forwarded.
var hopHeaders = []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

func stripHop(h http.Header) {
	for _, f := range strings.Split(h.Get("Connection"), ",") {
		if f = strings.TrimSpace(f); f != "" {
			h.Del(f)
		}
	}
	for _, k := range hopHeaders {
		h.Del(k)
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/__ratewall/metrics":
		up, br := map[string]bool{}, map[string]string{}
		for _, b := range p.lb.Backends() {
			up[b.Name] = b.Healthy()
			br[b.Name] = b.Breaker.State().String()
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		p.metrics.Write(w, up, br)
		return
	case "/__ratewall/health":
		io.WriteString(w, "ok\n")
		return
	}
	start := time.Now()
	key := p.clientKey(r)

	if p.limiter != nil {
		d := p.limiter.Allow(key)
		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(d.Limit))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(max(d.Remaining, 0)))
		if !d.Allowed {
			p.metrics.limited.Add(1)
			secs := int(d.RetryAfter.Seconds() + 0.999)
			w.Header().Set("Retry-After", strconv.Itoa(max(secs, 1)))
			http.Error(w, "429 too many requests", http.StatusTooManyRequests)
			return
		}
	}

	// Only requests without a body to replay and with idempotent methods are retried.
	retryable := (r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions) &&
		(r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0)
	tries := 1
	if retryable {
		tries += max(p.cfg.MaxRetries, 0)
	}
	exclude := map[*balancer.Backend]bool{}
	var lastErr error
	for attempt := 0; attempt < tries; attempt++ {
		b, err := p.lb.Pick(key, exclude)
		if err != nil {
			break
		}
		if attempt > 0 {
			p.metrics.retries.Add(1)
		}
		status, err := p.forward(w, r, b, key)
		if err == nil {
			p.metrics.Request(b.Name, status, time.Since(start))
			return
		}
		lastErr = err
		exclude[b] = true
		if errors.Is(err, errResponseStarted) {
			return // bytes already sent to the client: cannot retry
		}
	}
	p.metrics.noBackend.Add(1)
	if lastErr != nil {
		log.Printf("ratewall: upstream error: %v", lastErr)
		http.Error(w, "502 bad gateway", http.StatusBadGateway)
		return
	}
	http.Error(w, "503 no healthy backend", http.StatusServiceUnavailable)
}

var errResponseStarted = errors.New("response already started")

func (p *Proxy) forward(w http.ResponseWriter, r *http.Request, b *balancer.Backend, clientIP string) (int, error) {
	b.Acquire()
	defer b.Release()
	b.Breaker.Begin()

	out := r.Clone(r.Context())
	out.RequestURI = ""
	out.URL.Scheme, out.URL.Host = b.URL.Scheme, b.URL.Host
	out.URL.Path = singleJoin(b.URL.Path, r.URL.Path)
	out.Host = r.Host
	stripHop(out.Header)
	if ip, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		if prior := r.Header.Get("X-Forwarded-For"); prior != "" && p.cfg.TrustedProxy {
			ip = prior + ", " + ip
		}
		out.Header.Set("X-Forwarded-For", ip)
	}
	out.Header.Set("X-Forwarded-Host", r.Host)
	if r.TLS == nil {
		out.Header.Set("X-Forwarded-Proto", "http")
	}

	resp, err := p.transport.RoundTrip(out)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			b.Breaker.Failure()
		}
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 {
		b.Breaker.Failure()
	} else {
		b.Breaker.Success()
	}
	stripHop(resp.Header)
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Ratewall-Backend", b.Name)
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(flushWriter{w}, resp.Body); err != nil {
		return resp.StatusCode, fmt.Errorf("%w: %v", errResponseStarted, err)
	}
	return resp.StatusCode, nil
}

type flushWriter struct{ w http.ResponseWriter }

func (f flushWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if fl, ok := f.w.(http.Flusher); ok {
		fl.Flush() // keep streaming responses (SSE, chunked) responsive
	}
	return n, err
}

func singleJoin(a, b string) string {
	switch {
	case strings.HasSuffix(a, "/") && strings.HasPrefix(b, "/"):
		return a + b[1:]
	case !strings.HasSuffix(a, "/") && !strings.HasPrefix(b, "/") && a != "":
		return a + "/" + b
	}
	return a + b
}
