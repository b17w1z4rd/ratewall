// Package balancer implements backend selection strategies, health state and
// a per-backend circuit breaker.
package balancer

import (
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var ErrNoBackend = errors.New("balancer: no healthy backend")

type Backend struct {
	URL      *url.URL
	Name     string
	healthy  atomic.Bool
	inflight atomic.Int64
	Breaker  *Breaker
}

func NewBackend(raw string) (*Backend, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid backend URL %q", raw)
	}
	b := &Backend{URL: u, Name: u.Host, Breaker: NewBreaker(5, 10*time.Second)}
	b.healthy.Store(true)
	return b, nil
}

func (b *Backend) Healthy() bool     { return b.healthy.Load() }
func (b *Backend) SetHealthy(v bool) { b.healthy.Store(v) }
func (b *Backend) Inflight() int64   { return b.inflight.Load() }
func (b *Backend) Acquire()          { b.inflight.Add(1) }
func (b *Backend) Release()          { b.inflight.Add(-1) }
func (b *Backend) Available() bool   { return b.Healthy() && b.Breaker.Ready() }

// Balancer picks a backend for a request key (client IP, user ID, ...).
// `exclude` lets the proxy retry on a different backend.
type Balancer interface {
	Pick(key string, exclude map[*Backend]bool) (*Backend, error)
	Backends() []*Backend
}

// ---------------------------------------------------------------- round robin

type RoundRobin struct {
	backends []*Backend
	next     atomic.Uint64
}

func NewRoundRobin(bs []*Backend) *RoundRobin { return &RoundRobin{backends: bs} }
func (r *RoundRobin) Backends() []*Backend    { return r.backends }

// Pick rotates over the currently available backends only, so a failed
// backend's share is spread evenly instead of all landing on its neighbour.
func (r *RoundRobin) Pick(_ string, exclude map[*Backend]bool) (*Backend, error) {
	live := make([]*Backend, 0, len(r.backends))
	for _, b := range r.backends {
		if b.Available() && !exclude[b] {
			live = append(live, b)
		}
	}
	if len(live) == 0 {
		return nil, ErrNoBackend
	}
	return live[(r.next.Add(1)-1)%uint64(len(live))], nil
}

// ------------------------------------------------------- least connections

// LeastConn uses "power of two random choices" over the live backends:
// sample two and take the one with fewer in-flight requests. It gets close
// to global least-conn without scanning or sharing a lock.
type LeastConn struct {
	backends []*Backend
	seed     atomic.Uint64
}

func NewLeastConn(bs []*Backend) *LeastConn { return &LeastConn{backends: bs} }
func (l *LeastConn) Backends() []*Backend   { return l.backends }

func (l *LeastConn) rand() uint64 { // splitmix64 over an atomic counter: lock-free
	z := l.seed.Add(0x9E3779B97F4A7C15)
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func (l *LeastConn) Pick(_ string, exclude map[*Backend]bool) (*Backend, error) {
	live := make([]*Backend, 0, len(l.backends))
	for _, b := range l.backends {
		if b.Available() && !exclude[b] {
			live = append(live, b)
		}
	}
	switch len(live) {
	case 0:
		return nil, ErrNoBackend
	case 1:
		return live[0], nil
	}
	a := live[l.rand()%uint64(len(live))]
	b := live[l.rand()%uint64(len(live))]
	if b.Inflight() < a.Inflight() {
		return b, nil
	}
	return a, nil
}

// --------------------------------------------------------- consistent hash

// ConsistentHash maps keys onto a ring of virtual nodes, so a client sticks
// to one backend, and adding or removing a backend only remaps ~1/N of keys.
// Unavailable backends are skipped by walking clockwise to the next point.
type ConsistentHash struct {
	backends []*Backend
	ring     []uint64
	owner    map[uint64]*Backend
}

func hash64(s string) uint64 {
	sum := sha1.Sum([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}

func NewConsistentHash(bs []*Backend, replicas int) *ConsistentHash {
	c := &ConsistentHash{backends: bs, owner: map[uint64]*Backend{}}
	for _, b := range bs {
		for i := 0; i < replicas; i++ {
			h := hash64(fmt.Sprintf("%s#%d", b.Name, i))
			c.ring = append(c.ring, h)
			c.owner[h] = b
		}
	}
	sort.Slice(c.ring, func(i, j int) bool { return c.ring[i] < c.ring[j] })
	return c
}

func (c *ConsistentHash) Backends() []*Backend { return c.backends }

func (c *ConsistentHash) Pick(key string, exclude map[*Backend]bool) (*Backend, error) {
	if len(c.ring) == 0 {
		return nil, ErrNoBackend
	}
	h := hash64(key)
	i := sort.Search(len(c.ring), func(i int) bool { return c.ring[i] >= h })
	for n := 0; n < len(c.ring); n++ {
		b := c.owner[c.ring[(i+n)%len(c.ring)]]
		if b.Available() && !exclude[b] {
			return b, nil
		}
	}
	return nil, ErrNoBackend
}

// ----------------------------------------------------------- circuit breaker

type BreakerState int

const (
	Closed BreakerState = iota
	Open
	HalfOpen
)

func (s BreakerState) String() string { return [...]string{"closed", "open", "half-open"}[s] }

// Breaker trips Open after `threshold` consecutive failures, rejects traffic
// for `cooldown`, then lets a single probe through (HalfOpen): success closes
// it, failure re-opens it.
type Breaker struct {
	mu        sync.Mutex
	state     BreakerState
	failures  int
	threshold int
	cooldown  time.Duration
	openedAt  time.Time
	probing   bool
	Now       func() time.Time
}

func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{threshold: threshold, cooldown: cooldown, Now: time.Now}
}

func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeHalfOpen()
	return b.state
}

func (b *Breaker) maybeHalfOpen() {
	if b.state == Open && b.Now().Sub(b.openedAt) >= b.cooldown {
		b.state = HalfOpen
		b.probing = false
	}
}

// Ready reports whether a request may be sent (claims the probe slot in HalfOpen).
func (b *Breaker) Ready() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeHalfOpen()
	switch b.state {
	case Closed:
		return true
	case HalfOpen:
		if !b.probing {
			return true
		}
	}
	return false
}

// Begin marks the start of a request (claims the HalfOpen probe).
func (b *Breaker) Begin() {
	b.mu.Lock()
	if b.state == HalfOpen {
		b.probing = true
	}
	b.mu.Unlock()
}

func (b *Breaker) Success() {
	b.mu.Lock()
	b.failures, b.state, b.probing = 0, Closed, false
	b.mu.Unlock()
}

func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	if b.state == HalfOpen || b.failures >= b.threshold {
		b.state, b.openedAt, b.probing = Open, b.Now(), false
	}
}
