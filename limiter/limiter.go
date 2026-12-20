// Package limiter provides per-key rate limiters: a token bucket (bursty
// traffic with a sustained rate) and a sliding-window counter (smooth
// fixed quotas without the boundary burst of naive fixed windows).
//
// Keys live in a sharded map to keep lock contention low, and idle keys are
// evicted so memory stays bounded under many distinct clients.
package limiter

import (
	"hash/fnv"
	"math"
	"sync"
	"time"
)

// Decision is the outcome of Allow, carrying data for X-RateLimit-* headers.
type Decision struct {
	Allowed    bool
	Limit      int
	Remaining  int
	RetryAfter time.Duration
}

type Limiter interface {
	Allow(key string) Decision
}

type Clock func() time.Time

const shards = 64

type shard[T any] struct {
	mu sync.Mutex
	m  map[string]*T
}

type shardedMap[T any] struct {
	s [shards]shard[T]
}

func newShardedMap[T any]() *shardedMap[T] {
	sm := &shardedMap[T]{}
	for i := range sm.s {
		sm.s[i].m = make(map[string]*T)
	}
	return sm
}

func (sm *shardedMap[T]) shardFor(key string) *shard[T] {
	h := fnv.New32a()
	h.Write([]byte(key))
	return &sm.s[h.Sum32()%shards]
}

// ---------------------------------------------------------------- token bucket

type bucket struct {
	tokens float64
	last   time.Time
}

// TokenBucket allows bursts of up to Burst requests, refilled continuously
// at Rate tokens per second. Refill is computed lazily on access, so an
// idle key costs nothing.
type TokenBucket struct {
	Rate  float64
	Burst int
	Now   Clock
	m     *shardedMap[bucket]
}

func NewTokenBucket(rate float64, burst int) *TokenBucket {
	return &TokenBucket{Rate: rate, Burst: burst, Now: time.Now, m: newShardedMap[bucket]()}
}

func (tb *TokenBucket) Allow(key string) Decision {
	now := tb.Now()
	sh := tb.m.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	b, ok := sh.m[key]
	if !ok {
		b = &bucket{tokens: float64(tb.Burst), last: now}
		sh.m[key] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(float64(tb.Burst), b.tokens+elapsed*tb.Rate)
		b.last = now
	}
	d := Decision{Limit: tb.Burst}
	if b.tokens >= 1-1e-9 { // tolerate float drift from many tiny refills
		b.tokens--
		d.Allowed = true
		b.tokens = math.Max(b.tokens, 0)
		d.Remaining = int(b.tokens + 1e-9)
		return d
	}
	d.RetryAfter = time.Duration((1 - b.tokens) / tb.Rate * float64(time.Second))
	return d
}

// Sweep removes buckets that have been idle long enough to be full again;
// they are indistinguishable from new buckets, so dropping them is lossless.
func (tb *TokenBucket) Sweep() int {
	now := tb.Now()
	full := time.Duration(float64(tb.Burst) / tb.Rate * float64(time.Second))
	n := 0
	for i := range tb.m.s {
		sh := &tb.m.s[i]
		sh.mu.Lock()
		for k, b := range sh.m {
			if now.Sub(b.last) >= full {
				delete(sh.m, k)
				n++
			}
		}
		sh.mu.Unlock()
	}
	return n
}

func (tb *TokenBucket) Len() int {
	n := 0
	for i := range tb.m.s {
		tb.m.s[i].mu.Lock()
		n += len(tb.m.s[i].m)
		tb.m.s[i].mu.Unlock()
	}
	return n
}

// --------------------------------------------------------- sliding window

type window struct {
	start     time.Time // start of the current fixed window
	curr, prv int
}

// SlidingWindow approximates a true sliding log with two counters: the
// estimate is prev*(1-elapsedFraction) + curr. This is the scheme Cloudflare
// describes; it uses O(1) memory per key and avoids the 2x burst a fixed
// window allows at its boundary.
type SlidingWindow struct {
	Limit  int
	Window time.Duration
	Now    Clock
	m      *shardedMap[window]
}

func NewSlidingWindow(limit int, win time.Duration) *SlidingWindow {
	return &SlidingWindow{Limit: limit, Window: win, Now: time.Now, m: newShardedMap[window]()}
}

func (sw *SlidingWindow) Allow(key string) Decision {
	now := sw.Now()
	sh := sw.m.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	w, ok := sh.m[key]
	aligned := now.Truncate(sw.Window)
	if !ok {
		w = &window{start: aligned}
		sh.m[key] = w
	}
	switch gap := aligned.Sub(w.start); {
	case gap >= 2*sw.Window:
		w.prv, w.curr = 0, 0
	case gap >= sw.Window:
		w.prv, w.curr = w.curr, 0
	}
	w.start = aligned
	frac := float64(now.Sub(aligned)) / float64(sw.Window)
	estimate := float64(w.prv)*(1-frac) + float64(w.curr)
	d := Decision{Limit: sw.Limit}
	if estimate+1 <= float64(sw.Limit) {
		w.curr++
		d.Allowed = true
		d.Remaining = sw.Limit - int(math.Ceil(estimate+1))
		return d
	}
	// Time until the weighted previous window has decayed enough for one more.
	if w.prv > 0 {
		need := (estimate + 1 - float64(sw.Limit)) / float64(w.prv) * float64(sw.Window)
		d.RetryAfter = time.Duration(need)
	} else {
		d.RetryAfter = aligned.Add(sw.Window).Sub(now)
	}
	return d
}
