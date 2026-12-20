package limiter

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (f *fakeClock) now() time.Time          { return f.t }
func (f *fakeClock) advance(d time.Duration) { f.t = f.t.Add(d) }

func TestTokenBucketBurstThenRefill(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	tb := NewTokenBucket(2, 5) // 2/s, burst 5
	tb.Now = clk.now
	for i := 0; i < 5; i++ {
		if d := tb.Allow("a"); !d.Allowed || d.Remaining != 4-i {
			t.Fatalf("request %d: %+v", i, d)
		}
	}
	d := tb.Allow("a")
	if d.Allowed || d.RetryAfter != 500*time.Millisecond {
		t.Fatalf("6th request should be denied with 500ms retry, got %+v", d)
	}
	if !tb.Allow("b").Allowed {
		t.Fatal("keys must be independent")
	}
	clk.advance(500 * time.Millisecond)
	if !tb.Allow("a").Allowed {
		t.Fatal("one token should have refilled")
	}
	clk.advance(time.Hour)
	for i := 0; i < 5; i++ {
		tb.Allow("a")
	}
	if tb.Allow("a").Allowed {
		t.Fatal("refill must be capped at burst")
	}
}

func TestTokenBucketSustainedRate(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	tb := NewTokenBucket(10, 1)
	tb.Now = clk.now
	allowed := 0
	for i := 0; i < 1000; i++ { // 10 s of traffic at 100 req/s
		if tb.Allow("k").Allowed {
			allowed++
		}
		clk.advance(10 * time.Millisecond)
	}
	if allowed < 99 || allowed > 101 {
		t.Fatalf("expected ~100 allowed at 10/s over 10s, got %d", allowed)
	}
}

func TestTokenBucketSweep(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	tb := NewTokenBucket(1, 2)
	tb.Now = clk.now
	for i := 0; i < 100; i++ {
		tb.Allow(fmt.Sprint(i))
	}
	clk.advance(time.Second)
	tb.Allow("fresh")
	if n := tb.Sweep(); n != 0 {
		t.Fatalf("swept %d buckets that were not yet full", n)
	}
	clk.advance(2 * time.Second)
	if n := tb.Sweep(); n != 101 || tb.Len() != 0 {
		t.Fatalf("sweep removed %d, %d left", n, tb.Len())
	}
}

func TestSlidingWindowSmoothsBoundaryBurst(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0).Truncate(time.Minute)}
	sw := NewSlidingWindow(10, time.Minute)
	sw.Now = clk.now
	clk.advance(59 * time.Second)
	for i := 0; i < 10; i++ {
		if !sw.Allow("k").Allowed {
			t.Fatalf("request %d in first window denied", i)
		}
	}
	// A fixed window would allow 10 more immediately after the boundary.
	clk.advance(2 * time.Second)
	allowed := 0
	for i := 0; i < 10; i++ {
		if sw.Allow("k").Allowed {
			allowed++
		}
	}
	if allowed > 1 {
		t.Fatalf("sliding window allowed %d right after boundary; expected ≤1", allowed)
	}
	d := sw.Allow("k")
	if d.Allowed || d.RetryAfter <= 0 {
		t.Fatalf("expected denial with retry-after, got %+v", d)
	}
	clk.advance(2 * time.Minute)
	if !sw.Allow("k").Allowed {
		t.Fatal("after two idle windows the quota resets")
	}
}

func TestConcurrentAllowIsExact(t *testing.T) {
	tb := NewTokenBucket(0.000001, 1000) // effectively no refill
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if tb.Allow("shared").Allowed {
					mu.Lock()
					allowed++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if allowed != 1000 {
		t.Fatalf("allowed %d, want exactly 1000 (burst)", allowed)
	}
}
