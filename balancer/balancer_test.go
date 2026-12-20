package balancer

import (
	"fmt"
	"testing"
	"time"
)

func backends(t *testing.T, n int) []*Backend {
	var bs []*Backend
	for i := 0; i < n; i++ {
		b, err := NewBackend(fmt.Sprintf("http://10.0.0.%d:80", i+1))
		if err != nil {
			t.Fatal(err)
		}
		bs = append(bs, b)
	}
	return bs
}

func TestRoundRobinSkipsUnhealthy(t *testing.T) {
	bs := backends(t, 3)
	rr := NewRoundRobin(bs)
	bs[1].SetHealthy(false)
	counts := map[string]int{}
	for i := 0; i < 100; i++ {
		b, err := rr.Pick("", nil)
		if err != nil {
			t.Fatal(err)
		}
		counts[b.Name]++
	}
	if counts[bs[1].Name] != 0 || counts[bs[0].Name] < 40 || counts[bs[2].Name] < 40 {
		t.Fatalf("bad distribution %v", counts)
	}
	for _, b := range bs {
		b.SetHealthy(false)
	}
	if _, err := rr.Pick("", nil); err != ErrNoBackend {
		t.Fatalf("expected ErrNoBackend, got %v", err)
	}
}

func TestLeastConnPrefersIdle(t *testing.T) {
	bs := backends(t, 4)
	lc := NewLeastConn(bs)
	for i := 0; i < 50; i++ {
		bs[0].Acquire()
		bs[1].Acquire()
		bs[2].Acquire()
	}
	hits := 0
	for i := 0; i < 1000; i++ {
		b, _ := lc.Pick("", nil)
		if b == bs[3] {
			hits++
		}
	}
	// P(idle backend among two samples) = 1 - (3/4)^2 = 43.75%
	if hits < 350 || hits > 530 {
		t.Fatalf("idle backend picked %d/1000 times", hits)
	}
}

func TestConsistentHashStickinessAndMinimalRemap(t *testing.T) {
	bs := backends(t, 5)
	ch := NewConsistentHash(bs, 160)
	before := map[string]*Backend{}
	load := map[*Backend]int{}
	for i := 0; i < 10000; i++ {
		k := fmt.Sprintf("client-%d", i)
		b, _ := ch.Pick(k, nil)
		if again, _ := ch.Pick(k, nil); again != b {
			t.Fatal("same key must map to same backend")
		}
		before[k] = b
		load[b]++
	}
	for b, n := range load {
		if n < 1400 || n > 2600 { // ideal 2000 each
			t.Fatalf("backend %s has skewed load %d", b.Name, n)
		}
	}
	bs[2].SetHealthy(false)
	moved := 0
	for k, old := range before {
		b, _ := ch.Pick(k, nil)
		if b != old {
			moved++
			if old != bs[2] {
				t.Fatalf("key %s moved off a healthy backend", k)
			}
		}
	}
	if moved != load[bs[2]] {
		t.Fatalf("moved %d keys, expected exactly the %d on the failed backend", moved, load[bs[2]])
	}
}

func TestExcludeForRetries(t *testing.T) {
	bs := backends(t, 2)
	rr := NewRoundRobin(bs)
	b, _ := rr.Pick("", map[*Backend]bool{bs[0]: true})
	if b != bs[1] {
		t.Fatal("excluded backend was picked")
	}
}

func TestBreakerLifecycle(t *testing.T) {
	now := time.Unix(0, 0)
	br := NewBreaker(3, 10*time.Second)
	br.Now = func() time.Time { return now }
	for i := 0; i < 2; i++ {
		br.Failure()
	}
	if br.State() != Closed {
		t.Fatal("should stay closed below threshold")
	}
	br.Failure()
	if br.State() != Open || br.Ready() {
		t.Fatal("should open at threshold and reject")
	}
	now = now.Add(10 * time.Second)
	if br.State() != HalfOpen || !br.Ready() {
		t.Fatal("should half-open after cooldown")
	}
	br.Begin()
	if br.Ready() {
		t.Fatal("only one probe allowed while half-open")
	}
	br.Failure()
	if br.State() != Open {
		t.Fatal("failed probe re-opens")
	}
	now = now.Add(10 * time.Second)
	br.Ready()
	br.Begin()
	br.Success()
	if br.State() != Closed || !br.Ready() {
		t.Fatal("successful probe closes")
	}
}
