package admit

import (
	"sync"
	"testing"
	"time"
)

func cfg() Config {
	return Config{Target: 50 * time.Millisecond, Window: time.Second, Initial: 10, Min: 1, Max: 100, Increase: 2, Beta: 0.5}
}

func TestShedsAtLimit(t *testing.T) {
	c := New(cfg(), 3)
	now := time.Unix(0, 0)
	for i := 0; i < 10; i++ {
		if !c.TryAcquire(now) {
			t.Fatalf("fan-out %d refused below the limit", i)
		}
	}
	if c.TryAcquire(now) {
		t.Fatal("fan-out admitted above the limit")
	}
	c.Release()
	if !c.TryAcquire(now) {
		t.Fatal("released slot not reusable")
	}
	if c.Shed.Load() != 1 || c.Admitted.Load() != 11 {
		t.Fatalf("admitted %d shed %d", c.Admitted.Load(), c.Shed.Load())
	}
}

// A standing queue on most replicas cuts the limit; the cut is proportional
// to the excess and at most a half.
func TestMultiplicativeDecrease(t *testing.T) {
	c := New(cfg(), 3)
	now := time.Unix(0, 0)
	c.TryAcquire(now)
	c.Release()
	for r := 0; r < 3; r++ {
		c.Observe(r, 70*time.Millisecond, now) // excess 20/50 -> factor 0.8
	}
	now = now.Add(time.Second)
	c.TryAcquire(now)
	if got := c.Limit(); got < 7.99 || got > 8.01 {
		t.Fatalf("limit %.3f, want 8", got)
	}
	for r := 0; r < 3; r++ {
		c.Observe(r, time.Second, now)
	}
	c.TryAcquire(now.Add(time.Second))
	if got := c.Limit(); got < 3.99 || got > 4.01 {
		t.Fatalf("limit %.3f, want 4 (cut capped at a half)", got)
	}
}

// The window minimum ignores a burst: one large report per replica among
// small ones does not cut the limit.
func TestWindowMinimumIgnoresBurst(t *testing.T) {
	c := New(cfg(), 3)
	now := time.Unix(0, 0)
	for i := 0; i < 10; i++ {
		c.TryAcquire(now)
	}
	for r := 0; r < 3; r++ {
		c.Observe(r, 400*time.Millisecond, now)
		c.Observe(r, 5*time.Millisecond, now.Add(10*time.Millisecond))
	}
	c.TryAcquire(now.Add(time.Second))
	if got := c.Limit(); got != 12 {
		t.Fatalf("limit %.3f, want 12 (+2, busy window)", got)
	}
}

// One queueing replica out of three is not overload: the median decides.
func TestMedianIgnoresOneReplica(t *testing.T) {
	c := New(cfg(), 3)
	now := time.Unix(0, 0)
	c.TryAcquire(now)
	c.Observe(0, time.Second, now)
	c.Observe(1, time.Millisecond, now)
	c.Observe(2, time.Millisecond, now)
	c.TryAcquire(now.Add(time.Second))
	if c.Limit() < 10 {
		t.Fatalf("limit cut to %.3f by one replica", c.Limit())
	}
}

// An idle limit does not grow: the next overload must not be admitted in full.
func TestNoGrowthWhenIdle(t *testing.T) {
	c := New(cfg(), 1)
	now := time.Unix(0, 0)
	for w := 0; w < 20; w++ {
		c.TryAcquire(now) // 1 in flight, well under half of 10
		c.Observe(0, 0, now)
		c.Release()
		now = now.Add(time.Second)
	}
	if c.Limit() != 10 {
		t.Fatalf("idle limit grew to %.3f", c.Limit())
	}
}

// Without reports (no queue in the shard model) the limit never moves.
func TestNoReportsNoChange(t *testing.T) {
	c := New(cfg(), 2)
	now := time.Unix(0, 0)
	for w := 0; w < 5; w++ {
		for i := 0; i < 10; i++ {
			c.TryAcquire(now)
		}
		for i := 0; i < 10; i++ {
			c.Release()
		}
		now = now.Add(time.Second)
	}
	if c.Limit() != 10 {
		t.Fatalf("limit %.3f without reports", c.Limit())
	}
	if _, ok := c.Signal(); ok {
		t.Fatal("signal without reports")
	}
}

func TestBounds(t *testing.T) {
	c := New(Config{Target: time.Millisecond, Window: time.Second, Initial: 2, Min: 0, Max: 3, Increase: 5, Beta: 1}, 1)
	now := time.Unix(0, 0)
	for w := 0; w < 10; w++ {
		c.TryAcquire(now)
		c.Observe(0, time.Second, now)
		now = now.Add(time.Second)
	}
	if c.Limit() != 1 {
		t.Fatalf("limit %.3f below Min 1", c.Limit())
	}
	c2 := New(Config{Target: time.Second, Window: time.Second, Initial: 2, Max: 3, Increase: 5, Beta: 1}, 1)
	for w := 0; w < 10; w++ {
		c2.TryAcquire(now)
		c2.TryAcquire(now)
		c2.Observe(0, 0, now)
		now = now.Add(time.Second)
	}
	if c2.Limit() != 3 {
		t.Fatalf("limit %.3f above Max 3", c2.Limit())
	}
}

func TestConcurrentUse(t *testing.T) {
	c := New(cfg(), 4)
	var wg sync.WaitGroup
	start := time.Now()
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				now := start.Add(time.Duration(i) * time.Millisecond)
				if c.TryAcquire(now) {
					c.Observe(g%4, time.Duration(i%100)*time.Millisecond, now)
					c.Release()
				}
			}
		}(g)
	}
	wg.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inflight != 0 {
		t.Fatalf("in flight %d after all released", c.inflight)
	}
}

// With Mean, a replica whose waits are mostly long counts as queueing even
// if one request found a free worker.
func TestMeanSeesTypicalWait(t *testing.T) {
	cf := cfg()
	cf.Mean = true
	c := New(cf, 1)
	now := time.Unix(0, 0)
	c.TryAcquire(now)
	c.Observe(0, 0, now)
	c.Observe(0, 140*time.Millisecond, now)
	c.Observe(0, 160*time.Millisecond, now) // mean 100ms: excess 1 -> factor 0.5
	c.TryAcquire(now.Add(time.Second))
	if got := c.Limit(); got != 5 {
		t.Fatalf("limit %.3f, want 5", got)
	}
	if d, _ := c.Signal(); d != 100*time.Millisecond {
		t.Fatalf("signal %v, want 100ms", d)
	}
}

func TestReset(t *testing.T) {
	cf := cfg()
	cf.Mean = true
	c := New(cf, 2)
	now := time.Unix(0, 0)
	c.TryAcquire(now)
	c.Observe(0, time.Second, now)
	c.TryAcquire(now.Add(time.Second)) // cut to 5
	c.Release()
	c.Release()
	c.Observe(1, time.Second, now.Add(time.Second)) // open window with a report
	c.Reset()
	if c.Limit() != 10 || c.Admitted.Load() != 0 || c.Shed.Load() != 0 {
		t.Fatalf("limit %.1f admitted %d shed %d after reset", c.Limit(), c.Admitted.Load(), c.Shed.Load())
	}
	if _, ok := c.Signal(); ok {
		t.Fatal("signal kept across reset")
	}
	// The report from before the reset must not reach the next window.
	later := now.Add(time.Hour)
	c.TryAcquire(later)
	c.TryAcquire(later.Add(time.Second))
	if _, ok := c.Signal(); ok || c.Limit() != 10 {
		t.Fatalf("old report used after reset: limit %.1f", c.Limit())
	}
}

// With the window minimum, one reply that found a free worker would hide
// every expiry of that replica in the window. When expiries are the
// majority of a replica's samples, their minimum is its value.
func TestExpiriesOutvoteOneFastReply(t *testing.T) {
	c := New(cfg(), 2) // window minimum, the default
	now := time.Unix(0, 0)
	c.TryAcquire(now)
	for r := 0; r < 2; r++ {
		c.Observe(r, 0, now)
		for i := 0; i < 5; i++ {
			c.ObserveExpiry(r, time.Duration(100+i)*time.Millisecond, now)
		}
	}
	c.TryAcquire(now.Add(time.Second))
	if d, _ := c.Signal(); d != 100*time.Millisecond || c.Limit() != 5 {
		t.Fatalf("signal %v limit %.1f, want 100ms and 5", d, c.Limit())
	}
}

// Expiries in the minority do not decide the minimum: replies show that
// most requests got a worker.
func TestMinorityExpiriesKeepMinimum(t *testing.T) {
	c := New(cfg(), 1)
	now := time.Unix(0, 0)
	c.TryAcquire(now)
	c.Observe(0, 0, now)
	c.Observe(0, time.Millisecond, now)
	c.ObserveExpiry(0, time.Second, now)
	c.TryAcquire(now.Add(time.Second))
	if d, _ := c.Signal(); d != 0 {
		t.Fatalf("signal %v, want 0", d)
	}
}

// With the mean, an expiry is one more sample.
func TestMeanIncludesExpiries(t *testing.T) {
	cf := cfg()
	cf.Mean = true
	c := New(cf, 1)
	now := time.Unix(0, 0)
	c.TryAcquire(now)
	c.Observe(0, 0, now)
	c.ObserveExpiry(0, 100*time.Millisecond, now)
	c.TryAcquire(now.Add(time.Second))
	if d, _ := c.Signal(); d != 50*time.Millisecond {
		t.Fatalf("signal %v, want 50ms", d)
	}
}

// The blind spot of the median, at the layout of the real load test: 4
// shards x 2 replicas, replica 3 dead (no reports) and its partner, replica
// 2, carrying the whole shard with a long queue. Every query needs that
// shard, yet the median of the replicas does not move. The largest value
// (Quantile 1) sees it, at the cost of reacting to any one slow replica.
func TestOneOverloadedShardAndTheQuantile(t *testing.T) {
	for _, tc := range []struct {
		q       float64
		wantCut bool
	}{{0.5, false}, {1, true}} {
		cf := cfg()
		cf.Quantile = tc.q
		c := New(cf, 8)
		now := time.Unix(0, 0)
		c.TryAcquire(now)
		for r := 0; r < 8; r++ {
			switch r {
			case 2:
				c.Observe(r, 200*time.Millisecond, now)
			case 3: // dead
			default:
				c.Observe(r, time.Millisecond, now)
			}
		}
		before := c.Limit()
		c.TryAcquire(now.Add(time.Second))
		if cut := c.Limit() < before; cut != tc.wantCut {
			t.Errorf("quantile %v: limit %.1f -> %.1f, cut %v, want %v", tc.q, before, c.Limit(), cut, tc.wantCut)
		}
	}
}
