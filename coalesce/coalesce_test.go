package coalesce

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Result is a test value: immutable, with a snapshot and a size.
type Result struct {
	docs     []string
	snapshot int64
	stale    bool
}

func NewResult(docs []string, snap int64) *Result {
	return &Result{docs: append([]string(nil), docs...), snapshot: snap}
}
func (r *Result) Docs() []string  { return append([]string(nil), r.docs...) }
func (r *Result) Snapshot() int64 { return r.snapshot }
func (r *Result) Bytes() int      { return 16 * len(r.docs) }
func (r *Result) IsStale() bool   { return r.stale }
func (r *Result) Stale() *Result  { c := *r; c.stale = true; return &c }

// blocker returns an fn that blocks until release is closed.
func blocker(release chan struct{}, snap int64) func() (*Result, error) {
	return func() (*Result, error) {
		<-release
		return NewResult([]string{"d"}, snap), nil
	}
}

// Scenario from the review: waiter A detaches L1, a new request starts L2,
// then waiter B (still holding L1) detaches. Plain Forget evicts L2 and the
// next request starts a third leader; ForgetIf does not.
func runForgetScenario(t *testing.T, safe bool) int64 {
	g := NewGroup[*Result](0)
	r1, r2, r3 := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(r1)
	defer close(r2)
	defer close(r3)

	c1, leader, _ := g.Join("k", blocker(r1, 1))
	if !leader {
		t.Fatal("first call must lead")
	}
	forget := func(c *Call[*Result]) {
		if safe {
			g.ForgetIf("k", c)
		} else {
			g.ForgetUnsafe("k")
		}
	}
	forget(c1) // waiter A stalls
	c2, leader, _ := g.Join("k", blocker(r2, 2))
	if !leader || c2 == c1 {
		t.Fatal("expected a new leader after the stall")
	}
	forget(c1) // waiter B of the OLD call stalls later
	c3, _, _ := g.Join("k", blocker(r3, 3))
	if safe && c3 != c2 {
		t.Fatal("ForgetIf must not evict the newer leader")
	}
	return g.Leaders.Load()
}

func TestForgetRace(t *testing.T) {
	if n := runForgetScenario(t, false); n != 3 {
		t.Fatalf("plain Forget: want 3 leaders (bug reproduced), got %d", n)
	}
	if n := runForgetScenario(t, true); n != 2 {
		t.Fatalf("ForgetIf: want 2 leaders, got %d", n)
	}
}

func TestMaxFlightsPerKeyBoundsDetachedLeaders(t *testing.T) {
	g := NewGroup[*Result](2)
	r := make(chan struct{})
	defer close(r)
	c1, _, _ := g.Join("k", blocker(r, 1))
	g.ForgetIf("k", c1)
	c2, _, _ := g.Join("k", blocker(r, 2))
	g.ForgetIf("k", c2)
	if _, _, err := g.Join("k", blocker(r, 3)); !errors.Is(err, ErrTooManyFlights) {
		t.Fatalf("want ErrTooManyFlights, got %v", err)
	}
}

func TestCacheKeepsNewest(t *testing.T) {
	s := NewCache[*Result](1<<20, time.Minute)
	s.Put("k", NewResult([]string{"new"}, 200))
	if s.Put("k", NewResult([]string{"old"}, 100)) {
		t.Fatal("late old leader overwrote a newer result")
	}
	if r, _ := s.Get("k"); r.Docs()[0] != "new" {
		t.Fatal("wrong result kept")
	}
}

func TestCacheTTL(t *testing.T) {
	now := time.Unix(0, 0)
	s := NewCache[*Result](1<<20, time.Minute)
	s.Now = func() time.Time { return now }
	s.Put("k", NewResult([]string{"a"}, 1))
	now = now.Add(61 * time.Second)
	if _, ok := s.Get("k"); ok {
		t.Fatal("expired entry served")
	}
	if s.Bytes() != 0 || s.Len() != 0 {
		t.Fatal("expired entry not removed")
	}
}

func TestCacheByteBoundEvictsLRU(t *testing.T) {
	s := NewCache[*Result](16*10*3, time.Minute) // room for three 10-doc results
	ten := make([]string, 10)
	for i, k := range []string{"a", "b", "c"} {
		s.Put(k, NewResult(ten, int64(i+1)))
	}
	s.Get("a") // a is now most recent; b is least recent
	s.Put("d", NewResult(ten, 9))
	if _, ok := s.Get("b"); ok {
		t.Fatal("LRU entry b should have been evicted")
	}
	if _, ok := s.Get("a"); !ok {
		t.Fatal("recently used a was evicted")
	}
	if s.Bytes() > 16*10*3 {
		t.Fatalf("bytes %d over bound", s.Bytes())
	}
}

func TestSharedResultIsImmutable(t *testing.T) {
	r := NewResult([]string{"a", "b"}, 1)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); _ = r.Stale().IsStale() }()
		go func() { defer wg.Done(); d := r.Docs(); d[0] = "mutated" }()
	}
	wg.Wait()
	if r.IsStale() || r.Docs()[0] != "a" {
		t.Fatal("shared result was modified")
	}
}

func TestRPCLimiterChargesWholeFanout(t *testing.T) {
	l := NewRPCLimiter(256)
	for i := 0; i < 4; i++ {
		if !l.TryAcquire(64) {
			t.Fatalf("fan-out %d should fit", i)
		}
	}
	if l.TryAcquire(64) {
		t.Fatal("fifth 64-shard fan-out must be refused at 256 units")
	}
}

// Stress: many requests on one hot key, random stalls detach the current
// leader. The flight limit must hold at every moment.
func TestStressFlightLimitHolds(t *testing.T) {
	g := NewGroup[*Result](2)
	var running, maxRunning atomic.Int64
	fn := func() (*Result, error) {
		n := running.Add(1)
		for {
			m := maxRunning.Load()
			if n <= m || maxRunning.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(time.Duration(rand.Intn(3)+1) * time.Millisecond)
		running.Add(-1)
		return NewResult([]string{"d"}, time.Now().UnixNano()), nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 2000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, _, err := g.Join("hot", fn)
			if err != nil {
				return // would serve stale or degrade
			}
			select {
			case <-c.Done():
			case <-time.After(time.Duration(rand.Intn(2)) * time.Millisecond):
				g.ForgetIf("hot", c) // stall: detach this generation only
			}
		}()
	}
	wg.Wait()
	if maxRunning.Load() > 2 {
		t.Fatalf("flight limit broken: %d concurrent fan-outs", maxRunning.Load())
	}
	t.Logf("requests=2000 leaders=%d maxConcurrent=%d", g.Leaders.Load(), maxRunning.Load())
}

// Same load as the stress test, with plain Forget and no flight limit, to
// show how many extra fan-outs the original design allows.
func TestStressNaiveForgetForComparison(t *testing.T) {
	g := NewGroup[*Result](0)
	var running, maxRunning atomic.Int64
	fn := func() (*Result, error) {
		n := running.Add(1)
		for {
			m := maxRunning.Load()
			if n <= m || maxRunning.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(time.Duration(rand.Intn(3)+1) * time.Millisecond)
		running.Add(-1)
		return NewResult([]string{"d"}, 1), nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 2000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, _, _ := g.Join("hot", fn)
			select {
			case <-c.Done():
			case <-time.After(time.Duration(rand.Intn(2)) * time.Millisecond):
				g.ForgetUnsafe("hot")
			}
		}()
	}
	wg.Wait()
	t.Logf("naive: requests=2000 leaders=%d maxConcurrent=%d", g.Leaders.Load(), maxRunning.Load())
}

func TestStressForgetIfNoLimitForComparison(t *testing.T) {
	g := NewGroup[*Result](0)
	var running, maxRunning atomic.Int64
	fn := func() (*Result, error) {
		n := running.Add(1)
		for {
			m := maxRunning.Load()
			if n <= m || maxRunning.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(time.Duration(rand.Intn(3)+1) * time.Millisecond)
		running.Add(-1)
		return NewResult([]string{"d"}, 1), nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 2000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, _, _ := g.Join("hot", fn)
			select {
			case <-c.Done():
			case <-time.After(time.Duration(rand.Intn(2)) * time.Millisecond):
				g.ForgetIf("hot", c)
			}
		}()
	}
	wg.Wait()
	t.Logf("forgetIf-only: requests=2000 leaders=%d maxConcurrent=%d", g.Leaders.Load(), maxRunning.Load())
}
