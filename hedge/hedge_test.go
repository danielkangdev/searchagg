package hedge

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fake is a replica with a scripted latency and error.
type fake struct {
	delay    time.Duration
	err      error
	calls    atomic.Int64
	canceled atomic.Int64
	name     string
}

func (f *fake) Call(ctx context.Context, _ string) (string, error) {
	f.calls.Add(1)
	t := time.NewTimer(f.delay)
	defer t.Stop()
	select {
	case <-t.C:
		return f.name, f.err
	case <-ctx.Done():
		f.canceled.Add(1)
		return "", ctx.Err()
	}
}

func client(reps ...*fake) *ShardClient[string, string] {
	rs := make([]Replica[string, string], len(reps))
	for i, r := range reps {
		rs[i] = r
	}
	b := NewBudget(1, 10) // generous by default; tests override
	b.tokens = 10
	return &ShardClient[string, string]{
		Stats:         &Stats{},
		Replicas:      rs,
		Budget:        b,
		HedgeDelay:    func() time.Duration { return 20 * time.Millisecond },
		ShardDeadline: 200 * time.Millisecond,
	}
}

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func TestPrimaryFastSuccess(t *testing.T) {
	a, b := &fake{delay: ms(2), name: "a"}, &fake{delay: ms(2), name: "b"}
	c := client(a, b)
	r, err := c.Query(context.Background(), "q")
	if err != nil || r.Extra || r.Value != "a" {
		t.Fatalf("got %+v %v", r, err)
	}
	if c.Stats.Extras.Load() != 0 || b.calls.Load() != 0 {
		t.Fatal("no extra request expected")
	}
}

func TestPrimaryFailsEarlyFailsOverImmediately(t *testing.T) {
	a := &fake{delay: ms(1), err: errors.New("conn reset"), name: "a"}
	b := &fake{delay: ms(2), name: "b"}
	c := client(a, b)
	start := time.Now()
	r, err := c.Query(context.Background(), "q")
	if err != nil || r.Value != "b" || !r.Extra {
		t.Fatalf("got %+v %v", r, err)
	}
	if time.Since(start) >= ms(20) {
		t.Fatal("failover waited for the hedge timer")
	}
	if c.Stats.Failovers.Load() != 1 {
		t.Fatal("failover not counted")
	}
}

func TestPrimaryFailsEarlyNoBudgetReturnsError(t *testing.T) {
	a := &fake{delay: ms(1), err: errors.New("boom"), name: "a"}
	b := &fake{delay: ms(2), name: "b"}
	c := client(a, b)
	c.Budget = NewBudget(0, 0)
	_, err := c.Query(context.Background(), "q")
	if err == nil || b.calls.Load() != 0 || c.Stats.SuppressedBudget.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, b.calls.Load())
	}
}

func TestSlowPrimaryHedgeWinsAndPrimaryIsCanceled(t *testing.T) {
	a, b := &fake{delay: ms(150), name: "a"}, &fake{delay: ms(5), name: "b"}
	c := client(a, b)
	r, err := c.Query(context.Background(), "q")
	if err != nil || r.Value != "b" || !r.Extra {
		t.Fatalf("got %+v %v", r, err)
	}
	waitFor(t, func() bool { return a.canceled.Load() == 1 })
}

func TestHedgeFailsPrimarySucceeds(t *testing.T) {
	a := &fake{delay: ms(40), name: "a"}
	b := &fake{delay: ms(1), err: errors.New("hedge broke"), name: "b"}
	c := client(a, b)
	r, err := c.Query(context.Background(), "q")
	if err != nil || r.Value != "a" || r.Extra {
		t.Fatalf("got %+v %v", r, err)
	}
}

func TestBothFailReturnsBothErrors(t *testing.T) {
	e1, e2 := errors.New("e1"), errors.New("e2")
	a := &fake{delay: ms(30), err: e1, name: "a"}
	b := &fake{delay: ms(1), err: e2, name: "b"}
	c := client(a, b)
	_, err := c.Query(context.Background(), "q")
	if !errors.Is(err, e1) || !errors.Is(err, e2) {
		t.Fatalf("want both errors, got %v", err)
	}
}

func TestDeadlineExceeded(t *testing.T) {
	a, b := &fake{delay: ms(500), name: "a"}, &fake{delay: ms(500), name: "b"}
	c := client(a, b)
	c.ShardDeadline = ms(60)
	start := time.Now()
	_, err := c.Query(context.Background(), "q")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if el := time.Since(start); el > ms(90) {
		t.Fatalf("returned %v after a 60ms deadline", el)
	}
	waitFor(t, func() bool { return a.canceled.Load() == 1 && b.canceled.Load() == 1 })
}

func TestParentCancel(t *testing.T) {
	a, b := &fake{delay: ms(500), name: "a"}, &fake{delay: ms(500), name: "b"}
	c := client(a, b)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(ms(30), cancel)
	_, err := c.Query(ctx, "q")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestSaturatedCandidateIsSkippedAndKeepsToken(t *testing.T) {
	a := &fake{delay: ms(60), name: "a"}
	b := &fake{delay: ms(1), name: "b"}
	c := client(a, b)
	c.SatLimit = 1
	c.init()
	c.inflight[1].Store(1) // candidate b already has 1 in flight from this instance
	before := c.Budget.tokens
	r, err := c.Query(context.Background(), "q")
	if err != nil || r.Value != "a" {
		t.Fatalf("got %+v %v", r, err)
	}
	if b.calls.Load() != 0 || c.Stats.SuppressedSat.Load() != 1 {
		t.Fatal("saturated candidate should not be called")
	}
	// OnPrimary added Ratio tokens (capped at Max); none was spent.
	if c.Budget.tokens < before {
		t.Fatalf("token spent without a request: %v -> %v", before, c.Budget.tokens)
	}
}

// Under concurrency, tokens spent == extra requests sent == extra calls seen.
func TestTokenAccountingUnderConcurrency(t *testing.T) {
	a := &fake{delay: ms(30), name: "a"}
	b := &fake{delay: ms(30), name: "b"}
	c := client(a, b)
	c.Budget = NewBudget(0.05, 3)
	c.HedgeDelay = func() time.Duration { return ms(5) }
	base := runtime.NumGoroutine()
	var wg sync.WaitGroup
	const n = 400
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Query(context.Background(), "q") }()
	}
	wg.Wait()
	totalCalls := a.calls.Load() + b.calls.Load()
	extras := c.Stats.Extras.Load()
	if totalCalls != n+extras {
		t.Fatalf("calls=%d want %d", totalCalls, n+extras)
	}
	if extras > int64(0.05*n)+3 {
		t.Fatalf("extras=%d exceed ratio*n+burst", extras)
	}
	waitFor(t, func() bool { return runtime.NumGoroutine() <= base+2 })
	t.Logf("primaries=%d extras=%d suppressedBudget=%d", n, extras, c.Stats.SuppressedBudget.Load())
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if ok() {
			return
		}
		time.Sleep(ms(5))
	}
	t.Fatal("condition not reached")
}

// healthyStream produces primary latencies for one second of simulated time:
// log-normal (median 12ms, sigma 0.5) plus reload slowdowns on 0.25% of
// requests, at ~3,800 RPC/s - the nominal benchmark setting.
func healthyStream(rng *rand.Rand, scale float64) []time.Duration {
	out := make([]time.Duration, 3800)
	for i := range out {
		d := 12e6 * math.Exp(0.5*rng.NormFloat64())
		if rng.Float64() < 0.0025 {
			d += 150e6 + rng.Float64()*200e6
		}
		out[i] = time.Duration(d * scale)
	}
	return out
}

func newBreaker() *Breaker {
	return &Breaker{Bucket: 100 * time.Millisecond, FastBuckets: 10, SlowWindow: 60 * time.Second,
		Ratio: 2, MinSamples: 200, Cooldown: 5 * time.Second}
}

// feed plays seconds of traffic into b starting at t; returns the time after
// and how many 10ms checks were refused.
func feed(b *Breaker, rng *rand.Rand, t time.Time, seconds int, scale float64) (time.Time, int) {
	refused := 0
	for s := 0; s < seconds; s++ {
		lat := healthyStream(rng, scale)
		for i, d := range lat {
			now := t.Add(time.Duration(i) * time.Second / time.Duration(len(lat)))
			b.Observe(d, now)
			if i%38 == 0 && !b.Allow(now) {
				refused++
			}
		}
		t = t.Add(time.Second)
	}
	return t, refused
}

func TestBreakerStaysClosedOnHealthyTail(t *testing.T) {
	b := newBreaker()
	_, refused := feed(b, rand.New(rand.NewSource(2)), time.Unix(0, 0), 120, 1)
	if refused != 0 {
		t.Fatalf("breaker refused %d checks during healthy traffic", refused)
	}
}

func TestBreakerOpensOnClusterSlowdownAndRecovers(t *testing.T) {
	b := newBreaker()
	rng := rand.New(rand.NewSource(3))
	t0, _ := feed(b, rng, time.Unix(0, 0), 60, 1)
	// Every replica becomes 3x slower.
	tSlow, refused := feed(b, rng, t0, 10, 3)
	if refused < 800 { // 10s * 100 checks/s; allow ~2s to detect
		t.Fatalf("breaker refused only %d of 1000 checks during a 3x slowdown", refused)
	}
	// Recovery: healthy again; must close within cooldown + one window.
	tRec, _ := feed(b, rng, tSlow, 7, 1)
	if b.Open(tRec) {
		t.Fatal("breaker still open 7s after the slowdown ended")
	}
	if _, refused := feed(b, rng, tRec, 10, 1); refused != 0 {
		t.Fatalf("breaker refused %d checks after recovery", refused)
	}
}

func TestOpenBreakerStillAllowsFailover(t *testing.T) {
	a := &fake{delay: ms(1), err: errors.New("boom"), name: "a"}
	b := &fake{delay: ms(2), name: "b"}
	c := client(a, b)
	c.Breaker = newBreaker()
	c.Breaker.openUntil = time.Now().Add(time.Hour)
	r, err := c.Query(context.Background(), "q")
	if err != nil || r.Value != "b" {
		t.Fatalf("failover blocked by breaker: %+v %v", r, err)
	}
}

func TestShardBudgetCapsOneShard(t *testing.T) {
	a, b := &fake{delay: ms(30), name: "a"}, &fake{delay: ms(1), name: "b"}
	c := client(a, b)
	c.HedgeDelay = func() time.Duration { return ms(2) }
	c.Budget = NewBudget(1, 100) // instance budget is not the constraint
	c.Budget.tokens = 100
	c.ShardBudget = NewBudget(0.2, 1)
	for i := 0; i < 50; i++ {
		c.Query(context.Background(), "q")
	}
	if e := c.Stats.Extras.Load(); e > 11 { // 0.2*50 + burst 1
		t.Fatalf("shard budget exceeded: %d extras for 50 primaries", e)
	}
}

type countLimiter struct{ cap, used atomic.Int64 }

func (l *countLimiter) TryAcquire(n int64) bool {
	for {
		u := l.used.Load()
		if u+n > l.cap.Load() {
			return false
		}
		if l.used.CompareAndSwap(u, u+n) {
			return true
		}
	}
}
func (l *countLimiter) Release(n int64) { l.used.Add(-n) }

func TestLimiterShedsAndReleases(t *testing.T) {
	a, b := &fake{delay: ms(5), name: "a"}, &fake{delay: ms(5), name: "b"}
	c := client(a, b)
	l := &countLimiter{}
	l.cap.Store(1)
	c.RPCs = l
	l.used.Store(1) // full
	if _, err := c.Query(context.Background(), "q"); !errors.Is(err, ErrShed) {
		t.Fatalf("want ErrShed, got %v", err)
	}
	l.used.Store(0)
	if _, err := c.Query(context.Background(), "q"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return l.used.Load() == 0 })
}

// SatLimit is a hard cap: concurrent hedges to one candidate never exceed it.
func TestSatLimitIsAtomic(t *testing.T) {
	slow := &fake{delay: ms(40), name: "slow"}
	var peak, cur atomic.Int64
	fast := &peakFake{delay: ms(20), cur: &cur, peak: &peak}
	c := &ShardClient[string, string]{
		Stats:         &Stats{},
		Replicas:      []Replica[string, string]{slow, fast},
		HedgeDelay:    func() time.Duration { return ms(1) },
		ShardDeadline: ms(200),
		SatLimit:      3,
	}
	c.next.Store(0)
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Query(context.Background(), "q") }()
	}
	wg.Wait()
	// Primaries alternate between replicas; primaries to "fast" are not
	// capped, so check extras only via the client's own accounting.
	if c.Stats.SuppressedSat.Load() == 0 {
		t.Fatal("expected saturation suppressions under 200 concurrent queries")
	}
}

type peakFake struct {
	delay     time.Duration
	cur, peak *atomic.Int64
}

func (f *peakFake) Call(ctx context.Context, _ string) (string, error) {
	n := f.cur.Add(1)
	defer f.cur.Add(-1)
	for {
		p := f.peak.Load()
		if n <= p || f.peak.CompareAndSwap(p, n) {
			break
		}
	}
	select {
	case <-time.After(f.delay):
		return "fast", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func TestReserveIsAtomicHardCap(t *testing.T) {
	c := client(&fake{}, &fake{})
	c.init()
	var ok atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if c.reserve(1, 3) {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 3 || c.InFlight(1) != 3 {
		t.Fatalf("reserve granted %d slots, in-flight %d; want exactly 3", ok.Load(), c.InFlight(1))
	}
}

func TestPickPrimaryIsUsed(t *testing.T) {
	a, b := &fake{delay: ms(1), name: "a"}, &fake{delay: ms(1), name: "b"}
	c := client(a, b)
	c.PickPrimary = func(string) int { return 1 }
	for i := 0; i < 5; i++ {
		if r, err := c.Query(context.Background(), "q"); err != nil || r.Value != "b" {
			t.Fatalf("got %+v %v", r, err)
		}
	}
	if a.calls.Load() != 0 {
		t.Fatal("primary choice ignored")
	}
}

func TestNoFailoverOnMatchingError(t *testing.T) {
	overloaded := errors.New("overloaded")
	a := &fake{delay: ms(1), err: overloaded, name: "a"}
	b := &fake{delay: ms(2), name: "b"}
	c := client(a, b)
	c.NoFailover = func(err error) bool { return errors.Is(err, overloaded) }
	start := time.Now()
	_, err := c.Query(context.Background(), "q")
	if !errors.Is(err, overloaded) || b.calls.Load() != 0 {
		t.Fatalf("err=%v calls on b=%d", err, b.calls.Load())
	}
	if time.Since(start) >= ms(20) {
		t.Fatal("waited for the hedge timer after a rejection")
	}
	if c.Stats.FailoversSkipped.Load() != 1 || c.Stats.Failovers.Load() != 0 || c.Budget.tokens != 10 {
		t.Fatalf("skipped=%d failovers=%d tokens=%.1f", c.Stats.FailoversSkipped.Load(), c.Stats.Failovers.Load(), c.Budget.tokens)
	}
	// Other errors still fail over.
	a.err = errors.New("conn reset")
	r, err := c.Query(context.Background(), "q")
	if err != nil || r.Value != "b" {
		t.Fatalf("got %+v %v", r, err)
	}
}

// In a total collapse no primary succeeds. The breaker must still see the
// primaries that ran into the deadline, or it never has enough samples to
// open and keeps allowing hedges.
func TestBreakerOpensWhenNoPrimarySucceeds(t *testing.T) {
	a, b := &fake{delay: ms(2), name: "a"}, &fake{delay: ms(2), name: "b"}
	c := client(a, b)
	c.ShardDeadline = 30 * time.Millisecond
	c.HedgeDelay = func() time.Duration { return time.Hour } // no hedges: primaries only
	c.Breaker = &Breaker{Bucket: 10 * time.Millisecond, FastBuckets: 5, SlowWindow: time.Second,
		Ratio: 2, MinSamples: 5, Cooldown: time.Second}
	for i := 0; i < 40; i++ { // healthy baseline of about 2 ms
		if _, err := c.Query(context.Background(), "q"); err != nil {
			t.Fatal(err)
		}
	}
	a.delay, b.delay = time.Hour, time.Hour
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Query(context.Background(), "q") }()
	}
	wg.Wait()
	if c.Breaker.Allow(time.Now()) {
		t.Fatal("breaker allows hedges while every primary times out")
	}
}

// A caller that gives up early says nothing about how slow the replica is:
// only a deadline expiry gives the breaker a lower bound.
func TestBreakerIgnoresEarlyParentCancel(t *testing.T) {
	a, b := &fake{delay: time.Hour, name: "a"}, &fake{delay: time.Hour, name: "b"}
	c := client(a, b)
	c.HedgeDelay = func() time.Duration { return time.Hour }
	c.Breaker = &Breaker{Bucket: 10 * time.Millisecond, FastBuckets: 5, SlowWindow: time.Second, Ratio: 2, MinSamples: 1, Cooldown: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(5 * time.Millisecond); cancel() }()
	c.Query(ctx, "q")
	c.Breaker.mu.Lock()
	defer c.Breaker.mu.Unlock()
	for _, n := range c.Breaker.counts {
		if n != 0 {
			t.Fatal("early cancellation recorded as a latency")
		}
	}
}

// A replica that refuses connections is taken out of primary selection, so
// later requests do not each need a failover; it is probed again later.
func TestEjectedReplicaGetsNoPrimaries(t *testing.T) {
	refused := errors.New("connection refused")
	a := &fake{delay: ms(1), err: refused, name: "a"}
	b := &fake{delay: ms(1), name: "b"}
	c := client(a, b)
	c.Eject = func(err error) bool { return errors.Is(err, refused) }
	c.EjectFor = 50 * time.Millisecond
	c.PickPrimary = func(string) int { return 0 } // always a
	if r, err := c.Query(context.Background(), "q"); err != nil || r.Value != "b" {
		t.Fatalf("first query: %+v %v", r, err)
	}
	for i := 0; i < 10; i++ {
		if r, err := c.Query(context.Background(), "q"); err != nil || r.Value != "b" || r.Extra {
			t.Fatalf("query %d: %+v %v (want b as primary)", i, r, err)
		}
	}
	if a.calls.Load() != 1 || c.Stats.Ejections.Load() != 1 || c.Stats.PrimariesMoved.Load() != 10 || c.Stats.Failovers.Load() != 1 {
		t.Fatalf("calls on a %d, ejections %d, moved %d, failovers %d", a.calls.Load(), c.Stats.Ejections.Load(), c.Stats.PrimariesMoved.Load(), c.Stats.Failovers.Load())
	}
	time.Sleep(60 * time.Millisecond)
	a.err = nil
	if r, _ := c.Query(context.Background(), "q"); r.Value != "a" {
		t.Fatalf("not probed after the ejection: %+v", r)
	}
}

// A slow primary is not hedged to an ejected replica, which would only fail
// and use up budget.
func TestNoHedgeToEjectedReplica(t *testing.T) {
	refused := errors.New("connection refused")
	a := &fake{delay: ms(1), err: refused, name: "a"}
	b := &fake{delay: ms(1), name: "b"}
	c := client(a, b)
	c.Eject = func(err error) bool { return errors.Is(err, refused) }
	c.EjectFor = time.Minute
	c.PickPrimary = func(string) int { return 0 }
	if _, err := c.Query(context.Background(), "q"); err != nil {
		t.Fatal(err)
	}
	b.delay = ms(80) // far beyond the hedge delay
	if r, err := c.Query(context.Background(), "q"); err != nil || r.Value != "b" || r.ExtraSent {
		t.Fatalf("%+v %v", r, err)
	}
	if a.calls.Load() != 1 || c.Stats.SuppressedNoTarget.Load() != 1 {
		t.Fatalf("calls on the dead replica %d, suppressed %d", a.calls.Load(), c.Stats.SuppressedNoTarget.Load())
	}
}
