// Package hedge implements a per-shard client that sends at most one extra
// request (a hedge or a failover) to a different replica.
//
// Invariants checked by the tests:
//   - A budget token is taken only when the extra request is actually sent.
//   - Saturation is checked on the candidate replica, and the in-flight slot
//     on that replica is reserved atomically (CAS), so SatLimit is a hard cap
//     on extra requests from this client.
//   - Two budget layers: an instance-wide budget (total extra traffic) and a
//     per-shard budget (protects the surviving replicas of one slow shard).
//   - At most two requests per call; the loser is cancelled.
//   - A primary that fails early triggers an immediate failover, unless
//     NoFailover matches the error.
//   - A breaker turns hedging off when hedges stop winning (all replicas slow).
package hedge

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Replica is one copy of a shard.
type Replica[Req, Resp any] interface {
	Call(ctx context.Context, req Req) (Resp, error)
}

// Limiter caps RPCs in flight (e.g. coalesce.RPCLimiter). Optional.
type Limiter interface {
	TryAcquire(n int64) bool
	Release(n int64)
}

// Budget is a proportional token bucket: every primary deposits Ratio tokens,
// capped at Max; every extra request spends one. Long-run extra/primary <=
// Ratio; a short window can exceed it by at most Max tokens.
type Budget struct {
	mu     sync.Mutex
	tokens float64
	Ratio  float64
	Max    float64
}

// NewBudget starts full (Max tokens), so a cold client can hedge at once;
// the long-run bound is still Ratio.
func NewBudget(ratio, max float64) *Budget { return &Budget{Ratio: ratio, Max: max, tokens: max} }

func (b *Budget) OnPrimary() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.tokens += b.Ratio
	if b.tokens > b.Max {
		b.tokens = b.Max
	}
	b.mu.Unlock()
}

func (b *Budget) TryTake() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

func (b *Budget) Refund() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.tokens++
	b.mu.Unlock()
}

// Breaker turns hedging off during a cluster-wide slowdown, when every
// replica is slow and an extra request can only add load.
//
// Signal: mean primary latency over the last FastBuckets buckets versus a
// slow EWMA of per-bucket means. It opens when fast > Ratio * slow. A
// win-rate signal is NOT used: with a p95 trigger most hedges lose even in a
// healthy cluster (the primary is usually just slightly slow), so a low win
// rate does not mean "all replicas are slow". Failovers are never blocked.
type Breaker struct {
	Bucket      time.Duration // e.g. 100ms
	FastBuckets int           // e.g. 10 -> 1s window
	SlowWindow  time.Duration // EWMA horizon, e.g. 60s
	Ratio       float64       // e.g. 2
	MinSamples  int           // per fast window before judging
	Cooldown    time.Duration

	mu        sync.Mutex
	sums      []float64
	counts    []int
	cur       int
	curStart  time.Time
	slow      float64
	slowInit  bool
	openUntil time.Time
}

func (b *Breaker) roll(now time.Time) {
	if b.sums == nil {
		b.sums, b.counts, b.curStart = make([]float64, b.FastBuckets), make([]int, b.FastBuckets), now
	}
	for now.Sub(b.curStart) >= b.Bucket {
		if n := b.counts[b.cur]; n > 0 {
			m := b.sums[b.cur] / float64(n)
			a := float64(b.Bucket) / float64(b.SlowWindow)
			if !b.slowInit {
				b.slow, b.slowInit = m, true
			} else if !now.Before(b.openUntil) {
				// Do not let a slowdown we are reacting to become the baseline.
				b.slow = b.slow*(1-a) + m*a
			}
		}
		b.cur = (b.cur + 1) % b.FastBuckets
		b.sums[b.cur], b.counts[b.cur] = 0, 0
		b.curStart = b.curStart.Add(b.Bucket)
		if now.Sub(b.curStart) > time.Duration(b.FastBuckets)*b.Bucket {
			b.curStart = now // idle gap: skip ahead
		}
	}
}

// Observe records one primary latency: a successful one, or a lower bound
// for a primary that never answered (cancelled by its hedge or by the
// deadline). Without the bounds, a total collapse leaves the breaker with
// too few samples to judge, and it keeps allowing hedges.
func (b *Breaker) Observe(d time.Duration, now time.Time) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.roll(now)
	b.sums[b.cur] += float64(d)
	b.counts[b.cur]++
}

// Allow reports whether hedges may be sent now.
func (b *Breaker) Allow(now time.Time) bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.roll(now)
	if now.Before(b.openUntil) {
		return false
	}
	if !b.slowInit {
		return true
	}
	var sum float64
	n := 0
	for i := range b.sums {
		sum += b.sums[i]
		n += b.counts[i]
	}
	if n >= b.MinSamples && sum/float64(n) > b.Ratio*b.slow {
		b.openUntil = now.Add(b.Cooldown)
		return false
	}
	return true
}

func (b *Breaker) Open(now time.Time) bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return now.Before(b.openUntil)
}

// LatencyTracker keeps the last N primary latencies and serves their p95,
// recomputed every recomputeEvery samples.
//
// A primary cancelled because its hedge answered first has no latency, only
// a lower bound: it took longer than the time it ran. Dropping it removes
// the slowest samples, so the p95 comes out low and more than 5% of requests
// cross it (the hedge rate exceeds the target; see TestTrackerBias). With
// Censored set, ObserveCensored keeps such a bound as a right-censored
// sample and the p95 is read from the Kaplan-Meier estimate of the latency
// distribution over the window. Without it, ObserveCensored does nothing.
type LatencyTracker struct {
	Censored bool

	mu    sync.Mutex
	buf   []sample
	i     int
	full  bool
	p95   atomic.Int64
	every int
	seen  int
}

type sample struct {
	d        time.Duration
	censored bool // the latency is only known to be above d
}

func NewLatencyTracker(n, recomputeEvery int, initial time.Duration) *LatencyTracker {
	t := &LatencyTracker{buf: make([]sample, n), every: recomputeEvery}
	t.p95.Store(int64(initial))
	return t
}

// Observe records one completed primary latency.
func (t *LatencyTracker) Observe(d time.Duration) { t.add(sample{d, false}) }

// ObserveCensored records a primary that was cancelled after running for d.
func (t *LatencyTracker) ObserveCensored(d time.Duration) {
	if t.Censored {
		t.add(sample{d, true})
	}
}

func (t *LatencyTracker) add(x sample) {
	t.mu.Lock()
	t.buf[t.i] = x
	t.i = (t.i + 1) % len(t.buf)
	if t.i == 0 {
		t.full = true
	}
	t.seen++
	if t.seen%t.every != 0 {
		t.mu.Unlock()
		return
	}
	n := len(t.buf)
	if !t.full {
		n = t.i
	}
	s := append([]sample(nil), t.buf[:n]...)
	t.mu.Unlock()
	t.p95.Store(int64(quantile95(s)))
}

// quantile95 returns the smallest latency at which the Kaplan-Meier
// survival estimate falls below 5%. Without censored samples this is the
// order statistic at index len*95/100, as before censoring was added. If
// censoring leaves the estimate above 5% at the last event, it returns the
// largest sample: the p95 is at least that.
func quantile95(s []sample) time.Duration {
	sort.Slice(s, func(a, b int) bool {
		if s[a].d != s[b].d {
			return s[a].d < s[b].d
		}
		return !s[a].censored && s[b].censored // events first on ties
	})
	surv := 1.0
	for i, x := range s {
		if x.censored {
			continue
		}
		surv *= 1 - 1/float64(len(s)-i)
		if surv < 0.05-1e-9 {
			return x.d
		}
	}
	return s[len(s)-1].d
}

func (t *LatencyTracker) P95() time.Duration { return time.Duration(t.p95.Load()) }

// Stats counts outcomes atomically. Suppressed* split hedge attempts that did
// not go out by reason, so exceed-threshold = Extras(hedge) + suppressed.
type Stats struct {
	Primaries          atomic.Int64
	Extras             atomic.Int64 // hedges + failovers actually sent
	Failovers          atomic.Int64
	SuppressedBudget   atomic.Int64
	SuppressedSat      atomic.Int64
	SuppressedNoTarget atomic.Int64
	SuppressedBreaker  atomic.Int64
	SuppressedLimiter  atomic.Int64
	ShedPrimaries      atomic.Int64
	FailoversSkipped   atomic.Int64 // failovers not sent because NoFailover matched
	Ejections          atomic.Int64 // replicas taken out of primary selection
	PrimariesMoved     atomic.Int64 // primaries sent elsewhere because of an ejection
	ExtraWins          atomic.Int64
	FailoverWins       atomic.Int64 // subset of ExtraWins sent as failovers
}

// ShardClient talks to the replicas of one shard.
type ShardClient[Req, Resp any] struct {
	Replicas      []Replica[Req, Resp]
	Budget        *Budget // instance-wide, shared across shards; nil = unlimited
	ShardBudget   *Budget // this shard only; nil = unlimited
	HedgeDelay    func() time.Duration
	ShardDeadline time.Duration // cap per call; 0 = parent deadline only
	SatLimit      int64         // max in-flight from this client to one replica for extras; 0 = none
	Overloaded    func(replica int) bool
	RPCs          Limiter
	Breaker       *Breaker
	Tracker       *LatencyTracker
	DisableHedge  bool // failover on error still happens
	// NoFailover, if set, reports errors after which no failover is sent,
	// such as an overload rejection: in a cluster-wide overload the other
	// replicas are overloaded too, and a failover only adds load.
	NoFailover func(error) bool
	// Eject, if set with EjectFor > 0, reports errors after which the
	// replica is taken out of primary selection for EjectFor (outlier
	// ejection), such as a refused connection: a dead replica would
	// otherwise get its share of primaries, and each would need a failover
	// from the budget. When the time is up, the next primary probes it.
	Eject    func(error) bool
	EjectFor time.Duration
	Stats    *Stats
	// PickPrimary chooses the primary replica for a request; nil = round robin.
	// A hash of the request id spreads load like round robin but sends the same
	// request to the same replica in every run, which keeps experiments paired.
	PickPrimary func(req Req) int

	inflight []atomic.Int64
	ejected  []atomic.Int64 // unix nanos until which a replica is not a primary
	next     atomic.Uint64
	once     sync.Once
}

type result[Resp any] struct {
	val     Resp
	err     error
	replica int
	took    time.Duration
}

var ErrShed = errors.New("hedge: shed by RPC limiter")

// Result reports which replica answered and whether it was the extra request.
type Result[Resp any] struct {
	Value     Resp
	Replica   int
	Extra     bool
	ExtraSent bool
}

func (c *ShardClient[Req, Resp]) init() {
	c.once.Do(func() {
		c.inflight = make([]atomic.Int64, len(c.Replicas))
		c.ejected = make([]atomic.Int64, len(c.Replicas))
		if c.Stats == nil {
			c.Stats = &Stats{}
		}
	})
}

func (c *ShardClient[Req, Resp]) InFlight(i int) int64 { c.init(); return c.inflight[i].Load() }

// reserve atomically takes an in-flight slot on replica i if below limit.
func (c *ShardClient[Req, Resp]) reserve(i int, limit int64) bool {
	for {
		v := c.inflight[i].Load()
		if limit > 0 && v >= limit {
			return false
		}
		if c.inflight[i].CompareAndSwap(v, v+1) {
			return true
		}
	}
}

// pickCandidate returns the least loaded other replica for a hedge or a
// failover, or -1. An ejected replica is no candidate: the extra request
// would fail and waste budget.
func (c *ShardClient[Req, Resp]) pickCandidate(exclude int) int {
	best, bestLoad := -1, int64(0)
	now := time.Now().UnixNano()
	for i := range c.Replicas {
		if i == exclude || c.ejected[i].Load() > now {
			continue
		}
		if l := c.inflight[i].Load(); best == -1 || l < bestLoad {
			best, bestLoad = i, l
		}
	}
	return best
}

// avoidEjected returns p, or, if p is ejected, the next replica that is
// not. If all are ejected it returns p: some replica must be tried.
func (c *ShardClient[Req, Resp]) avoidEjected(p int) int {
	now := time.Now().UnixNano()
	for i := 0; i < len(c.Replicas); i++ {
		q := (p + i) % len(c.Replicas)
		if c.ejected[q].Load() <= now {
			if q != p {
				c.Stats.PrimariesMoved.Add(1)
			}
			return q
		}
	}
	return p
}

// send assumes the in-flight slot on i is already reserved.
func (c *ShardClient[Req, Resp]) send(ctx context.Context, i int, req Req, out chan<- result[Resp]) {
	go func() {
		start := time.Now()
		v, err := c.Replicas[i].Call(ctx, req)
		c.inflight[i].Add(-1)
		if c.RPCs != nil {
			c.RPCs.Release(1)
		}
		out <- result[Resp]{v, err, i, time.Since(start)} // buffered: never blocks
	}()
}

// Query runs the per-shard state machine.
func (c *ShardClient[Req, Resp]) Query(parent context.Context, req Req) (Result[Resp], error) {
	c.init()
	ctx, cancel := parent, context.CancelFunc(func() {})
	if c.ShardDeadline > 0 {
		ctx, cancel = context.WithTimeout(parent, c.ShardDeadline)
	} else {
		ctx, cancel = context.WithCancel(parent)
	}
	defer cancel()

	var zero Result[Resp]
	if c.RPCs != nil && !c.RPCs.TryAcquire(1) {
		c.Stats.ShedPrimaries.Add(1)
		return zero, ErrShed
	}
	out := make(chan result[Resp], 2)
	var primary int
	if c.PickPrimary != nil {
		primary = c.PickPrimary(req) % len(c.Replicas)
	} else {
		primary = int(c.next.Add(1)-1) % len(c.Replicas)
	}
	if c.EjectFor > 0 {
		primary = c.avoidEjected(primary)
	}
	c.Budget.OnPrimary()
	c.ShardBudget.OnPrimary()
	c.Stats.Primaries.Add(1)
	c.reserve(primary, 0)
	pstart := time.Now()
	c.send(ctx, primary, req, out)
	primaryDone := false
	outstanding, extraSent, extraReplica, extraFailover := 1, false, -1, false
	var errs []error

	tryExtra := func(failover bool) {
		if extraSent {
			return
		}
		if !failover && !c.Breaker.Allow(time.Now()) {
			c.Stats.SuppressedBreaker.Add(1)
			return
		}
		cand := c.pickCandidate(primary)
		if cand < 0 {
			c.Stats.SuppressedNoTarget.Add(1)
			return
		}
		if c.Overloaded != nil && c.Overloaded(cand) {
			c.Stats.SuppressedSat.Add(1)
			return
		}
		if !c.reserve(cand, c.SatLimit) {
			c.Stats.SuppressedSat.Add(1)
			return
		}
		if !c.Budget.TryTake() {
			c.inflight[cand].Add(-1)
			c.Stats.SuppressedBudget.Add(1)
			return
		}
		if !c.ShardBudget.TryTake() {
			c.Budget.Refund()
			c.inflight[cand].Add(-1)
			c.Stats.SuppressedBudget.Add(1)
			return
		}
		if c.RPCs != nil && !c.RPCs.TryAcquire(1) {
			c.Budget.Refund()
			c.ShardBudget.Refund()
			c.inflight[cand].Add(-1)
			c.Stats.SuppressedLimiter.Add(1)
			return
		}
		extraSent, extraReplica, extraFailover = true, cand, failover
		outstanding++
		c.Stats.Extras.Add(1)
		if failover {
			c.Stats.Failovers.Add(1)
		}
		c.send(ctx, cand, req, out)
	}

	var timerC <-chan time.Time
	if !c.DisableHedge {
		timer := time.NewTimer(c.HedgeDelay())
		defer timer.Stop()
		timerC = timer.C
	}
	for {
		select {
		case r := <-out:
			outstanding--
			if r.replica == primary {
				primaryDone = true
			}
			if r.replica == primary && r.err == nil {
				if c.Tracker != nil {
					c.Tracker.Observe(r.took)
				}
				c.Breaker.Observe(r.took, time.Now())
			}
			if r.err == nil {
				won := r.replica == extraReplica
				if won && !primaryDone {
					// The primary is cancelled: it took longer than this.
					el := time.Since(pstart)
					if c.Tracker != nil {
						c.Tracker.ObserveCensored(el)
					}
					c.Breaker.Observe(el, time.Now())
				}
				if won {
					c.Stats.ExtraWins.Add(1)
					if extraFailover {
						c.Stats.FailoverWins.Add(1)
					}
				}
				return Result[Resp]{Value: r.val, Replica: r.replica, Extra: won, ExtraSent: extraSent}, nil
			}
			errs = append(errs, r.err)
			if c.EjectFor > 0 && c.Eject != nil && c.Eject(r.err) {
				if c.ejected[r.replica].Swap(time.Now().Add(c.EjectFor).UnixNano()) < time.Now().UnixNano() {
					c.Stats.Ejections.Add(1)
				}
			}
			if !extraSent && ctx.Err() == nil {
				if c.NoFailover != nil && c.NoFailover(r.err) {
					c.Stats.FailoversSkipped.Add(1)
				} else {
					tryExtra(true)
				}
			}
			if outstanding == 0 {
				return Result[Resp]{ExtraSent: extraSent}, errors.Join(errs...)
			}
		case <-timerC:
			timerC = nil
			tryExtra(false)
		case <-ctx.Done():
			if !primaryDone {
				el := time.Since(pstart)
				if c.Tracker != nil {
					c.Tracker.ObserveCensored(el) // valid for Kaplan-Meier whatever ended it
				}
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					// A deadline bounds the latency; a caller that left early
					// says nothing about it.
					c.Breaker.Observe(el, time.Now())
				}
			}
			return Result[Resp]{ExtraSent: extraSent}, errors.Join(append(errs, ctx.Err())...)
		}
	}
}
