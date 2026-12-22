// Package admit decides, before any shard RPC, whether the aggregator takes a
// whole query or sheds it.
//
// It limits the number of fan-outs in flight. The limit follows the queueing
// delay that the shard replicas report with their replies (the time a request
// waited for a worker), not the response time: response time also grows with
// slow replicas, reloads and the fan-out itself, which shedding cannot fix
// (DAGOR, SoCC '18; Breakwater, OSDI '20).
//
// Signal: in each window, every replica's smallest reported delay (as in
// CoDel, a burst that drains within the window does not count, a standing
// queue does), then the median over the replicas that reported (Quantile).
// The median needs most of the cluster to be queueing, so one stuck replica,
// which hedging handles, does not shed every query. Config.Mean uses each
// replica's mean delay instead. The minimum lets the limit rise further
// during an overload (the limit itself lets the shard queues drain between
// bursts of fan-outs), which admits more: on seed 11 it answered more queries
// within the deadline than the mean, with slower answers (see docs/EXPERIMENTS.md).
//
// Update, once per window with at least one report:
//   - signal <= Target: limit += Increase, but only if the window's peak in
//     flight reached half the limit (an idle limit must not grow without
//     bound, or the next overload would be admitted in full);
//   - signal > Target: limit *= max(1 - Beta*(signal-Target)/Target, 0.5),
//     the Breakwater rule: the cut grows with the excess, at most halving.
//
// Windows without reports leave the limit unchanged, so without a queue
// (shard.Server.Workers = 0) the controller never sheds below Initial.
package admit

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	Target   time.Duration // queueing delay above which the limit shrinks
	Window   time.Duration // update period
	Initial  float64       // limit at start, in fan-outs in flight
	Min, Max float64       // bounds of the limit; Min >= 1
	Increase float64       // added per window while below Target
	Beta     float64       // cut per unit of relative excess delay
	// Mean uses each replica's mean delay in the window; false uses its
	// minimum (see the package comment).
	Mean bool
	// Quantile over the replicas that reported, of their window delays;
	// 0 means the median.
	Quantile float64
}

// Controller is safe for concurrent use.
type Controller struct {
	cfg Config

	mu       sync.Mutex
	limit    float64
	inflight int
	peak     int
	start    time.Time       // of the current window; zero before the first call
	mins     []time.Duration // per replica in this window; -1 = no report
	sums     []time.Duration // per replica in this window
	counts   []int           // replies and expiries
	expMins  []time.Duration // per replica: smallest expiry; -1 = none
	expN     []int           // per replica: expiries

	Admitted, Shed atomic.Int64
	signal         atomic.Int64 // last window's signal, ns; -1 = none yet
	limitBits      atomic.Int64 // last limit, for lock-free reads
}

func New(cfg Config, replicas int) *Controller {
	if cfg.Min < 1 {
		cfg.Min = 1
	}
	c := &Controller{cfg: cfg, limit: cfg.Initial, mins: make([]time.Duration, replicas),
		sums: make([]time.Duration, replicas), counts: make([]int, replicas),
		expMins: make([]time.Duration, replicas), expN: make([]int, replicas)}
	for i := range c.mins {
		c.mins[i], c.expMins[i] = -1, -1
	}
	c.signal.Store(-1)
	c.clamp()
	return c
}

func (c *Controller) clamp() {
	if c.limit < c.cfg.Min {
		c.limit = c.cfg.Min
	}
	if c.cfg.Max > 0 && c.limit > c.cfg.Max {
		c.limit = c.cfg.Max
	}
	c.limitBits.Store(int64(c.limit * 1000))
}

// roll closes the window if it has ended. Called with mu held.
func (c *Controller) roll(now time.Time) {
	if c.start.IsZero() {
		c.start = now
		return
	}
	if now.Sub(c.start) < c.cfg.Window {
		return
	}
	var got []time.Duration
	for i, m := range c.mins {
		switch {
		case c.counts[i] == 0:
		case c.cfg.Mean:
			got = append(got, c.sums[i]/time.Duration(c.counts[i]))
		case c.expN[i] > c.counts[i]-c.expN[i]:
			// Most requests to this replica expired: a reply that found a
			// free worker must not hide them.
			got = append(got, c.expMins[i])
		default:
			got = append(got, m)
		}
		c.mins[i], c.sums[i], c.counts[i], c.expMins[i], c.expN[i] = -1, 0, 0, -1, 0
	}
	if len(got) > 0 {
		sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
		q := c.cfg.Quantile
		if q <= 0 || q > 1 {
			q = 0.5
		}
		sig := got[min(int(q*float64(len(got))), len(got)-1)]
		c.signal.Store(int64(sig))
		if sig <= c.cfg.Target {
			if float64(c.peak) >= c.limit/2 {
				c.limit += c.cfg.Increase
			}
		} else {
			f := 1 - c.cfg.Beta*float64(sig-c.cfg.Target)/float64(c.cfg.Target)
			if f < 0.5 {
				f = 0.5
			}
			c.limit *= f
		}
		c.clamp()
	}
	c.peak = c.inflight
	c.start = c.start.Add(c.cfg.Window)
	if now.Sub(c.start) >= c.cfg.Window {
		c.start = now // idle gap: one update only
	}
}

// Reset returns the controller to its initial state (limit, window, reports
// and counters), e.g. after a warm-up. Fan-outs in flight stay counted.
func (c *Controller) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit = c.cfg.Initial
	c.clamp()
	c.peak = c.inflight
	c.start = time.Time{}
	for i := range c.mins {
		c.mins[i], c.sums[i], c.counts[i], c.expMins[i], c.expN[i] = -1, 0, 0, -1, 0
	}
	c.signal.Store(-1)
	c.Admitted.Store(0)
	c.Shed.Store(0)
}

// TryAcquire admits one fan-out, or reports that it must be shed.
func (c *Controller) TryAcquire(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.roll(now)
	if c.inflight >= int(c.limit) {
		c.Shed.Add(1)
		return false
	}
	c.inflight++
	if c.inflight > c.peak {
		c.peak = c.inflight
	}
	c.Admitted.Add(1)
	return true
}

// Release ends an admitted fan-out.
func (c *Controller) Release() {
	c.mu.Lock()
	c.inflight--
	c.mu.Unlock()
}

// Observe records the queueing delay that replica reported.
func (c *Controller) Observe(replica int, d time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.roll(now)
	if m := c.mins[replica]; m < 0 || d < m {
		c.mins[replica] = d
	}
	c.sums[replica] += d
	c.counts[replica]++
}

// ObserveExpiry records a request to replica that ran into its deadline
// without a reply after d: it waited at least d. With the mean it is one
// more sample. With the minimum it counts only if expiries are the majority
// of the replica's samples in the window; then the replica's value is the
// smallest expiry, so one reply that found a free worker cannot hide a
// collapse. With as many replies as expiries, the replies decide.
func (c *Controller) ObserveExpiry(replica int, d time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.roll(now)
	if m := c.expMins[replica]; m < 0 || d < m {
		c.expMins[replica] = d
	}
	c.expN[replica]++
	c.sums[replica] += d
	c.counts[replica]++
}

// Limit is the current limit on fan-outs in flight.
func (c *Controller) Limit() float64 { return float64(c.limitBits.Load()) / 1000 }

// Signal is the last window's signal; ok is false before the first report.
func (c *Controller) Signal() (d time.Duration, ok bool) {
	v := c.signal.Load()
	return time.Duration(v), v >= 0
}
