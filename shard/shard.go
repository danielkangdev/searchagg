// Package shard is a simulated index shard replica served over HTTP.
//
// Each replica scores its documents for real (CPU work), then waits a
// simulated service time drawn from a log-normal distribution. Faults are
// decided by hashing (request id, shard, replica), so the same trace sees the
// same faults in every experiment and outcomes can be paired per request.
package shard

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Mix is splitmix64.
func Mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// HashString is FNV-1a.
func HashString(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// U returns a deterministic uniform in [0,1) from keys.
func U(keys ...uint64) float64 {
	h := uint64(0x2545f4914f6cdd1d)
	for _, k := range keys {
		h = Mix(h ^ k)
	}
	return float64(h>>11) / (1 << 53)
}

func Score(qh, doc uint64) float64 { return float64(Mix(qh^Mix(doc))>>11) / (1 << 53) }

func ShardOf(doc uint64, n int) int { return int(Mix(doc^0x51ed27) % uint64(n)) }

type Hit struct {
	ID      uint64  `json:"id"`
	Score   float64 `json:"s"`
	Title   string  `json:"title,omitempty"`
	Snippet string  `json:"snippet,omitempty"`
}

type Response struct {
	Shard   int   `json:"shard"`
	Replica int   `json:"replica"`
	Version int64 `json:"version"`
	Hits    []Hit `json:"hits"`
}

// Tombstones is the set of deleted documents, shared by all replicas.
type Tombstones struct{ m sync.Map }

func (t *Tombstones) Delete(doc uint64)       { t.m.Store(doc, struct{}{}) }
func (t *Tombstones) Deleted(doc uint64) bool { _, ok := t.m.Load(doc); return ok }

type Index struct {
	Docs []uint64
	Dead *Tombstones
}

// TopK scores every live document and keeps the best k (descending).
func (ix *Index) TopK(qh uint64, k int) []Hit {
	top := make([]Hit, 0, k+1)
	for _, d := range ix.Docs {
		if ix.Dead != nil && ix.Dead.Deleted(d) {
			continue
		}
		s := Score(qh, d)
		if len(top) == k && s <= top[k-1].Score {
			continue
		}
		i := len(top)
		top = append(top, Hit{})
		for i > 0 && top[i-1].Score < s {
			top[i] = top[i-1]
			i--
		}
		top[i] = Hit{ID: d, Score: s}
		if len(top) > k {
			top = top[:k]
		}
	}
	return top
}

// Faults are shared by all replicas of a cluster.
type Faults struct {
	Start        time.Time
	ReloadPeriod time.Duration // each replica reloads once per period, phase-shifted
	ReloadDur    time.Duration
	SlowFrac     float64 // fraction of requests slowed while a replica reloads
	SlowMin      time.Duration
	SlowMax      time.Duration
	HangProb     float64 // replica never answers (until deadline/cancel)
	ErrProb      float64 // replica fails fast
	// Outage reports that every replica of shard is down at time now
	// (time-based, so every request in the window sees the same outage).
	Outage func(now time.Time, shard int) bool
	// Fail makes every replica of shard fail fast for request rid (tests).
	Fail func(rid uint64, shard int) bool
}

type Stats struct {
	Requests, Rejected, Canceled atomic.Int64
	BusyNanos, WastedNanos       atomic.Int64 // wasted = time spent after the caller gave up

	// Queueing model only (Server.Workers > 0).
	WorkerNanos       atomic.Int64 // time requests held a worker
	WorkerWastedNanos atomic.Int64 // the part held by requests that were then cancelled
	QueueNanos        atomic.Int64 // time requests waited for a worker
	ExpiredInQueue    atomic.Int64 // requests that gave up before getting a worker
}

type Server struct {
	Shard, Replica int
	Index          *Index
	Median         time.Duration
	Sigma          float64
	MaxConcurrency int64 // requests admitted at once, waiting ones included; more get a 503
	// Workers is the number of requests served at once. Others wait in FIFO
	// order, so latency grows with load and the replica has a real capacity of
	// Workers / mean service time. 0 keeps the original model, in which service
	// time does not depend on load.
	Workers     int
	CheckCancel bool // stop work when the request is cancelled or past deadline
	Faults      *Faults
	Phase       time.Duration
	Stats       *Stats
	// Engine, if set, answers the query for real (package search) in place
	// of the simulation: no simulated service time and no injected faults.
	// The worker queue, the concurrency limit, deadlines and load reports
	// work as before; the service time is the time the search takes.
	Engine func(ctx context.Context, q string, k int) ([]Hit, error)

	inflight  atomic.Int64
	lastQueue atomic.Int64 // queueing delay of the last request that got a worker
	holdEWMA  atomic.Int64 // moving average of the time a request holds a worker; 0 = none yet
	slotOnce  sync.Once
	slots     chan struct{}
}

// observeHold updates the moving average of worker hold time (weight 0.2).
func (s *Server) observeHold(d int64) {
	for {
		old := s.holdEWMA.Load()
		nv := d
		if old != 0 {
			nv = old + (d-old)/5
		}
		if nv == 0 {
			nv = 1 // keep 0 for "no estimate"
		}
		if s.holdEWMA.CompareAndSwap(old, nv) {
			return
		}
	}
}

// fullQueueWait estimates the wait of a request refused with n in flight
// (itself included): the requests ahead of it and one more must leave the
// workers first. The last measured wait would understate it (it may come
// from a request that found a free worker), and before any request has
// been served there is no estimate.
func (s *Server) fullQueueWait(n int64) (time.Duration, bool) {
	hold := s.holdEWMA.Load()
	if s.Workers <= 0 || hold == 0 {
		return 0, false
	}
	ahead := n - 1 - int64(s.Workers)
	if ahead < 0 {
		ahead = 0
	}
	est := time.Duration((ahead + 1) * hold / int64(s.Workers))
	if last := time.Duration(s.lastQueue.Load()); last > est {
		est = last
	}
	return est, true
}

// acquireWorker waits for a free worker. It returns false, without holding a
// worker, if ctx ends first. Blocked channel senders are served in FIFO order.
func (s *Server) acquireWorker(ctx context.Context) bool {
	s.slotOnce.Do(func() { s.slots = make(chan struct{}, s.Workers) })
	t0 := time.Now()
	defer func() { s.Stats.QueueNanos.Add(int64(time.Since(t0))) }()
	select {
	case s.slots <- struct{}{}:
		if ctx.Err() == nil {
			return true
		}
		<-s.slots // both were ready: do not serve a request nobody waits for
	case <-ctx.Done():
	}
	s.Stats.ExpiredInQueue.Add(1)
	return false
}

func (s *Server) reloading(now time.Time) bool {
	f := s.Faults
	if f == nil || f.ReloadPeriod == 0 || f.Start.IsZero() {
		return false // without a start time the schedule is undefined
	}
	t := (now.Sub(f.Start) + s.Phase) % f.ReloadPeriod
	return t < f.ReloadDur
}

func (s *Server) version(now time.Time) int64 {
	f := s.Faults
	if f == nil || f.ReloadPeriod == 0 || f.Start.IsZero() {
		return 0
	}
	return int64((now.Sub(f.Start) + s.Phase) / f.ReloadPeriod)
}

// serviceTime returns the simulated time and whether the replica hangs/fails.
func (s *Server) serviceTime(rid uint64, now time.Time) (d time.Duration, hang, fail bool) {
	sh, rp := uint64(s.Shard), uint64(s.Replica)
	u1, u2 := U(rid, sh, rp, 1), U(rid, sh, rp, 2)
	z := math.Sqrt(-2*math.Log(1-u1)) * math.Cos(2*math.Pi*u2)
	d = time.Duration(float64(s.Median) * math.Exp(s.Sigma*z))
	f := s.Faults
	if f == nil {
		return d, false, false
	}
	if s.reloading(now) && U(rid, sh, rp, 3) < f.SlowFrac {
		d += f.SlowMin + time.Duration(U(rid, sh, rp, 4)*float64(f.SlowMax-f.SlowMin))
	}
	if f.Outage != nil && f.Outage(now, s.Shard) {
		return d, true, false
	}
	if f.Fail != nil && f.Fail(rid, s.Shard) {
		return 0, false, true
	}
	if U(rid, sh, rp, 5) < f.HangProb {
		return d, true, false
	}
	if U(rid, sh, rp, 6) < f.ErrProb {
		return 0, false, true
	}
	return d, false, false
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	s.Stats.Requests.Add(1)
	n := s.inflight.Add(1)
	defer s.inflight.Add(-1)
	w.Header().Set("X-Inflight", strconv.FormatInt(n, 10))
	if s.MaxConcurrency > 0 && n > s.MaxConcurrency {
		if est, ok := s.fullQueueWait(n); ok {
			w.Header().Set("X-Queue-Delay", strconv.FormatInt(int64(est), 10))
		}
		s.Stats.Rejected.Add(1)
		http.Error(w, "overloaded", http.StatusServiceUnavailable)
		return
	}
	q := r.URL.Query()
	qh, _ := strconv.ParseUint(q.Get("qh"), 10, 64)
	rid, _ := strconv.ParseUint(q.Get("rid"), 10, 64)
	k, _ := strconv.Atoi(q.Get("k"))
	if k <= 0 {
		k = 10
	}
	ctx := r.Context()
	if v := r.Header.Get("X-Deadline"); v != "" {
		if ns, err := strconv.ParseInt(v, 10, 64); err == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, time.Unix(0, ns))
			defer cancel()
		}
	}
	var gaveUp atomic.Int64 // when the caller stopped waiting
	stop := context.AfterFunc(ctx, func() { gaveUp.Store(time.Now().UnixNano()) })
	defer stop()
	defer func() {
		end := time.Now()
		s.Stats.BusyNanos.Add(int64(end.Sub(start)))
		if g := gaveUp.Load(); g != 0 && end.UnixNano() > g {
			s.Stats.WastedNanos.Add(end.UnixNano() - g)
		}
	}()

	if s.Workers > 0 {
		// Without cancellation checks a request keeps its place in the queue
		// and is served even if its caller has gone.
		wctx := ctx
		if !s.CheckCancel {
			wctx = context.WithoutCancel(ctx)
		}
		if !s.acquireWorker(wctx) {
			s.Stats.Canceled.Add(1)
			http.Error(w, "cancelled", http.StatusGatewayTimeout)
			return
		}
		held := time.Now()
		qd := held.Sub(start)
		s.lastQueue.Store(int64(qd))
		w.Header().Set("X-Queue-Delay", strconv.FormatInt(int64(qd), 10))
		defer func() {
			<-s.slots
			d := int64(time.Since(held))
			s.observeHold(d)
			s.Stats.WorkerNanos.Add(d)
			if ctx.Err() != nil {
				s.Stats.WorkerWastedNanos.Add(d)
			}
		}()
	}

	began := time.Now() // service starts here; equal to start without a queue
	if s.Engine != nil {
		if ctx.Err() != nil {
			s.Stats.Canceled.Add(1)
			http.Error(w, "cancelled", http.StatusGatewayTimeout)
			return
		}
		hits, err := s.Engine(ctx, q.Get("q"), k)
		if err != nil || ctx.Err() != nil { // the caller has gone; the work is wasted
			s.Stats.Canceled.Add(1)
			http.Error(w, "cancelled", http.StatusGatewayTimeout)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(Response{Shard: s.Shard, Replica: s.Replica, Hits: hits})
		return
	}
	d, hang, fail := s.serviceTime(rid, began) // faults as of service start, after any queueing
	if fail {
		http.Error(w, "replica error", http.StatusInternalServerError)
		return
	}
	hits := s.Index.TopK(qh, k)
	if hang {
		<-ctx.Done() // never answers; the caller's deadline ends it
		s.Stats.Canceled.Add(1)
		http.Error(w, "cancelled", http.StatusGatewayTimeout)
		return
	}
	if remain := d - time.Since(began); remain > 0 {
		if s.CheckCancel {
			t := time.NewTimer(remain)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				s.Stats.Canceled.Add(1)
				http.Error(w, "cancelled", http.StatusGatewayTimeout)
				return
			}
		} else {
			time.Sleep(remain) // no cancellation checks: work runs to completion
		}
	}
	if ctx.Err() != nil {
		s.Stats.Canceled.Add(1)
		http.Error(w, "cancelled", http.StatusGatewayTimeout)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(Response{Shard: s.Shard, Replica: s.Replica, Version: s.version(began), Hits: hits})
}
