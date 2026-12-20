// Package agg is the query aggregation service: it fans a query out to every
// shard, hedges slow shards, merges the global top-K, returns partial results
// with completeness metadata, and coalesces identical in-flight queries.
package agg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync/atomic"
	"time"
	"unsafe"

	"searchagg/admit"
	"searchagg/coalesce"
	"searchagg/hedge"
	"searchagg/metrics"
	"searchagg/rpc"
	"searchagg/shard"
)

type Config struct {
	Replicas        [][]*rpc.Replica // [shard][replica]
	K               int
	DefaultDeadline time.Duration // end-to-end budget inside the aggregator
	MergeReserve    time.Duration // kept back from the shard deadline for merging

	Hedge                        bool
	HedgeFloor                   time.Duration
	InstanceRatio, InstanceBurst float64
	ShardRatio, ShardBurst       float64
	SatLimit                     int64 // client-side in-flight cap per replica for extras
	QueueLimit                   int64 // server-reported in-flight above which no extras go there
	Breaker                      bool
	// CensoredTracker keeps primaries cancelled by a winning hedge as
	// right-censored samples of the p95 hedge delay (hedge.LatencyTracker).
	CensoredTracker bool

	Partial    bool
	MaxMissing int

	Coalesce         bool
	StallAfter       time.Duration
	MaxFlightsPerKey int
	StaleTTL         time.Duration
	StaleBytes       int
	DirectFetchRPCs  int64         // pool for direct fetches by stalled waiters, in shard RPCs
	MinRetryBudget   time.Duration // a joiner retries a shared failure only with this much deadline left
	// NoFailureIsolation makes joiners inherit a shared failure (the behaviour
	// before the fix); kept only for the ablation experiment.
	NoFailureIsolation bool

	RPCLimit   int64 // cap on all shard RPCs in flight from this instance
	Tombstones *shard.Tombstones

	// Admission, if set, sheds whole queries before any shard RPC when the
	// shards report a standing queue (see package admit).
	Admission *admit.Config
	// NoOverloadFailover sends no failover after a replica rejects a request
	// as overloaded.
	NoOverloadFailover bool
	// FailoverWithoutHedge keeps failover after an error when Hedge is off.
	// Without it, Hedge = false sends no extra requests at all, which is the
	// baseline of the simulated experiments.
	FailoverWithoutHedge bool
	// EjectFor takes a replica out of primary selection for this long after
	// a transport failure (refused or reset connection); 0 = never.
	EjectFor time.Duration
	// Normalize, if set, rewrites a query before anything else sees it, so
	// that queries with the same meaning share the coalescing and cache key.
	Normalize func(q string) string
}

type Hit struct {
	ID      uint64  `json:"id"`
	Score   float64 `json:"s"`
	Shard   int     `json:"shard"`
	Title   string  `json:"title,omitempty"`
	Snippet string  `json:"snippet,omitempty"`
}

// Result is shared between coalesced callers and must not be modified;
// withRole returns a shallow copy that shares the read-only Hits slice.
type Result struct {
	Hits     []Hit   `json:"hits"`
	Complete bool    `json:"complete"`
	Covered  int     `json:"covered"`
	Total    int     `json:"total"`
	Missing  []int   `json:"missing,omitempty"`
	Stale    bool    `json:"stale"`
	AgeMs    float64 `json:"age_ms,omitempty"` // age of a stale result
	Role     string  `json:"role"`
	Extras   int     `json:"extras"` // shards where an extra RPC was sent
	snapshot int64
}

func (r *Result) Snapshot() int64 { return r.snapshot }
func (r *Result) Bytes() int {
	n := 8*len(r.Missing) + 96
	for _, h := range r.Hits {
		n += int(unsafe.Sizeof(h)) + len(h.Title) + len(h.Snippet)
	}
	return n
}

func (r *Result) withRole(role string) *Result { c := *r; c.Role = role; return &c }

// IncompleteError is returned when more shards are missing than allowed.
type IncompleteError struct{ Covered, Total int }

func (e *IncompleteError) Error() string {
	return fmt.Sprintf("agg: only %d/%d shards answered", e.Covered, e.Total)
}

var ErrDegraded = errors.New("agg: coalescing limit reached and no stale result")

// ErrShed means admission control refused the query before any shard RPC.
var ErrShed = errors.New("agg: overloaded, query shed")

type Aggregator struct {
	cfg     Config
	rids    atomic.Uint64
	clients []*hedge.ShardClient[rpc.Request, shard.Response]
	HStats  *hedge.Stats
	Admit   *admit.Controller // nil without admission control
	group   *coalesce.Group[*Result]
	cache   *coalesce.Cache[*Result]
	rpcs    *coalesce.RPCLimiter
	direct  *coalesce.RPCLimiter
	Reg     *metrics.Registry

	Fanouts          atomic.Int64 // fan-outs started (leaders, direct fetches, retries)
	FanoutsWithExtra atomic.Int64 // fan-outs in which at least one shard sent an extra RPC

	latency  *metrics.Histogram
	outcomes map[string]*metrics.Counter
	coal     map[string]*metrics.Counter
	missing  *metrics.Histogram
}

func New(cfg Config) *Aggregator {
	a := &Aggregator{cfg: cfg, HStats: &hedge.Stats{}, Reg: metrics.NewRegistry()}
	a.rpcs = coalesce.NewRPCLimiter(cfg.RPCLimit)
	a.direct = coalesce.NewRPCLimiter(cfg.DirectFetchRPCs)
	a.group = coalesce.NewGroup[*Result](cfg.MaxFlightsPerKey)
	a.cache = coalesce.NewCache[*Result](cfg.StaleBytes, cfg.StaleTTL)

	inst := hedge.NewBudget(cfg.InstanceRatio, cfg.InstanceBurst)
	if !cfg.Hedge && !cfg.FailoverWithoutHedge {
		inst = hedge.NewBudget(0, 0) // baseline: no extra requests at all
	}
	if cfg.Admission != nil {
		n := 0
		for _, reps := range cfg.Replicas {
			n += len(reps)
		}
		a.Admit = admit.New(*cfg.Admission, n)
	}
	var br *hedge.Breaker
	if cfg.Breaker {
		br = &hedge.Breaker{Bucket: 100 * time.Millisecond, FastBuckets: 10, SlowWindow: 60 * time.Second,
			Ratio: 2, MinSamples: 200, Cooldown: 5 * time.Second}
	}
	idx := 0 // replica number across the cluster, for admission reports
	for s := range cfg.Replicas {
		reps := cfg.Replicas[s]
		hr := make([]hedge.Replica[rpc.Request, shard.Response], len(reps))
		for i, r := range reps {
			hr[i] = r
			if a.Admit != nil {
				hr[i] = newReporting(r, idx, a.Admit)
			}
			idx++
		}
		tr := hedge.NewLatencyTracker(256, 32, 40*time.Millisecond)
		tr.Censored = cfg.CensoredTracker
		floor := cfg.HedgeFloor
		c := &hedge.ShardClient[rpc.Request, shard.Response]{
			Replicas:    hr,
			Budget:      inst,
			ShardBudget: hedge.NewBudget(cfg.ShardRatio, cfg.ShardBurst),
			HedgeDelay: func() time.Duration {
				if d := tr.P95(); d > floor {
					return d
				}
				return floor
			},
			SatLimit:     cfg.SatLimit,
			RPCs:         a.rpcs,
			Breaker:      br,
			Tracker:      tr,
			DisableHedge: !cfg.Hedge,
			Stats:        a.HStats,
			PickPrimary: func(s uint64) func(rpc.Request) int {
				return func(r rpc.Request) int { return int(shard.Mix(r.RID^(s*0x9e3779b97f4a7c15)) % uint64(len(reps))) }
			}(uint64(s)),
		}
		if cfg.EjectFor > 0 {
			c.EjectFor, c.Eject = cfg.EjectFor, transportFailure
		}
		if cfg.NoOverloadFailover {
			c.NoFailover = func(err error) bool { return errors.Is(err, rpc.ErrOverloaded) }
		}
		if cfg.QueueLimit > 0 {
			c.Overloaded = func(i int) bool { return reps[i].Load() >= cfg.QueueLimit }
		}
		a.clients = append(a.clients, c)
	}
	a.registerMetrics()
	return a
}

// transportFailure reports an error that says the replica cannot be reached,
// as opposed to a reply (overloaded, server error) or our own deadline or
// cancellation.
func transportFailure(err error) bool {
	return !errors.Is(err, rpc.ErrOverloaded) && !errors.Is(err, rpc.ErrServer) &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// reporting passes the queueing delay a replica reports to admission control.
//
// A request that expires in a shard queue gets no reply, so in a collapse,
// when nearly all do, the reports would come only from the requests that
// found a worker: the same survivorship bias as a latency tracker that drops
// cancelled requests. So once a replica has replied with a delay (it has a
// queue), a request to it that ends by its deadline without a reply counts
// as a wait of at least the time it was out. A hung replica produces the
// same samples; the median over replicas keeps one such replica from
// deciding. Requests cancelled for other reasons (a hedge won, the caller
// left) say nothing about the queue and are not counted.
type reporting struct {
	r      *rpc.Replica
	idx    int
	adm    *admit.Controller
	queued *atomic.Bool // the replica has reported a queueing delay
}

func newReporting(r *rpc.Replica, idx int, adm *admit.Controller) reporting {
	return reporting{r, idx, adm, &atomic.Bool{}}
}

func (p reporting) Call(ctx context.Context, req rpc.Request) (shard.Response, error) {
	start := time.Now()
	resp, meta, err := p.r.CallMeta(ctx, req)
	switch {
	case meta.HasQueueDelay && errors.Is(err, rpc.ErrOverloaded):
		// Refused by a full queue: like an expiry, the request was not
		// served, and its estimated wait must not be hidden by replies that
		// found a free worker.
		p.queued.Store(true)
		p.adm.ObserveExpiry(p.idx, meta.QueueDelay, time.Now())
	case meta.HasQueueDelay:
		p.queued.Store(true)
		p.adm.Observe(p.idx, meta.QueueDelay, time.Now())
	case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) && p.queued.Load():
		p.adm.ObserveExpiry(p.idx, time.Since(start), time.Now())
	}
	return resp, err
}

func (a *Aggregator) registerMetrics() {
	r := a.Reg
	a.latency = r.Histogram("agg_request_duration_seconds", "Time from request receipt to response, including timeouts.", metrics.LatencyBuckets)
	a.outcomes = map[string]*metrics.Counter{}
	for _, o := range []string{"complete", "partial", "stale", "error", "shed"} {
		a.outcomes[o] = r.Counter("agg_requests_total", "Requests by outcome.", "outcome", o)
	}
	a.coal = map[string]*metrics.Counter{}
	for _, o := range []string{"leader", "joined", "stale", "direct", "late", "busy", "retry", "shared_failure"} {
		a.coal[o] = r.Counter("agg_coalesce_total", "Coalescing outcomes.", "outcome", o)
	}
	a.missing = r.Histogram("agg_missing_shards", "Shards missing per answered query.", []float64{0, 1, 2, 3, 4, 6, 8})
	st := a.HStats
	f := func(v interface{ Load() int64 }) func() float64 { return func() float64 { return float64(v.Load()) } }
	r.CounterFunc("agg_shard_rpcs_total", "Shard RPCs sent.", f(&st.Primaries), "kind", "primary")
	r.CounterFunc("agg_shard_rpcs_total", "Shard RPCs sent.", f(&st.Extras), "kind", "extra")
	r.CounterFunc("agg_shard_failovers_total", "Extra RPCs sent because the primary failed.", f(&st.Failovers))
	r.CounterFunc("agg_hedge_wins_total", "Extra RPCs that answered first.", f(&st.ExtraWins))
	for reason, v := range map[string]interface{ Load() int64 }{
		"budget": &st.SuppressedBudget, "saturated": &st.SuppressedSat, "no_target": &st.SuppressedNoTarget,
		"breaker": &st.SuppressedBreaker, "limiter": &st.SuppressedLimiter,
	} {
		r.CounterFunc("agg_hedge_suppressed_total", "Extra RPCs not sent, by reason.", f(v), "reason", reason)
	}
	r.CounterFunc("agg_shard_rpcs_shed_total", "Primary RPCs refused by the RPC limiter.", f(&st.ShedPrimaries))
	r.CounterFunc("agg_failovers_skipped_total", "Failovers not sent after an overload rejection.", f(&st.FailoversSkipped))
	if a.Admit != nil {
		r.CounterFunc("agg_admission_total", "Fan-outs by admission decision.", f(&a.Admit.Admitted), "decision", "admitted")
		r.CounterFunc("agg_admission_total", "Fan-outs by admission decision.", f(&a.Admit.Shed), "decision", "shed")
		r.Gauge("agg_admission_limit", "Limit on fan-outs in flight.", a.Admit.Limit)
		r.Gauge("agg_admission_signal_seconds", "Last window's queueing delay signal.", func() float64 {
			d, ok := a.Admit.Signal()
			if !ok {
				return math.NaN() // no report yet
			}
			return d.Seconds()
		})
	}
	r.CounterFunc("agg_fanouts_total", "Fan-outs started.", func() float64 { return float64(a.Fanouts.Load()) })
	r.CounterFunc("agg_fanouts_with_extra_total", "Fan-outs with at least one extra RPC.", func() float64 { return float64(a.FanoutsWithExtra.Load()) })
	r.Gauge("agg_rpcs_in_flight", "Shard RPCs in flight.", func() float64 { return float64(a.rpcs.InUse()) })
	r.Gauge("agg_stale_cache_bytes", "Approximate stale cache size.", func() float64 { return float64(a.cache.Bytes()) })
}

// fanout queries every shard and merges the global top-K.
func (a *Aggregator) fanout(ctx context.Context, q string, qh, rid uint64) (*Result, error) {
	start := time.Now()
	if a.Admit != nil {
		// Shed the whole query, before any RPC: rejecting it shard by shard
		// would waste the work of the shards that did answer.
		if !a.Admit.TryAcquire(start) {
			return nil, ErrShed
		}
		defer a.Admit.Release()
	}
	dl, _ := ctx.Deadline()
	sctx, cancel := context.WithDeadline(ctx, dl.Add(-a.cfg.MergeReserve))
	defer cancel()
	a.Fanouts.Add(1)
	type sr struct {
		shard int
		resp  shard.Response
		err   error
		extra bool
	}
	n := len(a.clients)
	ch := make(chan sr, n)
	req := rpc.Request{QH: qh, RID: rid, K: a.cfg.K, Q: q}
	for s := range a.clients {
		go func(s int) {
			r, err := a.clients[s].Query(sctx, req)
			ch <- sr{s, r.Value, err, r.ExtraSent}
		}(s)
	}
	hits := make([]Hit, 0, n*a.cfg.K)
	var missing []int
	extras := 0
	for i := 0; i < n; i++ {
		r := <-ch
		if r.extra {
			extras++
		}
		if r.err != nil {
			missing = append(missing, r.shard)
			continue
		}
		for _, h := range r.resp.Hits {
			hits = append(hits, Hit{h.ID, h.Score, r.shard, h.Title, h.Snippet})
		}
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score != hits[j].Score {
			return hits[i].Score > hits[j].Score
		}
		return hits[i].ID < hits[j].ID // same order as a single index
	})
	if len(hits) > a.cfg.K {
		// A copy: a slice would keep every shard's discarded hits and their
		// text in memory for as long as the result is cached.
		hits = append([]Hit(nil), hits[:a.cfg.K]...)
	}
	sort.Ints(missing)
	if extras > 0 {
		a.FanoutsWithExtra.Add(1)
	}
	res := &Result{Extras: extras, Hits: hits, Complete: len(missing) == 0, Covered: n - len(missing), Total: n, Missing: missing, snapshot: start.UnixNano()}
	if !res.Complete && (!a.cfg.Partial || len(missing) > a.cfg.MaxMissing) {
		return nil, &IncompleteError{res.Covered, n}
	}
	return res, nil
}

// Search answers one query. fresh=true marks a time-sensitive query that
// must not be served from the stale cache.
func (a *Aggregator) Search(ctx context.Context, q string, rid uint64, fresh bool) (*Result, error) {
	if a.cfg.Normalize != nil {
		q = a.cfg.Normalize(q)
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, a.cfg.DefaultDeadline)
		defer cancel()
	}
	r, err := a.search(ctx, q, rid, fresh, true)
	if errors.Is(err, ErrShed) {
		if r, ok := a.staleFor(a.key(q), fresh); ok {
			return r, nil
		}
	}
	return r, err
}

// NewRID returns a request ID for a request that came without one. Replicas
// are chosen from the request ID, so a fixed one would send every such
// query to the same replicas.
func (a *Aggregator) NewRID() uint64 {
	return shard.Mix(a.rids.Add(1) ^ uint64(time.Now().UnixNano()))
}

func (a *Aggregator) key(q string) string { return q + "|k=" + strconv.Itoa(a.cfg.K) }

func (a *Aggregator) search(ctx context.Context, q string, rid uint64, fresh, mayRetry bool) (*Result, error) {
	qh := shard.HashString(q)
	if !a.cfg.Coalesce {
		r, err := a.fanout(ctx, q, qh, rid)
		if err != nil {
			return nil, err
		}
		return r.withRole("direct"), nil
	}
	key := a.key(q)
	dl, _ := ctx.Deadline()
	c, leader, err := a.group.Join(key, func() (*Result, error) {
		lctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), dl)
		defer cancel()
		r, err := a.fanout(lctx, q, qh, rid)
		if err == nil && r.Complete {
			a.cache.Put(key, r) // partial results are never cached
		}
		return r, err
	})
	if errors.Is(err, coalesce.ErrTooManyFlights) {
		a.coal["busy"].Inc()
		return a.fallback(ctx, key, q, qh, rid, fresh, mayRetry, nil)
	}
	role := "joined"
	if leader {
		role = "leader"
	}
	stall := time.NewTimer(a.cfg.StallAfter)
	defer stall.Stop()
	select {
	case <-c.Done():
		a.coal[role].Inc()
		r, err := c.Val()
		if err == nil {
			return r.withRole(role), nil
		}
		if leader {
			return nil, err // the leader's own attempt: same as without coalescing
		}
		a.coal["shared_failure"].Inc()
		if a.cfg.NoFailureIsolation {
			return nil, err
		}
		return a.isolate(ctx, key, q, rid, fresh, mayRetry, err)
	case <-stall.C:
		a.group.ForgetIf(key, c) // only this generation; later arrivals start fresh
		if leader {
			a.coal["leader"].Inc()
			return a.wait(ctx, c, "leader")
		}
		return a.fallback(ctx, key, q, qh, rid, fresh, mayRetry, c)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// isolate keeps a shared failure from becoming every joiner's failure.
// Without coalescing each joiner would have made its own attempt, so a
// joiner gets: a stale result, else ONE retry that goes through the
// coalescer again (joiners that fail together retry together, as one new
// flight), if enough of its deadline is left; else the error.
func (a *Aggregator) isolate(ctx context.Context, key, q string, rid uint64, fresh, mayRetry bool, cause error) (*Result, error) {
	if r, ok := a.staleFor(key, fresh); ok {
		return r, nil
	}
	dl, _ := ctx.Deadline()
	// A shed query is not retried: admission refused it because the shards
	// are overloaded, and a retry would only ask again.
	if errors.Is(cause, ErrShed) || !mayRetry || time.Until(dl) < a.cfg.MinRetryBudget {
		return nil, cause
	}
	a.coal["retry"].Inc()
	r, err := a.search(ctx, q, rid, fresh, false)
	if err != nil {
		return nil, err
	}
	return r.withRole("retry-" + r.Role), nil
}

func (a *Aggregator) staleFor(key string, fresh bool) (*Result, bool) {
	if fresh {
		return nil, false
	}
	r, ok := a.cache.Get(key)
	if !ok {
		return nil, false
	}
	r2, ok := a.filterDeleted(r)
	if !ok {
		return nil, false
	}
	a.coal["stale"].Inc()
	s := r2.withRole("stale")
	s.Stale = true
	s.AgeMs = float64(time.Now().UnixNano()-r2.snapshot) / 1e6
	return s, true
}

// fallback for a stalled or refused waiter: stale result, else a bounded
// direct fetch, else keep waiting on the call it already joined.
func (a *Aggregator) fallback(ctx context.Context, key, q string, qh, rid uint64, fresh, mayRetry bool, c *coalesce.Call[*Result]) (*Result, error) {
	if r, ok := a.staleFor(key, fresh); ok {
		return r, nil
	}
	units := int64(len(a.clients))
	if a.direct.TryAcquire(units) {
		defer a.direct.Release(units)
		a.coal["direct"].Inc()
		r, err := a.fanout(ctx, q, qh, rid)
		if err != nil {
			return nil, err
		}
		return r.withRole("direct"), nil
	}
	if c == nil {
		return nil, ErrDegraded
	}
	a.coal["late"].Inc()
	r, err := a.wait(ctx, c, "late")
	if err != nil && ctx.Err() == nil {
		a.coal["shared_failure"].Inc()
		if a.cfg.NoFailureIsolation {
			return nil, err
		}
		return a.isolate(ctx, key, q, rid, fresh, mayRetry, err)
	}
	return r, err
}

func (a *Aggregator) wait(ctx context.Context, c *coalesce.Call[*Result], role string) (*Result, error) {
	select {
	case <-c.Done():
		r, err := c.Val()
		if err != nil {
			return nil, err
		}
		return r.withRole(role), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// filterDeleted drops documents deleted since the result was cached. A stale
// result that lost any document is not served (ok=false), so a takedown takes
// effect immediately.
func (a *Aggregator) filterDeleted(r *Result) (*Result, bool) {
	if a.cfg.Tombstones == nil {
		return r, true
	}
	for _, h := range r.Hits {
		if a.cfg.Tombstones.Deleted(h.ID) {
			return nil, false
		}
	}
	return r, true
}

// ServeHTTP: GET /search?q=...&rid=...&fresh=1, optional X-Deadline header.
func (a *Aggregator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/metrics" {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		a.Reg.WriteText(w)
		return
	}
	start := time.Now()
	ctx := r.Context()
	if v := r.Header.Get("X-Deadline"); v != "" {
		if ns, err := strconv.ParseInt(v, 10, 64); err == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, time.Unix(0, ns))
			defer cancel()
		}
	}
	q := r.URL.Query()
	rid, err := strconv.ParseUint(q.Get("rid"), 10, 64)
	if err != nil {
		rid = a.NewRID()
	}
	res, err := a.Search(ctx, q.Get("q"), rid, q.Get("fresh") == "1")
	a.latency.Observe(time.Since(start).Seconds())
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		body := map[string]any{"error": err.Error()}
		if errors.Is(err, ErrShed) {
			a.outcomes["shed"].Inc()
			body["shed"] = true
		} else {
			a.outcomes["error"].Inc()
		}
		var ie *IncompleteError
		if errors.As(err, &ie) {
			body["covered"], body["total"] = ie.Covered, ie.Total
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(body)
		return
	}
	switch {
	case res.Stale:
		a.outcomes["stale"].Inc()
	case res.Complete:
		a.outcomes["complete"].Inc()
	default:
		a.outcomes["partial"].Inc()
	}
	a.missing.Observe(float64(res.Total - res.Covered))
	json.NewEncoder(w).Encode(res)
}
