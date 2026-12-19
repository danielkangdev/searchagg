package agg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"searchagg/admit"
	"searchagg/cluster"
	"searchagg/rpc"
	"searchagg/shard"
)

func baseCfg(c *cluster.Cluster) Config {
	return Config{
		Replicas: c.Replicas, K: 10,
		DefaultDeadline: 300 * time.Millisecond, MergeReserve: 10 * time.Millisecond,
		HedgeFloor: 15 * time.Millisecond, InstanceRatio: 0.05, InstanceBurst: 20,
		ShardRatio: 0.2, ShardBurst: 5, SatLimit: 16,
		MaxMissing: 3, StallAfter: 100 * time.Millisecond, MaxFlightsPerKey: 2,
		StaleTTL: time.Minute, StaleBytes: 1 << 20, DirectFetchRPCs: 64, RPCLimit: 4096,
		Tombstones: c.Tombstones,
	}
}

func start(t *testing.T, o cluster.Options) *cluster.Cluster {
	t.Helper()
	if o.Shards == 0 {
		o.Shards, o.Replicas, o.Docs = 8, 3, 4000
	}
	if o.Median == 0 {
		o.Median, o.Sigma = 3*time.Millisecond, 0.3
	}
	c, err := cluster.Start(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func sameHits(t *testing.T, got []Hit, want []shard.Hit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d hits, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID {
			t.Fatalf("hit %d: got doc %d, want %d", i, got[i].ID, want[i].ID)
		}
	}
}

func TestMergeMatchesBruteForce(t *testing.T) {
	c := start(t, cluster.Options{})
	a := New(baseCfg(c))
	for _, q := range []string{"alpha", "beta", "gamma"} {
		r, err := a.Search(context.Background(), q, 1, false)
		if err != nil {
			t.Fatal(err)
		}
		if !r.Complete || r.Covered != 8 {
			t.Fatalf("incomplete: %+v", r)
		}
		sameHits(t, r.Hits, c.Reference(shard.HashString(q), 10, nil))
	}
}

func TestDeadlineHonouredWhenEverythingHangs(t *testing.T) {
	c := start(t, cluster.Options{Faults: &shard.Faults{HangProb: 1}, CheckCancel: true})
	cfg := baseCfg(c)
	cfg.DefaultDeadline = 100 * time.Millisecond
	a := New(cfg)
	t0 := time.Now()
	_, err := a.Search(context.Background(), "q", 1, false)
	var ie *IncompleteError
	if !errors.As(err, &ie) || ie.Covered != 0 {
		t.Fatalf("want IncompleteError with 0 covered, got %v", err)
	}
	if el := time.Since(t0); el > 140*time.Millisecond {
		t.Fatalf("took %v with a 100ms deadline", el)
	}
}

func outage(shards ...int) func(time.Time, int) bool {
	return func(_ time.Time, s int) bool {
		for _, x := range shards {
			if s == x {
				return true
			}
		}
		return false
	}
}

func TestPartialResultMetadataAndContent(t *testing.T) {
	c := start(t, cluster.Options{Faults: &shard.Faults{Outage: outage(2, 5)}, CheckCancel: true})
	cfg := baseCfg(c)
	cfg.Partial = true
	cfg.DefaultDeadline = 120 * time.Millisecond
	a := New(cfg)
	r, err := a.Search(context.Background(), "delta", 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if r.Complete || r.Covered != 6 || len(r.Missing) != 2 || r.Missing[0] != 2 || r.Missing[1] != 5 {
		t.Fatalf("bad metadata: %+v", r)
	}
	sameHits(t, r.Hits, c.Reference(shard.HashString("delta"), 10, []int{0, 1, 3, 4, 6, 7}))
}

func TestPartialBeyondLimitIsError(t *testing.T) {
	c := start(t, cluster.Options{Faults: &shard.Faults{Outage: outage(0, 1, 2, 3)}, CheckCancel: true})
	cfg := baseCfg(c)
	cfg.Partial = true
	cfg.DefaultDeadline = 100 * time.Millisecond
	a := New(cfg)
	_, err := a.Search(context.Background(), "q", 1, false)
	var ie *IncompleteError
	if !errors.As(err, &ie) || ie.Covered != 4 {
		t.Fatalf("want IncompleteError covered=4, got %v", err)
	}
}

func TestCoalescingSharesOneFanout(t *testing.T) {
	c := start(t, cluster.Options{Median: 30 * time.Millisecond, Sigma: 0.1})
	cfg := baseCfg(c)
	cfg.Coalesce = true
	a := New(cfg)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := a.Search(context.Background(), "hot", 1, false); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if l := a.group.Leaders.Load(); l > 2 {
		t.Fatalf("%d leaders for 50 concurrent identical queries", l)
	}
	if p := a.HStats.Primaries.Load(); p > 2*8 {
		t.Fatalf("%d shard RPCs; want at most 2 fan-outs of 8", p)
	}
}

func TestStaleServedOnStallButNotAfterDeletion(t *testing.T) {
	var down bool
	var mu sync.Mutex
	f := &shard.Faults{Outage: func(time.Time, int) bool { mu.Lock(); defer mu.Unlock(); return down }}
	c := start(t, cluster.Options{Faults: f, CheckCancel: true})
	cfg := baseCfg(c)
	cfg.Coalesce, cfg.StallAfter, cfg.DirectFetchRPCs = true, 30*time.Millisecond, 0
	cfg.DefaultDeadline = 150 * time.Millisecond
	a := New(cfg)
	first, err := a.Search(context.Background(), "news", 1, false)
	if err != nil || !first.Complete {
		t.Fatalf("warm-up failed: %v", err)
	}
	mu.Lock()
	down = true
	mu.Unlock()

	// A leader is stuck; a second caller stalls and gets the stale result.
	go a.Search(context.Background(), "news", 2, false)
	time.Sleep(5 * time.Millisecond)
	r, err := a.Search(context.Background(), "news", 3, false)
	if err != nil || !r.Stale || r.Role != "stale" {
		t.Fatalf("want stale result, got %+v %v", r, err)
	}
	// fresh=true must never get stale.
	if r, err := a.Search(context.Background(), "news", 4, true); err == nil && r.Stale {
		t.Fatal("time-sensitive query got a stale result")
	}
	// After a takedown of a cached document, the stale result is not served.
	c.Tombstones.Delete(first.Hits[0].ID)
	time.Sleep(160 * time.Millisecond) // let earlier flights finish
	go a.Search(context.Background(), "news", 5, false)
	time.Sleep(5 * time.Millisecond)
	if r, err := a.Search(context.Background(), "news", 6, false); err == nil && r.Stale {
		t.Fatal("stale result containing a deleted document was served")
	}
}

func TestHedgeCutsSlowReplica(t *testing.T) {
	slow := func(s *shard.Server) {
		if s.Shard == 0 && s.Replica == 0 {
			s.Median, s.Sigma = 200*time.Millisecond, 0
		}
	}
	run := func(hedgeOn bool) time.Duration {
		c := start(t, cluster.Options{Shards: 8, Replicas: 3, Docs: 4000, Median: 3 * time.Millisecond, Sigma: 0.2, CheckCancel: true, Tune: slow})
		cfg := baseCfg(c)
		cfg.Hedge, cfg.InstanceBurst, cfg.ShardBurst, cfg.ShardRatio = hedgeOn, 50, 50, 1
		a := New(cfg)
		var worst time.Duration
		for i := 0; i < 9; i++ {
			t0 := time.Now()
			if _, err := a.Search(context.Background(), "q", uint64(i), false); err != nil {
				t.Fatal(err)
			}
			if d := time.Since(t0); d > worst {
				worst = d
			}
		}
		return worst
	}
	off, on := run(false), run(true)
	if off < 190*time.Millisecond || on > 100*time.Millisecond {
		t.Fatalf("worst latency without hedge %v, with hedge %v", off, on)
	}
}

func TestCancellationReachesServer(t *testing.T) {
	waste := func(check bool) time.Duration {
		slow := func(s *shard.Server) {
			if s.Replica == 0 {
				s.Median, s.Sigma = 150*time.Millisecond, 0
			}
		}
		c := start(t, cluster.Options{Shards: 4, Replicas: 2, Docs: 1000, Median: 3 * time.Millisecond, Sigma: 0.2, CheckCancel: check, Tune: slow})
		cfg := baseCfg(c)
		cfg.Hedge, cfg.InstanceBurst, cfg.ShardBurst, cfg.ShardRatio = true, 50, 50, 1
		a := New(cfg)
		for i := 0; i < 6; i++ {
			a.Search(context.Background(), "q", uint64(i), false)
		}
		time.Sleep(250 * time.Millisecond)
		return time.Duration(c.Stats.WastedNanos.Load())
	}
	with, without := waste(true), waste(false)
	if !(with < without/5) {
		t.Fatalf("wasted server time with cancel checks %v, without %v", with, without)
	}
	t.Logf("wasted server time: with checks %v, without %v", with, without)
}

func TestMetricsEndpoint(t *testing.T) {
	c := start(t, cluster.Options{})
	a := New(baseCfg(c))
	srv := httptest.NewServer(a)
	defer srv.Close()
	a.Search(context.Background(), "q", 1, false)
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{"agg_shard_rpcs_total{kind=\"primary\"} 8", "# TYPE agg_request_duration_seconds histogram", "agg_hedge_suppressed_total{reason=\"budget\"}"} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q", want)
		}
	}
}

// joinScenario starts a leader with rid 1, then n joiners with other rids
// while the leader's fan-out is in flight. Returns the leader's error and the
// joiners' results.
func joinScenario(t *testing.T, fail func(uint64, int) bool, minRetry time.Duration, n int) (*Aggregator, error, []*Result, []error) {
	t.Helper()
	c := start(t, cluster.Options{Shards: 8, Replicas: 3, Docs: 4000, Median: 30 * time.Millisecond, Sigma: 0.1,
		CheckCancel: true, Faults: &shard.Faults{Fail: fail}})
	cfg := baseCfg(c)
	cfg.Coalesce, cfg.MinRetryBudget = true, minRetry
	a := New(cfg)
	var leaderErr error
	done := make(chan struct{})
	go func() { _, leaderErr = a.Search(context.Background(), "hot", 1, false); close(done) }()
	time.Sleep(3 * time.Millisecond)
	res, errs := make([]*Result, n), make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res[i], errs[i] = a.Search(context.Background(), "hot", uint64(2+i), false)
		}(i)
	}
	wg.Wait()
	<-done
	return a, leaderErr, res, errs
}

// Regression: a leader-specific failure used to fail every joiner.
func TestJoinerDoesNotInheritLeaderFailure(t *testing.T) {
	a, leaderErr, res, errs := joinScenario(t, func(rid uint64, s int) bool { return rid == 1 && s == 0 }, 50*time.Millisecond, 20)
	if leaderErr == nil {
		t.Fatal("leader should fail: its own fan-out lost shard 0")
	}
	for i := range res {
		if errs[i] != nil || !strings.HasPrefix(res[i].Role, "retry-") || !res[i].Complete {
			t.Fatalf("joiner %d: %+v %v", i, res[i], errs[i])
		}
	}
	if f := a.Fanouts.Load(); f != 2 {
		t.Fatalf("want 2 fan-outs (original + one coalesced retry), got %d", f)
	}
}

// A failure that persists must not cause a retry storm: each joiner retries
// at most once, and the retries coalesce.
func TestPersistentFailureRetriesOnceAndCoalesces(t *testing.T) {
	a, leaderErr, _, errs := joinScenario(t, func(_ uint64, s int) bool { return s == 0 }, 50*time.Millisecond, 20)
	if leaderErr == nil {
		t.Fatal("leader should fail")
	}
	for i, err := range errs {
		if err == nil {
			t.Fatalf("joiner %d succeeded against a persistent failure", i)
		}
	}
	if f := a.Fanouts.Load(); f > 3 {
		t.Fatalf("%d fan-outs for 21 requests; retries did not coalesce", f)
	}
}

func TestNoRetryWithoutDeadlineBudget(t *testing.T) {
	a, _, _, errs := joinScenario(t, func(rid uint64, s int) bool { return rid == 1 && s == 0 }, time.Second, 10)
	for i, err := range errs {
		if err == nil {
			t.Fatalf("joiner %d retried without enough deadline left", i)
		}
	}
	if f := a.Fanouts.Load(); f != 1 {
		t.Fatalf("want 1 fan-out, got %d", f)
	}
}

// holdSlot starts a slow query that holds the only admission slot, and
// waits until its RPCs reach the shards.
func holdSlot(t *testing.T, a *Aggregator, c *cluster.Cluster) chan struct{} {
	t.Helper()
	done := make(chan struct{})
	n0 := c.Stats.Requests.Load()
	go func() { a.Search(context.Background(), "holder", 999, true); close(done) }()
	for c.Stats.Requests.Load() == n0 {
		time.Sleep(time.Millisecond)
	}
	return done
}

func admission1() *admit.Config {
	return &admit.Config{Target: 50 * time.Millisecond, Window: time.Hour, Initial: 1, Min: 1, Max: 1, Increase: 1, Beta: 0.5}
}

func TestShedQuerySendsNoRPC(t *testing.T) {
	c := start(t, cluster.Options{Median: 60 * time.Millisecond, Sigma: 0.1})
	cfg := baseCfg(c)
	cfg.Admission = admission1()
	a := New(cfg)
	done := holdSlot(t, a, c)
	_, err := a.Search(context.Background(), "q", 1, false)
	if !errors.Is(err, ErrShed) {
		t.Fatalf("want ErrShed, got %v", err)
	}
	<-done
	if got := c.Stats.Requests.Load(); got != 8 {
		t.Fatalf("%d shard requests, want 8 (the holder's only)", got)
	}
	if a.Admit.Shed.Load() != 1 || a.Fanouts.Load() != 1 {
		t.Fatalf("shed %d fan-outs %d", a.Admit.Shed.Load(), a.Fanouts.Load())
	}
}

func TestShedServesStaleUnlessFresh(t *testing.T) {
	c := start(t, cluster.Options{Median: 60 * time.Millisecond, Sigma: 0.1})
	cfg := baseCfg(c)
	cfg.Coalesce, cfg.Admission = true, admission1()
	a := New(cfg)
	if _, err := a.Search(context.Background(), "q", 1, false); err != nil {
		t.Fatal(err)
	}
	done := holdSlot(t, a, c)
	r, err := a.Search(context.Background(), "q", 2, false)
	if err != nil || !r.Stale {
		t.Fatalf("want a stale answer, got %+v %v", r, err)
	}
	if _, err := a.Search(context.Background(), "q", 3, true); !errors.Is(err, ErrShed) {
		t.Fatalf("fresh query: want ErrShed, got %v", err)
	}
	<-done
}

func TestShedQueryIsNotRetried(t *testing.T) {
	c := start(t, cluster.Options{})
	cfg := baseCfg(c)
	cfg.Coalesce, cfg.Admission = true, admission1()
	cfg.MinRetryBudget = 10 * time.Millisecond
	a := New(cfg)
	// Enough deadline for a retry: only the kind of error decides.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := a.isolate(ctx, a.key("q"), "q", 1, false, true, ErrShed)
	if !errors.Is(err, ErrShed) || a.Fanouts.Load() != 0 || c.Stats.Requests.Load() != 0 {
		t.Fatalf("err %v, fan-outs %d, shard requests %d", err, a.Fanouts.Load(), c.Stats.Requests.Load())
	}
	// Any other shared failure is retried once, under the same conditions.
	r, err := a.isolate(ctx, a.key("q"), "q", 1, false, true, &IncompleteError{0, 8})
	if err != nil || a.Fanouts.Load() != 1 || !strings.HasPrefix(r.Role, "retry-") {
		t.Fatalf("other error not retried: %+v %v, fan-outs %d", r, err, a.Fanouts.Load())
	}
}

func TestShedIsA503CountedApart(t *testing.T) {
	c := start(t, cluster.Options{Median: 60 * time.Millisecond, Sigma: 0.1})
	cfg := baseCfg(c)
	cfg.Admission = admission1()
	a := New(cfg)
	done := holdSlot(t, a, c)
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, httptest.NewRequest("GET", "/search?q=x&rid=5", nil))
	<-done
	var body map[string]any
	json.NewDecoder(rec.Body).Decode(&body)
	if rec.Code != 503 || body["shed"] != true {
		t.Fatalf("status %d body %v", rec.Code, body)
	}
	rec = httptest.NewRecorder()
	a.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	m := rec.Body.String()
	for _, want := range []string{"agg_admission_signal_seconds NaN", `agg_requests_total{outcome="shed"} 1`, `agg_requests_total{outcome="error"} 0`, `agg_admission_total{decision="shed"} 1`} {
		if !strings.Contains(m, want) {
			t.Fatalf("metrics missing %q", want)
		}
	}
}

// End to end: shards with one worker and a long queue report their queueing
// delay, and the limit falls.
func TestQueueingDelayCutsLimit(t *testing.T) {
	c := start(t, cluster.Options{Shards: 4, Replicas: 1, Docs: 400, Median: 10 * time.Millisecond, Sigma: 0.1, Workers: 1, CheckCancel: true})
	cfg := baseCfg(c)
	cfg.DefaultDeadline = 2 * time.Second
	cfg.Admission = &admit.Config{Target: 5 * time.Millisecond, Window: 50 * time.Millisecond, Initial: 32, Min: 1, Max: 64, Increase: 1, Beta: 0.5}
	a := New(cfg)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				a.Search(context.Background(), "q", uint64(i*10+j), false)
			}
		}(i)
	}
	wg.Wait()
	if _, ok := a.Admit.Signal(); !ok {
		t.Fatal("no queueing delay reached the controller")
	}
	if a.Admit.Limit() >= 32 || a.Admit.Shed.Load() == 0 {
		t.Fatalf("limit %.1f, shed %d: no reaction to a standing queue", a.Admit.Limit(), a.Admit.Shed.Load())
	}
}

func TestNoFailoverOnOverloadRejection(t *testing.T) {
	c := start(t, cluster.Options{MaxConcurrency: 1, Median: 40 * time.Millisecond, Sigma: 0.1})
	cfg := baseCfg(c)
	cfg.NoOverloadFailover, cfg.Partial, cfg.MaxMissing = true, true, 8
	a := New(cfg)
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); a.Search(context.Background(), "q", uint64(i), false) }(i)
	}
	wg.Wait()
	if c.Stats.Rejected.Load() == 0 {
		t.Fatal("no rejections; the test did not overload the replicas")
	}
	if a.HStats.Failovers.Load() != 0 || a.HStats.FailoversSkipped.Load() == 0 {
		t.Fatalf("failovers %d skipped %d", a.HStats.Failovers.Load(), a.HStats.FailoversSkipped.Load())
	}
}

// In a collapse every admitted request expires in the shard queues, so no
// reply carries a queueing delay. The limit must still fall: once a replica
// has shown that it queues, an expiry without a reply counts as a wait of at
// least the time the request was out. Each replica first replies once with
// a zero wait, then has three expiries: with the window minimum (the
// default) the expiries must outvote that reply.
func TestLimitFallsWhenEveryRequestExpires(t *testing.T) {
	for _, mean := range []bool{false, true} {
		t.Run(fmt.Sprintf("mean=%v", mean), func(t *testing.T) {
			var hang atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if hang.Load() {
					<-r.Context().Done() // never answers
					return
				}
				w.Header().Set("X-Queue-Delay", "0")
				w.Write([]byte(`{"hits":[]}`))
			}))
			defer srv.Close()
			adm := admit.New(admit.Config{Target: 5 * time.Millisecond, Window: time.Hour, Initial: 32, Min: 1, Max: 64, Increase: 1, Beta: 0.5, Mean: mean}, 3)
			reps := make([]reporting, 3)
			for i := range reps {
				reps[i] = newReporting(&rpc.Replica{Base: srv.URL, Client: srv.Client()}, i, adm)
			}
			call := func(i int) error {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()
				_, err := reps[i].Call(ctx, rpc.Request{})
				return err
			}
			for i := range reps {
				if err := call(i); err != nil {
					t.Fatal(err)
				}
			}
			hang.Store(true)
			for i := range reps {
				for j := 0; j < 3; j++ {
					if call(i) == nil {
						t.Fatal("hung replica answered")
					}
				}
			}
			adm.TryAcquire(time.Now().Add(2 * time.Hour)) // close the window
			if d, ok := adm.Signal(); !ok || d < 10*time.Millisecond || adm.Limit() >= 32 {
				t.Fatalf("signal %v (ok %v), limit %.1f: expiries did not count", d, ok, adm.Limit())
			}
		})
	}
}

// A 503 from a full queue is not served either: with the window minimum,
// refusals that are the majority of a replica's samples must not be hidden
// by one reply that found a free worker.
func TestRejectionsOutvoteOneFastReply(t *testing.T) {
	var full atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if full.Load() {
			w.Header().Set("X-Queue-Delay", strconv.FormatInt(int64(100*time.Millisecond), 10))
			http.Error(w, "overloaded", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-Queue-Delay", "0")
		w.Write([]byte(`{"hits":[]}`))
	}))
	defer srv.Close()
	adm := admit.New(admit.Config{Target: 5 * time.Millisecond, Window: time.Hour, Initial: 32, Min: 1, Max: 64, Increase: 1, Beta: 0.5}, 1)
	p := newReporting(&rpc.Replica{Base: srv.URL, Client: srv.Client()}, 0, adm)
	p.Call(context.Background(), rpc.Request{})
	full.Store(true)
	for i := 0; i < 3; i++ {
		if _, err := p.Call(context.Background(), rpc.Request{}); !errors.Is(err, rpc.ErrOverloaded) {
			t.Fatalf("want ErrOverloaded, got %v", err)
		}
	}
	adm.TryAcquire(time.Now().Add(2 * time.Hour))
	if d, _ := adm.Signal(); d != 100*time.Millisecond || adm.Limit() >= 32 {
		t.Fatalf("signal %v limit %.1f: refusals hidden", d, adm.Limit())
	}
}

// Before a replica has replied with a queueing delay (no queue in the shard
// model, or not yet seen), an expiry is not a queueing sample: a hung
// replica must not look like a queue.
func TestExpiryIgnoredWithoutQueue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	adm := admit.New(admit.Config{Target: 5 * time.Millisecond, Window: time.Hour, Initial: 32, Min: 1, Max: 64, Increase: 1, Beta: 0.5}, 1)
	p := newReporting(&rpc.Replica{Base: srv.URL, Client: srv.Client()}, 0, adm)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	p.Call(ctx, rpc.Request{})
	cancel()
	adm.TryAcquire(time.Now().Add(2 * time.Hour))
	if _, ok := adm.Signal(); ok || adm.Limit() != 32 {
		t.Fatalf("expiry counted without a queue: limit %.1f", adm.Limit())
	}
}
