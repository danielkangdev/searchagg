// Command bench runs reproducible experiments against a local cluster.
//
// Every experiment replays the same seeded trace (arrival times, queries,
// request ids) against a fresh cluster with the same fault plan, so outcomes
// can be compared per request. All numbers come from this one machine; they
// describe the model, not any production system.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"searchagg/admit"
	"searchagg/agg"
	"searchagg/cluster"
	"searchagg/shard"
)

type params struct {
	QPS, BurstQPS          float64
	Dur, BurstAt, BurstLen time.Duration
	Seed                   int64
	HangProb, ErrProb      float64
	SlowFrac               float64
	OutageRate             float64 // outage events per second
	OutageDur              time.Duration
	Budget                 float64 // instance hedge budget ratio
	Tag                    string
	Shards                 int
	Median                 time.Duration // median simulated service time
	Deadline               time.Duration // end-to-end deadline of a query
	MaxMissing             int           // shards a partial answer may lack
	Workers                int           // per replica; 0 = original model, service time independent of load
	MaxConcurrency         int64         // requests a replica admits at once, waiting ones included
	Uniform                bool          // draw queries uniformly from a large set, so coalescing cannot absorb load
	Phases                 []phase       // replaces QPS and Dur when set
	Admit                  admit.Config  // for experiments with admission control
	KM                     bool          // hedge delay from a Kaplan-Meier p95 (cancelled primaries censored)
}

// phase is a part of the trace with its own arrival rate.
type phase struct {
	From, To time.Duration
	QPS      float64
}

// parsePhases reads "15s@110,20s@330": length@qps, one after the other.
func parsePhases(v string) ([]phase, error) {
	var out []phase
	var at time.Duration
	for _, f := range strings.Split(v, ",") {
		l, q, ok := strings.Cut(f, "@")
		d, err1 := time.ParseDuration(l)
		qps, err2 := strconv.ParseFloat(q, 64)
		if !ok || err1 != nil || err2 != nil || d <= 0 || qps <= 0 {
			return nil, fmt.Errorf("bad phase %q, want length@qps", f)
		}
		out = append(out, phase{at, at + d, qps})
		at += d
	}
	return out, nil
}

type arrival struct {
	At    time.Duration
	Query string
	RID   uint64
	Fresh bool
	Burst bool
}

// outage is a window in which every replica of the listed shards is down.
type outage struct {
	From, To time.Duration
	Shards   []int
}

type outcome struct {
	RID     uint64
	At      time.Duration
	Burst   bool
	Latency time.Duration
	Status  string // complete | partial | stale | error | shed
	Role    string
	Covered int
	Extras  int
	AgeMs   float64
	Hits    []agg.Hit
	Query   string
	Injured int           // max shards down in an outage overlapping this request
	SendLag time.Duration // how late the request was sent after its scheduled arrival
}

func trace(p params) []arrival {
	rng := rand.New(rand.NewSource(p.Seed))
	zipf := rand.NewZipf(rng, 1.2, 1, 19999)
	var out []arrival
	var rid uint64
	query := func() string {
		if p.Uniform {
			return "u" + strconv.FormatInt(rng.Int63n(1e9), 10)
		}
		return "q" + strconv.FormatUint(zipf.Uint64(), 10)
	}
	phases := p.Phases
	if len(phases) == 0 {
		phases = []phase{{0, p.Dur, p.QPS}}
	}
	for _, ph := range phases {
		for t := ph.From.Seconds(); t < ph.To.Seconds(); t += rng.ExpFloat64() / ph.QPS {
			rid++
			out = append(out, arrival{At: time.Duration(t * float64(time.Second)), Query: query(), RID: rid, Fresh: rng.Float64() < 0.05})
		}
	}
	if p.BurstQPS > 0 {
		b0 := p.BurstAt.Seconds()
		for t := b0; t < b0+p.BurstLen.Seconds(); t += rng.ExpFloat64() / p.BurstQPS {
			rid++
			out = append(out, arrival{At: time.Duration(t * float64(time.Second)), Query: "breaking-news", RID: rid, Burst: true})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At < out[j].At })
	return out
}

// outages draws a Poisson schedule of multi-shard outages; k shards per event
// with P(k=1,2,3,4,6) = .35,.25,.20,.10,.10 (k>3 exceeds the partial limit).
func outages(p params) []outage {
	rng := rand.New(rand.NewSource(p.Seed*7919 + 17))
	var out []outage
	if p.OutageRate <= 0 {
		return nil
	}
	for t := rng.ExpFloat64() / p.OutageRate; t < p.Dur.Seconds(); t += rng.ExpFloat64() / p.OutageRate {
		u, k := rng.Float64(), 1
		switch {
		case u < .35:
			k = 1
		case u < .60:
			k = 2
		case u < .80:
			k = 3
		case u < .90:
			k = 4
		default:
			k = 6
		}
		from := time.Duration(t * float64(time.Second))
		out = append(out, outage{from, from + p.OutageDur, rng.Perm(p.Shards)[:min(k, p.Shards)]})
	}
	return out
}

func injured(sched []outage, from, to time.Duration) int {
	k := 0
	for _, o := range sched {
		if o.From < to && from < o.To && len(o.Shards) > k {
			k = len(o.Shards)
		}
	}
	return k
}

type expCfg struct {
	Name                               string
	Hedge, Coalesce, Partial, NoCancel bool
	NoIsolation                        bool
	Admit                              bool // admission control before the fan-out
	NoFailover                         bool // no failover after an overload rejection
	Extra                              bool // runs only when named with -exp
}

var experiments = []expCfg{
	{Name: "baseline"},
	{Name: "hedge", Hedge: true},
	{Name: "coalesce", Coalesce: true},
	{Name: "coalesce-noiso", Coalesce: true, NoIsolation: true},
	{Name: "partial", Partial: true},
	{Name: "combined", Hedge: true, Coalesce: true, Partial: true},
	{Name: "combined-nocancel", Hedge: true, Coalesce: true, Partial: true, NoCancel: true},
	{Name: "nohedge", Coalesce: true, Partial: true, Extra: true}, // combined without hedging
	// Overload protection, each on top of combined.
	{Name: "admit", Hedge: true, Coalesce: true, Partial: true, Admit: true, Extra: true},
	{Name: "nofailover", Hedge: true, Coalesce: true, Partial: true, NoFailover: true, Extra: true},
	{Name: "protect", Hedge: true, Coalesce: true, Partial: true, Admit: true, NoFailover: true, Extra: true},
}

func cpuSeconds() float64 {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	tv := func(t syscall.Timeval) float64 { return float64(t.Sec) + float64(t.Usec)/1e6 }
	return tv(ru.Utime) + tv(ru.Stime)
}

// machineCPU returns busy and total CPU time of the whole machine (inside a
// container: of the virtual machine that runs it). It also sees the load of
// other processes, which cpuSeconds does not. Zeros when unavailable.
func machineCPU() (busy, total float64) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0
	}
	line, _, _ := strings.Cut(string(b), "\n")
	for i, f := range strings.Fields(line) {
		v, err := strconv.ParseFloat(f, 64)
		if i == 0 || err != nil || i > 8 { // "cpu" label; guest time is already in user time
			continue
		}
		total += v
		if i != 4 && i != 5 { // idle, iowait
			busy += v
		}
	}
	return busy, total
}

func pct(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(xs)))) - 1
	if i < 0 {
		i = 0
	}
	return xs[i]
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := 0.0
	for _, x := range xs {
		s += x
	}
	return s / float64(len(xs))
}

func latencyStats(os []outcome, keep func(outcome) bool) map[string]float64 {
	var xs []float64
	for _, o := range os {
		if keep(o) {
			xs = append(xs, float64(o.Latency)/1e6)
		}
	}
	sort.Float64s(xs)
	return map[string]float64{"n": float64(len(xs)), "p50": pct(xs, .5), "p95": pct(xs, .95), "p99": pct(xs, .99), "p999": pct(xs, .999)}
}

func sendLag(os []outcome, keep func(outcome) bool) map[string]float64 {
	var xs []float64
	for _, o := range os {
		if keep(o) {
			xs = append(xs, float64(o.SendLag)/1e6)
		}
	}
	sort.Float64s(xs)
	return map[string]float64{"p50": pct(xs, .5), "p99": pct(xs, .99), "max": pct(xs, 1)}
}

func readCoal(a *agg.Aggregator) map[string]float64 {
	coal := map[string]float64{}
	var mb strings.Builder
	a.Reg.WriteText(&mb)
	for _, line := range strings.Split(mb.String(), "\n") {
		if strings.HasPrefix(line, "agg_coalesce_total{") {
			var k string
			var v float64
			fmt.Sscanf(strings.ReplaceAll(strings.TrimPrefix(line, "agg_coalesce_total{outcome=\""), "\"}", " "), "%s %g", &k, &v)
			coal[k] = v
		}
	}
	return coal
}

func run(e expCfg, p params, tr []arrival, sched []outage) (map[string]any, []outcome, error) {
	var traceStart atomic.Int64 // unix nanos; 0 until the trace starts
	faults := &shard.Faults{
		ReloadPeriod: 30 * time.Second, ReloadDur: 1500 * time.Millisecond,
		SlowFrac: p.SlowFrac, SlowMin: 150 * time.Millisecond, SlowMax: 350 * time.Millisecond,
		HangProb: p.HangProb, ErrProb: p.ErrProb,
		Outage: func(now time.Time, s int) bool {
			t0 := traceStart.Load()
			if t0 == 0 {
				return false
			}
			el := time.Duration(now.UnixNano() - t0)
			for _, o := range sched {
				if el >= o.From && el < o.To {
					for _, x := range o.Shards {
						if x == s {
							return true
						}
					}
				}
			}
			return false
		},
	}
	c, err := cluster.Start(cluster.Options{
		Shards: p.Shards, Replicas: 3, Docs: 1000 * p.Shards,
		Median: p.Median, Sigma: 0.5,
		MaxConcurrency: p.MaxConcurrency, Workers: p.Workers, CheckCancel: !e.NoCancel, Faults: faults, Seed: uint64(p.Seed),
	})
	if err != nil {
		return nil, nil, err
	}
	defer c.Close()
	var adm *admit.Config
	if e.Admit {
		cfg := p.Admit
		adm = &cfg
	}
	a := agg.New(agg.Config{
		Replicas: c.Replicas, K: 10,
		DefaultDeadline: p.Deadline, MergeReserve: 10 * time.Millisecond,
		Hedge: e.Hedge, HedgeFloor: 15 * time.Millisecond,
		InstanceRatio: p.Budget, InstanceBurst: 64, ShardRatio: 0.2, ShardBurst: 4,
		SatLimit: 16, QueueLimit: p.MaxConcurrency * 3 / 4, Breaker: true, CensoredTracker: p.KM,
		Partial: e.Partial, MaxMissing: p.MaxMissing,
		Coalesce: e.Coalesce, StallAfter: 150 * time.Millisecond, MaxFlightsPerKey: 2,
		StaleTTL: 5 * time.Minute, StaleBytes: 32 << 20, DirectFetchRPCs: 128,
		MinRetryBudget: 100 * time.Millisecond, NoFailureIsolation: e.NoIsolation,
		RPCLimit: 8192, Tombstones: c.Tombstones,
		Admission: adm, NoOverloadFailover: e.NoFailover,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	hs := &http.Server{Handler: a}
	go hs.Serve(ln)
	defer hs.Close()
	base := "http://" + ln.Addr().String()
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 512, DisableCompression: true}}

	// Warm connections and the latency trackers with distinct queries: 256
	// fan-outs fill each shard's 256-sample tracker, so the trace does not
	// start on the initial 40 ms hedge delay (it is first recomputed after 32
	// samples). Eight at a time keeps the queueing model below capacity.
	warm := make(chan int)
	var wwg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wwg.Add(1)
		go func() {
			defer wwg.Done()
			for i := range warm {
				resp, err := client.Get(base + "/search?q=warm" + strconv.Itoa(i) + "&rid=" + strconv.Itoa(1_000_000+i))
				if err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			}
		}()
	}
	for i := 0; i < 256; i++ {
		warm <- i
	}
	close(warm)
	wwg.Wait()
	// Reset counters so the trace is measured without the warm-up.
	for _, v := range []interface{ Store(int64) }{
		&a.HStats.Primaries, &a.HStats.Extras, &a.HStats.Failovers, &a.HStats.ExtraWins, &a.HStats.FailoverWins,
		&a.HStats.SuppressedBudget, &a.HStats.SuppressedSat, &a.HStats.SuppressedNoTarget,
		&a.HStats.SuppressedBreaker, &a.HStats.SuppressedLimiter, &a.HStats.ShedPrimaries, &a.HStats.FailoversSkipped,
		&a.Fanouts, &a.FanoutsWithExtra,
		&c.Stats.Requests, &c.Stats.Rejected, &c.Stats.Canceled, &c.Stats.BusyNanos, &c.Stats.WastedNanos,
		&c.Stats.WorkerNanos, &c.Stats.WorkerWastedNanos, &c.Stats.QueueNanos, &c.Stats.ExpiredInQueue,
	} {
		v.Store(0)
	}
	if a.Admit != nil {
		a.Admit.Reset() // the trace starts from the initial limit, not the warm-up's
	}
	coal0 := readCoal(a)

	type sample struct {
		t                                    time.Duration
		cpu, busy, total                     float64
		rpc, hedges, hedgeWins, breakerBlock int64
		limit                                float64 // admission limit; 0 without admission
	}
	var samples []sample
	stopSampler := make(chan struct{})
	samplerDone := make(chan struct{})
	t0 := time.Now()
	traceStart.Store(t0.UnixNano())
	cpu0 := cpuSeconds()
	take := func() sample {
		st := a.HStats
		busy, total := machineCPU()
		lim := 0.0
		if a.Admit != nil {
			lim = a.Admit.Limit()
		}
		return sample{time.Since(t0), cpuSeconds(), busy, total, st.Primaries.Load() + st.Extras.Load(),
			st.Extras.Load() - st.Failovers.Load(), st.ExtraWins.Load() - st.FailoverWins.Load(), st.SuppressedBreaker.Load(), lim}
	}
	samples = append(samples, take())
	// Without /proc/stat the machine CPU reads as 0 and the host-health check
	// would pass silently; record it so the run counts as invalid.
	_, tot := machineCPU()
	machineOK := tot > 0
	if !machineOK {
		fmt.Fprintln(os.Stderr, "warning: machine CPU unavailable (no /proc/stat); host health cannot be checked")
	}
	go func() {
		tk := time.NewTicker(time.Second)
		defer tk.Stop()
		defer close(samplerDone)
		for {
			select {
			case <-tk.C:
				samples = append(samples, take())
			case <-stopSampler:
				return
			}
		}
	}()

	// Scheduling lag: how late a 5 ms sleep ends. Service times are sleeps, so
	// a large lag means the machine, not the model, is setting the latency.
	var lags []float64
	var lagAt []time.Duration
	lagDone := make(chan struct{})
	go func() {
		defer close(lagDone)
		for {
			select {
			case <-stopSampler:
				return
			default:
			}
			s0 := time.Now()
			time.Sleep(5 * time.Millisecond)
			lags = append(lags, float64(time.Since(s0)-5*time.Millisecond)/1e6)
			lagAt = append(lagAt, s0.Sub(t0))
		}
	}()

	outs := make([]outcome, len(tr))
	var wg sync.WaitGroup
	for i, ar := range tr {
		if d := ar.At - time.Since(t0); d > 0 {
			time.Sleep(d)
		}
		wg.Add(1)
		go func(i int, ar arrival) {
			defer wg.Done()
			u := base + "/search?q=" + ar.Query + "&rid=" + strconv.FormatUint(ar.RID, 10)
			if ar.Fresh {
				u += "&fresh=1"
			}
			// Latency counts from the scheduled arrival, so a late generator
			// cannot hide delay (no coordinated omission); the lateness itself
			// is reported as send lag.
			st := t0.Add(ar.At)
			o := outcome{RID: ar.RID, At: ar.At, Burst: ar.Burst, Query: ar.Query, SendLag: time.Since(st)}
			resp, err := client.Get(u)
			if err != nil {
				o.Status, o.Latency = "error", time.Since(st)
				outs[i] = o
				return
			}
			var body struct {
				Hits     []agg.Hit `json:"hits"`
				Complete bool      `json:"complete"`
				Covered  int       `json:"covered"`
				Stale    bool      `json:"stale"`
				Role     string    `json:"role"`
				Extras   int       `json:"extras"`
				AgeMs    float64   `json:"age_ms"`
				Shed     bool      `json:"shed"`
			}
			json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			o.Latency = time.Since(st)
			o.Covered, o.Hits, o.Role, o.Extras, o.AgeMs = body.Covered, body.Hits, body.Role, body.Extras, body.AgeMs
			switch {
			case resp.StatusCode != 200 && body.Shed:
				o.Status = "shed"
			case resp.StatusCode != 200:
				o.Status = "error"
			case body.Stale:
				o.Status = "stale"
			case body.Complete:
				o.Status = "complete"
			default:
				o.Status = "partial"
			}
			outs[i] = o
		}(i, ar)
	}
	wg.Wait()
	wall := time.Since(t0).Seconds()
	cpu := (cpuSeconds() - cpu0) / (wall * float64(runtime.NumCPU()))
	close(stopSampler)
	<-samplerDone
	<-lagDone
	for i := range outs {
		outs[i].Injured = injured(sched, outs[i].At, outs[i].At+outs[i].Latency)
	}

	// Per-second series: CPU share, RPCs, hedges, hedge wins, breaker blocks.
	var series [][]float64
	var cpuPerSec, machinePerSec, burstRates, otherRates []float64
	for i := 1; i < len(samples); i++ {
		x, y := samples[i-1], samples[i]
		dt := (y.t - x.t).Seconds()
		cu := (y.cpu - x.cpu) / (dt * float64(runtime.NumCPU()))
		r := float64(y.rpc-x.rpc) / dt
		series = append(series, []float64{y.t.Seconds(), cu, r, float64(y.hedges - x.hedges), float64(y.hedgeWins - x.hedgeWins), float64(y.breakerBlock - x.breakerBlock), (y.busy - x.busy) / math.Max(y.total-x.total, 1), y.limit})
		cpuPerSec = append(cpuPerSec, cu)
		machinePerSec = append(machinePerSec, series[len(series)-1][6])
		mid := y.t - 500*time.Millisecond
		if p.BurstQPS > 0 && mid >= p.BurstAt && mid < p.BurstAt+p.BurstLen {
			burstRates = append(burstRates, r)
		} else if mid < p.Dur {
			otherRates = append(otherRates, r)
		}
	}
	phases := phaseStats(p.Phases, outs, series, p.Deadline)
	for i, ph := range p.Phases {
		var in []float64
		for j, at := range lagAt {
			if at >= ph.From && at < ph.To {
				in = append(in, lags[j])
			}
		}
		sort.Float64s(in)
		phases[i]["lag_p50"], phases[i]["lag_p99"] = pct(in, .5), pct(in, .99)
		for _, c := range series {
			if mid := c[0] - 0.5; mid >= ph.From.Seconds() && mid < ph.To.Seconds() {
				phases[i]["machine_cpu_max"] = math.Max(phases[i]["machine_cpu_max"], c[6])
			}
		}
	}
	sort.Float64s(lags)
	sortedCPU := append([]float64(nil), cpuPerSec...)
	sort.Float64s(sortedCPU)
	machineMean := mean(machinePerSec)
	sort.Float64s(machinePerSec)

	counts := map[string]int{}
	for _, o := range outs {
		counts[o.Status]++
	}
	n := float64(len(outs))
	st := a.HStats
	prim, extra := float64(st.Primaries.Load()), float64(st.Extras.Load())

	// Quality against the exact full-index top-10.
	idcg := 0.0
	for i := 0; i < 10; i++ {
		idcg += 1 / math.Log2(float64(i+2))
	}
	refCache := map[string]map[uint64]bool{}
	ref := func(q string) map[uint64]bool {
		if m, ok := refCache[q]; ok {
			return m
		}
		m := map[uint64]bool{}
		for _, h := range c.Reference(shard.HashString(q), 10, nil) {
			m[h.ID] = true
		}
		refCache[q] = m
		return m
	}
	var recallPartial, ndcgPartial, lossAnswered []float64
	for _, o := range outs {
		if o.Status == "error" || o.Status == "shed" {
			continue
		}
		// With distinct queries the reference top-10 is computed per request,
		// which is slow; a complete answer equals it, so it counts as no loss
		// without the check.
		if p.Uniform && o.Status == "complete" {
			lossAnswered = append(lossAnswered, 0)
			continue
		}
		in := ref(o.Query)
		got, dcg := 0, 0.0
		for i, h := range o.Hits {
			if in[h.ID] {
				got++
				dcg += 1 / math.Log2(float64(i+2))
			}
		}
		lossAnswered = append(lossAnswered, 1-float64(got)/10)
		if o.Status == "partial" {
			recallPartial = append(recallPartial, float64(got)/10)
			ndcgPartial = append(ndcgPartial, dcg/idcg)
		}
	}

	// Hot key: fan-outs per burst request.
	hot := map[string]float64{}
	burstN := 0.0
	var ages []float64
	for _, o := range outs {
		if o.Status == "stale" {
			ages = append(ages, o.AgeMs)
		}
		if !o.Burst {
			continue
		}
		burstN++
		hot["status_"+o.Status]++
		// Errors carry no role; count them as fan-outs (upper bound).
		switch o.Role {
		case "leader", "direct", "retry-leader", "retry-direct", "":
			hot["fanouts"]++
		}
	}
	if burstN > 0 {
		hot["requests"] = burstN
		hot["fanouts_per_request"] = hot["fanouts"] / burstN
	}
	sort.Float64s(ages)

	coal := readCoal(a)
	for k := range coal {
		coal[k] -= coal0[k]
	}

	res := map[string]any{
		"experiment": e.Name, "tag": p.Tag, "seed": p.Seed, "queries": len(outs),
		"outage_events":        len(sched),
		"cpu":                  map[string]float64{"mean": cpu, "p95_1s": pct(sortedCPU, .95), "max_1s": pct(sortedCPU, 1)},
		"machine_cpu_ok":       machineOK,
		"machine_cpu":          map[string]float64{"mean": machineMean, "p95_1s": pct(machinePerSec, .95), "max_1s": pct(machinePerSec, 1)},
		"sched_lag_ms":         map[string]float64{"p50": pct(lags, .5), "p99": pct(lags, .99), "max": pct(lags, 1)},
		"send_lag_ms":          sendLag(outs, func(outcome) bool { return true }),
		"latency_ms":           latencyStats(outs, func(outcome) bool { return true }),
		"latency_ms_no_outage": latencyStats(outs, func(o outcome) bool { return o.Injured == 0 }),
		"latency_ms_ok":        latencyStats(outs, func(o outcome) bool { return o.Status != "error" && o.Status != "shed" }),
		"latency_ms_burst":     latencyStats(outs, func(o outcome) bool { return o.Burst }),
		"rate": map[string]float64{
			"complete": float64(counts["complete"]) / n, "partial": float64(counts["partial"]) / n,
			"stale": float64(counts["stale"]) / n, "error": float64(counts["error"]) / n,
			"shed": float64(counts["shed"]) / n,
		},
		"rpc": map[string]float64{
			"primary": prim, "extra": extra,
			"per_query":          (prim + extra) / n,
			"extra_over_primary": extra / math.Max(prim, 1),
			"fanouts":            float64(a.Fanouts.Load()),
			"fanouts_with_extra": float64(a.FanoutsWithExtra.Load()) / math.Max(float64(a.Fanouts.Load()), 1),
			"failovers":          float64(st.Failovers.Load()),
			"hedge_wins":         float64(st.ExtraWins.Load() - st.FailoverWins.Load()),
			"suppressed_budget":  float64(st.SuppressedBudget.Load()),
			"suppressed_sat":     float64(st.SuppressedSat.Load()),
			"suppressed_breaker": float64(st.SuppressedBreaker.Load()),
			"suppressed_limiter": float64(st.SuppressedLimiter.Load()),
			"shed_primaries":     float64(st.ShedPrimaries.Load()),
			"failovers_skipped":  float64(st.FailoversSkipped.Load()),
			"rate_burst_mean":    mean(burstRates),
			"rate_other_mean":    mean(otherRates),
		},
		"coalesce": coal,
		"hot_key":  hot,
		"stale":    map[string]float64{"n": float64(len(ages)), "age_ms_p50": pct(ages, .5), "age_ms_max": pct(ages, 1)},
		"server": map[string]float64{
			"requests": float64(c.Stats.Requests.Load()), "rejected": float64(c.Stats.Rejected.Load()),
			"cancelled": float64(c.Stats.Canceled.Load()),
			"busy_s":    float64(c.Stats.BusyNanos.Load()) / 1e9, "wasted_s": float64(c.Stats.WastedNanos.Load()) / 1e9,
			"worker_s": float64(c.Stats.WorkerNanos.Load()) / 1e9, "worker_wasted_s": float64(c.Stats.WorkerWastedNanos.Load()) / 1e9,
			"queue_s": float64(c.Stats.QueueNanos.Load()) / 1e9, "expired_in_queue": float64(c.Stats.ExpiredInQueue.Load()),
		},
		"quality": map[string]float64{
			"partial_n": float64(len(recallPartial)), "partial_recall10": mean(recallPartial), "partial_ndcg10": mean(ndcgPartial),
			"answered_recall_loss": mean(lossAnswered),
		},
		"phases":     phases,
		"per_second": series, // [t_s, cpu, rpc/s, hedges, hedge wins, breaker blocks, machine cpu, admission limit]
	}
	if a.Admit != nil {
		res["admission"] = map[string]float64{"admitted": float64(a.Admit.Admitted.Load()), "shed": float64(a.Admit.Shed.Load()), "final_limit": a.Admit.Limit()}
	}
	return res, outs, nil
}

// phaseStats splits a run by the phase in which each request arrived. Goodput
// counts answers (complete, partial or stale) that arrived within the
// deadline, measured from the scheduled arrival.
func phaseStats(phases []phase, outs []outcome, series [][]float64, deadline time.Duration) []map[string]float64 {
	var res []map[string]float64
	for i, ph := range phases {
		n, good := 0, 0
		m := map[string]float64{"from_s": ph.From.Seconds(), "to_s": ph.To.Seconds(), "target_qps": ph.QPS}
		in := func(o outcome) bool { return o.At >= ph.From && o.At < ph.To }
		answered := map[int]int{} // per second of arrival
		total := map[int]int{}
		for _, o := range outs {
			if !in(o) {
				continue
			}
			n++
			m["n_"+o.Status]++
			sec := int(o.At / time.Second)
			total[sec]++
			if o.Status != "error" && o.Status != "shed" && o.Latency <= deadline {
				good++
				answered[sec]++
			}
		}
		secs := (ph.To - ph.From).Seconds()
		m["n"] = float64(n)
		m["offered_qps"], m["goodput_qps"] = float64(n)/secs, float64(good)/secs
		ok := latencyStats(outs, func(o outcome) bool { return in(o) && o.Status != "error" && o.Status != "shed" })
		sl := sendLag(outs, in)
		m["send_lag_p99"], m["send_lag_max"] = sl["p99"], sl["max"]
		m["ok_p50"], m["ok_p95"], m["ok_p99"] = ok["p50"], ok["p95"], ok["p99"]
		// Samples cover the second before their timestamp.
		rpcs, hedges := 0.0, 0.0
		for _, x := range series {
			if mid := x[0] - 0.5; mid >= ph.From.Seconds() && mid < ph.To.Seconds() {
				rpcs += x[2]
				hedges += x[3]
			}
		}
		m["rpc_per_s"], m["hedge_per_s"] = rpcs/secs, hedges/secs
		if i > 0 {
			// Seconds until 3 seconds in a row answer at least 99%; -1 = never.
			m["settle_s"] = -1
			run := 0
			for s := int(ph.From / time.Second); s < int(ph.To/time.Second); s++ {
				if float64(answered[s]) < 0.99*float64(total[s]) {
					run = 0
					continue
				}
				if run++; run == 3 {
					m["settle_s"] = float64(s-2) - ph.From.Seconds()
					break
				}
			}
		}
		res = append(res, m)
	}
	return res
}

func transitions(a, b []outcome) map[string]int {
	m := map[string]int{}
	byRID := map[uint64]string{}
	for _, o := range a {
		byRID[o.RID] = o.Status
	}
	for _, o := range b {
		m[byRID[o.RID]+"->"+o.Status]++
	}
	return m
}

func byInjured(os []outcome) map[string]map[string]int {
	m := map[string]map[string]int{}
	for _, o := range os {
		k := strconv.Itoa(o.Injured)
		if m[k] == nil {
			m[k] = map[string]int{}
		}
		m[k][o.Status]++
	}
	return m
}

func main() {
	var p params
	flag.Float64Var(&p.QPS, "qps", 60, "base arrival rate")
	flag.Float64Var(&p.BurstQPS, "burst-qps", 45, "extra rate of one hot query during the burst")
	flag.DurationVar(&p.Dur, "dur", 60*time.Second, "trace length")
	flag.DurationVar(&p.BurstAt, "burst-at", 25*time.Second, "burst start")
	flag.DurationVar(&p.BurstLen, "burst-len", 10*time.Second, "burst length")
	flag.Int64Var(&p.Seed, "seed", 1, "trace and fault seed")
	flag.Float64Var(&p.HangProb, "hang", 0.0005, "per replica-request probability of no response")
	flag.Float64Var(&p.ErrProb, "err", 0.0005, "per replica-request probability of a fast error")
	flag.Float64Var(&p.SlowFrac, "slow", 0.05, "fraction of requests slowed while a replica reloads")
	flag.Float64Var(&p.OutageRate, "outage-rate", 0.2, "multi-shard outage events per second")
	flag.DurationVar(&p.OutageDur, "outage-dur", 30*time.Millisecond, "outage event length")
	flag.Float64Var(&p.Budget, "budget", 0.05, "instance hedge budget (extra/primary)")
	flag.StringVar(&p.Tag, "tag", "nominal", "scenario label")
	flag.IntVar(&p.Shards, "shards", 64, "index shards (3 replicas each, 1000 documents per shard)")
	flag.DurationVar(&p.Median, "median", 12*time.Millisecond, "median simulated service time")
	flag.DurationVar(&p.Deadline, "deadline", 400*time.Millisecond, "end-to-end deadline of a query")
	flag.IntVar(&p.MaxMissing, "max-missing", 3, "shards a partial answer may lack")
	flag.IntVar(&p.Workers, "workers", 0, "requests a replica serves at once, the rest queue (0 = service time independent of load)")
	flag.Int64Var(&p.MaxConcurrency, "max-concurrency", 64, "requests a replica admits at once, waiting ones included")
	flag.BoolVar(&p.Uniform, "uniform", false, "distinct queries instead of a Zipf mix with a hot key")
	flag.DurationVar(&p.Admit.Target, "admit-target", 50*time.Millisecond, "admission: queueing delay target")
	flag.DurationVar(&p.Admit.Window, "admit-window", 500*time.Millisecond, "admission: update window")
	flag.Float64Var(&p.Admit.Initial, "admit-initial", 64, "admission: initial limit on fan-outs in flight")
	flag.Float64Var(&p.Admit.Max, "admit-max", 1024, "admission: largest limit")
	flag.Float64Var(&p.Admit.Increase, "admit-increase", 2, "admission: limit added per window below target")
	flag.Float64Var(&p.Admit.Beta, "admit-beta", 0.5, "admission: cut per unit of relative excess delay")
	flag.Float64Var(&p.Admit.Quantile, "admit-quantile", 0.5, "admission: quantile over replicas of their window delays")
	flag.BoolVar(&p.Admit.Mean, "admit-mean", false, "admission: per-replica window mean instead of minimum")
	flag.BoolVar(&p.KM, "km", false, "hedge delay: keep primaries cancelled by a hedge as censored samples (Kaplan-Meier p95)")
	phases := flag.String("phases", "", "arrival rates over time as length@qps,... (replaces -qps, -dur and the burst)")
	prof := flag.String("cpuprofile", "", "write a CPU profile of all runs to this file")
	only := flag.String("exp", "", "comma-separated experiment names (default all but nohedge, admit, nofailover, protect)")
	outDir := flag.String("out", "results", "output directory")
	flag.Parse()

	if *phases != "" {
		var err error
		if p.Phases, err = parsePhases(*phases); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		p.Dur, p.QPS, p.BurstQPS = p.Phases[len(p.Phases)-1].To, 0, 0
	}
	if *prof != "" {
		f, err := os.Create(*prof)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	os.MkdirAll(*outDir, 0o755)
	tr := trace(p)
	sched := outages(p)
	fmt.Printf("[%s] trace: %d requests, %d outage events, seed %d, %d CPUs\n", p.Tag, len(tr), len(sched), p.Seed, runtime.NumCPU())
	env := map[string]any{"cpus": runtime.NumCPU(), "go": runtime.Version(), "platform": runtime.GOOS + "/" + runtime.GOARCH}
	all := map[string][]outcome{}
	var summaries []map[string]any
	for _, e := range experiments {
		if *only == "" && e.Extra {
			continue
		}
		if *only != "" && !strings.Contains(","+*only+",", ","+e.Name+",") {
			continue
		}
		res, outs, err := run(e, p, tr, sched)
		if err != nil {
			fmt.Fprintln(os.Stderr, e.Name, err)
			os.Exit(1)
		}
		res["by_injured"] = byInjured(outs)
		all[e.Name] = outs
		summaries = append(summaries, res)
		lat := res["latency_ms"].(map[string]float64)
		no := res["latency_ms_no_outage"].(map[string]float64)
		rate := res["rate"].(map[string]float64)
		rp := res["rpc"].(map[string]float64)
		cpu := res["cpu"].(map[string]float64)
		fmt.Printf("%-18s p99 %5.0f (no-outage p95 %5.0f p99 %5.0f) | err %.2f%% shed %.2f%% part %.2f%% stale %.2f%% | rpc/q %.1f extra %.2f%% | cpu mean %.0f%% max %.0f%% (machine max %.0f%%) lag p99 %.1fms\n",
			e.Name, lat["p99"], no["p95"], no["p99"], 100*rate["error"], 100*rate["shed"], 100*rate["partial"], 100*rate["stale"],
			rp["per_query"], 100*rp["extra_over_primary"], 100*cpu["mean"], 100*cpu["max_1s"], 100*res["machine_cpu"].(map[string]float64)["max_1s"], res["sched_lag_ms"].(map[string]float64)["p99"])
		for _, m := range res["phases"].([]map[string]float64) {
			fmt.Printf("    %3.0f-%3.0fs offered %4.0f goodput %4.0f/s (partial %4.0f, shed %4.0f) | ok p50 %4.0f p95 %4.0f p99 %4.0f | hedges %.1f%% | settle %.0fs | cpu max %.0f%% lag p99 %.1fms send lag p99 %.1fms\n",
				m["from_s"], m["to_s"], m["offered_qps"], m["goodput_qps"], m["n_partial"]/(m["to_s"]-m["from_s"]), m["n_shed"]/(m["to_s"]-m["from_s"]),
				m["ok_p50"], m["ok_p95"], m["ok_p99"], 100*m["hedge_per_s"]/math.Max(m["rpc_per_s"]-m["hedge_per_s"], 1), m["settle_s"], 100*m["machine_cpu_max"], m["lag_p99"], m["send_lag_p99"])
		}
		runtime.GC()
		time.Sleep(2 * time.Second)
	}
	pairs := map[string]map[string]int{}
	if b, ok := all["baseline"]; ok {
		for name, outs := range all {
			if name != "baseline" {
				pairs["baseline->"+name] = transitions(b, outs)
			}
		}
	}
	f, err := os.Create(filepath.Join(*outDir, fmt.Sprintf("%s-seed%d.json", p.Tag, p.Seed)))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", " ")
	if err := enc.Encode(map[string]any{"env": env, "params": p, "outages": sched, "experiments": summaries, "transitions": pairs}); err != nil {
		fmt.Fprintln(os.Stderr, "write summary:", err)
		os.Exit(1)
	}
	f.Close()
}
