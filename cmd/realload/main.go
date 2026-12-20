// Command realload sends an open-loop load of real queries to a running
// aggregator (cmd/searchagg) and reports goodput, latency and host health
// per phase. Nothing is simulated: the shards search a real index.
//
//	realload -url http://127.0.0.1:8080 -queries data/queries.tsv \
//	    -phases 20s@100,20s@400 -seed 1 -client-cpus 8-11
//
// Queries are drawn, seeded and weighted by how often they occur, from the
// titles, redirect titles and link texts of the dump (cmd/wikiload
// -queries): a proxy for what people type, not real user traffic.
//
// Arrivals are Poisson at each phase's rate, fixed in advance from the seed;
// a query is sent at its scheduled time whether or not earlier ones have
// answered, and its latency counts from that scheduled time, so a slow
// server cannot slow the load down (no coordinated omission).
//
// Validity: under real load a busy CPU is what is being measured, so the
// CPU rule of the simulated runs does not apply. A phase is valid when the
// load generator keeps its schedule: p99 lateness of sends (until the request
// is written to its connection) and of a 5 ms sleep both at most 10 ms. The CPU of -client-cpus (load generator and
// aggregator) is reported, not used.
//
// Capacity: the highest offered rate of a valid phase in which at least 99%
// of the queries were answered complete within the deadline.
//
// With -index-dir, the true top k of each partial answer is computed from
// the shard index files afterwards, and the mean share of it that the partial
// answers kept is reported. Complete answers are left out: they keep all of
// it, because the sharded index ranks exactly as a single one.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"searchagg/search"
)

type phase struct {
	Dur  time.Duration
	Rate float64
}

// parsePhases reads "20s@100,20s@400": duration at queries per second.
func parsePhases(v string) ([]phase, error) {
	var ps []phase
	for _, f := range strings.Split(v, ",") {
		d, r, ok := strings.Cut(strings.TrimSpace(f), "@")
		dur, err1 := time.ParseDuration(d)
		rate, err2 := strconv.ParseFloat(r, 64)
		if !ok || err1 != nil || err2 != nil || dur <= 0 || rate <= 0 {
			return nil, fmt.Errorf("bad phase %q (want DURATION@QPS)", f)
		}
		ps = append(ps, phase{dur, rate})
	}
	return ps, nil
}

type name struct {
	Text  string
	Count int
}

// readNames reads "count<TAB>text" lines (cmd/wikiload -queries).
func readNames(r io.Reader) ([]name, error) {
	var ns []name
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		c, t, ok := strings.Cut(sc.Text(), "\t")
		n, err := strconv.Atoi(c)
		if !ok || err != nil || n <= 0 {
			return nil, fmt.Errorf("bad line %q (want count<TAB>text)", sc.Text())
		}
		ns = append(ns, name{t, n})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(ns) == 0 {
		return nil, fmt.Errorf("no queries")
	}
	return ns, nil
}

// drawQueries draws n queries, each with probability proportional to its count.
func drawQueries(ns []name, n int, rng *rand.Rand) []string {
	cum := make([]int, len(ns))
	t := 0
	for i, x := range ns {
		t += x.Count
		cum[i] = t
	}
	qs := make([]string, n)
	for i := range qs {
		r := rng.Intn(t)
		qs[i] = ns[sort.SearchInts(cum, r+1)].Text
	}
	return qs
}

type arrival struct {
	At time.Duration
	Q  string
}

// schedule fixes every arrival time and query in advance from the seed.
func schedule(ps []phase, qs []string, rng *rand.Rand) []arrival {
	var out []arrival
	var start time.Duration
	for _, p := range ps {
		t := 0.0
		for {
			t += rng.ExpFloat64() / p.Rate
			if t >= p.Dur.Seconds() {
				break
			}
			out = append(out, arrival{start + time.Duration(t*1e9), qs[rng.Intn(len(qs))]})
		}
		start += p.Dur
	}
	return out
}

type outcome struct {
	At      time.Duration // scheduled
	Q       string
	SendLag time.Duration
	Latency time.Duration // from the scheduled time
	Kind    string        // complete, partial, stale, shed, error
	IDs     []uint64      // documents of a partial answer, in order
}

type reply struct {
	Hits []struct {
		ID uint64 `json:"id"`
	} `json:"hits"`
	Complete bool   `json:"complete"`
	Stale    bool   `json:"stale"`
	Shed     bool   `json:"shed"`
	Error    string `json:"error"`
}

func classify(code int, body []byte) (string, []uint64) {
	var r reply
	if json.Unmarshal(body, &r) != nil {
		return "error", nil
	}
	switch {
	case code == http.StatusOK && r.Stale:
		return "stale", nil
	case code == http.StatusOK && r.Complete:
		return "complete", nil
	case code == http.StatusOK:
		ids := make([]uint64, len(r.Hits))
		for i, h := range r.Hits {
			ids[i] = h.ID
		}
		return "partial", ids
	case r.Shed:
		return "shed", nil
	}
	return "error", nil
}

// parseCPUs reads "0-3,6" into a set of CPU numbers; "" means the machine.
func parseCPUs(v string) (map[int]bool, error) {
	if v == "" {
		return nil, nil
	}
	set := map[int]bool{}
	for _, f := range strings.Split(v, ",") {
		a, b, rng := strings.Cut(f, "-")
		lo, err := strconv.Atoi(a)
		hi := lo
		if err == nil && rng {
			hi, err = strconv.Atoi(b)
		}
		if err != nil || hi < lo {
			return nil, fmt.Errorf("bad CPU list %q", v)
		}
		for c := lo; c <= hi; c++ {
			set[c] = true
		}
	}
	return set, nil
}

// cpuTimes returns busy and total time of the given CPUs (all when nil) from
// /proc/stat; zeros when it cannot be read.
func cpuTimes(cpus map[int]bool) (busy, total float64) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		fs := strings.Fields(line)
		if len(fs) < 9 || !strings.HasPrefix(fs[0], "cpu") {
			continue
		}
		if cpus == nil {
			if fs[0] != "cpu" {
				continue
			}
		} else if n, err := strconv.Atoi(fs[0][3:]); err != nil || !cpus[n] {
			continue
		}
		for i := 1; i <= 8; i++ { // guest time is already in user time
			v, _ := strconv.ParseFloat(fs[i], 64)
			total += v
			if i != 4 && i != 5 { // idle, iowait
				busy += v
			}
		}
	}
	return busy, total
}

func pct(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	i := int(math.Ceil(p*float64(len(s)))) - 1
	if i < 0 {
		i = 0
	}
	return s[i]
}

type sample struct {
	At   time.Duration
	Busy float64 // fraction of the client CPUs busy in the second before At
}

// lagObs is how late one 5 ms sleep ended, in ms.
type lagObs struct {
	At  time.Duration
	Lag float64
}

// PhaseStats is one row of the report.
type PhaseStats struct {
	Rate         float64        `json:"offered_qps"`
	Sent         int            `json:"sent"`
	Kinds        map[string]int `json:"outcomes"`
	Goodput      float64        `json:"goodput_qps"` // complete or partial within the deadline
	Complete     float64        `json:"complete_in_deadline_qps"`
	CompleteFrac float64        `json:"complete_in_deadline_frac"` // of the queries sent
	P50, P99     float64        // ms, answered queries, from the scheduled time
	SendLagP99   float64        `json:"send_lag_p99_ms"`
	CPUMax       float64        `json:"client_cpu_max"`
	LagP99       float64        `json:"sleep_lag_p99_ms"`
	Valid        bool           `json:"valid"` // the generator kept its schedule
	// Kept is the mean share of the true top k in the partial answers; -1
	// when there are none or it is not computed (no -index-dir).
	Kept float64 `json:"partial_topk_kept"`
}

type event struct {
	At  time.Duration
	Cmd string
}

// events is a repeatable flag of "DURATION=COMMAND".
type events []event

func (e *events) String() string {
	var s []string
	for _, x := range *e {
		s = append(s, x.At.String()+"="+x.Cmd)
	}
	return strings.Join(s, "; ")
}

func (e *events) Set(v string) error {
	d, cmd, ok := strings.Cut(v, "=")
	at, err := time.ParseDuration(d)
	if !ok || err != nil || at < 0 || cmd == "" {
		return fmt.Errorf("want DURATION=COMMAND, got %q", v)
	}
	*e = append(*e, event{at, cmd})
	return nil
}

type config struct {
	URL      string
	Phases   []phase
	Deadline time.Duration
	Seed     int64
	CPUs     map[int]bool
	Events   events
	Warmup   time.Duration
	MaxLag   float64 // ms, p99 of send and sleep lateness
	K        int
}

func run(c config, qs []string, logw io.Writer) ([]outcome, []sample, []lagObs, error) {
	rng := rand.New(rand.NewSource(c.Seed))
	arr := schedule(c.Phases, qs, rng)
	client := &http.Client{
		Timeout:   c.Deadline + 2*time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 1024, DisableCompression: true},
	}
	get := func(q string, wrote func()) (int, []byte, error) {
		req, err := http.NewRequest(http.MethodGet, c.URL+"/search?q="+url.QueryEscape(q), nil)
		if err != nil {
			return 0, nil, err
		}
		if wrote != nil {
			req = req.WithContext(httptrace.WithClientTrace(req.Context(),
				&httptrace.ClientTrace{WroteRequest: func(i httptrace.WroteRequestInfo) {
					if i.Err == nil { // a failed write is retried on another connection
						wrote()
					}
				}}))
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return resp.StatusCode, b, err
	}
	// Warm-up at a light closed-loop load: connections, page cache, JIT-free
	// but cold indexes. Not measured.
	for end := time.Now().Add(c.Warmup); time.Now().Before(end); {
		get(qs[rng.Intn(len(qs))], nil)
	}
	if _, tot := cpuTimes(c.CPUs); tot == 0 {
		fmt.Fprintln(logw, "warning: no CPU times in /proc/stat; client CPU reads as 0")
	}

	t0 := time.Now()
	stop := make(chan struct{})
	var mu sync.Mutex
	var samples []sample
	var lags []lagObs
	var evErrs []error
	var bg sync.WaitGroup
	bg.Add(2)
	go func() { // CPU of the client CPUs, once a second
		defer bg.Done()
		b0, t0c := cpuTimes(c.CPUs)
		tk := time.NewTicker(time.Second)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
			}
			b1, t1 := cpuTimes(c.CPUs)
			mu.Lock()
			s := sample{At: time.Since(t0)}
			if t1 > t0c {
				s.Busy = (b1 - b0) / (t1 - t0c)
			}
			samples = append(samples, s)
			mu.Unlock()
			b0, t0c = b1, t1
		}
	}()
	go func() { // scheduling lag: how late a 5 ms sleep ends
		defer bg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			s0 := time.Now()
			time.Sleep(5 * time.Millisecond)
			l := float64(time.Since(s0)-5*time.Millisecond) / 1e6
			mu.Lock()
			lags = append(lags, lagObs{time.Since(t0), l})
			mu.Unlock()
		}
	}()
	for _, e := range c.Events {
		bg.Add(1)
		go func(e event) {
			defer bg.Done()
			select {
			case <-stop:
				mu.Lock()
				evErrs = append(evErrs, fmt.Errorf("event %q at %v did not run: the load ended first", e.Cmd, e.At))
				mu.Unlock()
				return
			case <-time.After(e.At - time.Since(t0)):
			}
			out, err := exec.Command("sh", "-c", e.Cmd).CombinedOutput()
			fmt.Fprintf(logw, "at %v ran %q: err=%v %s\n", time.Since(t0).Round(time.Millisecond), e.Cmd, err, strings.TrimSpace(string(out)))
			if err != nil { // the experiment did not happen as planned
				mu.Lock()
				evErrs = append(evErrs, fmt.Errorf("event %q: %w", e.Cmd, err))
				mu.Unlock()
			}
		}(e)
	}

	outs := make([]outcome, len(arr))
	var wg sync.WaitGroup
	for i, a := range arr {
		if d := a.At - time.Since(t0); d > 0 {
			time.Sleep(d)
		}
		wg.Add(1)
		go func(i int, a arrival) {
			defer wg.Done()
			var sent atomic.Int64 // when the request was first written, since t0
			code, body, err := get(a.Q, func() { sent.CompareAndSwap(0, int64(time.Since(t0))) })
			w := sent.Load()
			lag := time.Duration(w) - a.At
			if w == 0 { // never written
				lag = time.Since(t0) - a.At
			}
			o := outcome{At: a.At, Q: a.Q, SendLag: lag, Latency: time.Since(t0) - a.At, Kind: "error"}
			if err == nil {
				o.Kind, o.IDs = classify(code, body)
			}
			outs[i] = o
		}(i, a)
	}
	wg.Wait()
	close(stop)
	bg.Wait()
	return outs, samples, lags, errors.Join(evErrs...)
}

// kept returns the share of the true top k that ids holds.
func kept(ids []uint64, truth []search.Hit) float64 {
	if len(truth) == 0 {
		return 1
	}
	in := map[uint64]bool{}
	for _, id := range ids {
		in[id] = true
	}
	n := 0
	for _, h := range truth {
		if in[uint64(h.ID)] {
			n++
		}
	}
	return float64(n) / float64(len(truth))
}

// truth is the exact top k: each shard's top k merged by score, ties to the
// smaller ID, which equals a single index of all documents.
func truth(shards []*search.Index, q string, k int) []search.Hit {
	var m []search.Hit
	for _, ix := range shards {
		m = append(m, ix.Search(q, k)...)
	}
	sort.Slice(m, func(a, b int) bool {
		if m[a].Score != m[b].Score {
			return m[a].Score > m[b].Score
		}
		return m[a].ID < m[b].ID
	})
	if len(m) > k {
		m = m[:k]
	}
	return m
}

func phaseStats(c config, outs []outcome, samples []sample, lags []lagObs, shards []*search.Index) []PhaseStats {
	var res []PhaseStats
	var from time.Duration
	for _, p := range c.Phases {
		to := from + p.Dur
		st := PhaseStats{Rate: p.Rate, Kinds: map[string]int{}}
		var lat, sendLag []float64
		good, complete := 0, 0
		keptSum, partial := 0.0, 0
		for _, o := range outs {
			if o.At < from || o.At >= to {
				continue
			}
			st.Sent++
			st.Kinds[o.Kind]++
			sendLag = append(sendLag, float64(o.SendLag)/1e6)
			if o.Kind == "complete" || o.Kind == "partial" {
				if o.Kind == "partial" && shards != nil {
					partial++
					keptSum += kept(o.IDs, truth(shards, o.Q, c.K))
				}
				lat = append(lat, float64(o.Latency)/1e6)
				if o.Latency <= c.Deadline {
					good++
					if o.Kind == "complete" {
						complete++
					}
				}
			}
		}
		st.Goodput = float64(good) / p.Dur.Seconds()
		st.Complete = float64(complete) / p.Dur.Seconds()
		if st.Sent > 0 {
			st.CompleteFrac = float64(complete) / float64(st.Sent)
		}
		st.Kept = -1
		if partial > 0 {
			st.Kept = keptSum / float64(partial)
		}
		st.P50, st.P99 = pct(lat, .5), pct(lat, .99)
		st.SendLagP99 = pct(sendLag, .99)
		var ls []float64
		for _, s := range samples {
			// A sample covers the second before s.At; use those inside the phase.
			if s.At > from+time.Second/2 && s.At <= to+time.Second/2 {
				st.CPUMax = math.Max(st.CPUMax, s.Busy)
			}
		}
		for _, l := range lags {
			if l.At >= from && l.At < to {
				ls = append(ls, l.Lag)
			}
		}
		st.LagP99 = pct(ls, .99)
		st.Valid = len(ls) > 0 && st.SendLagP99 <= c.MaxLag && st.LagP99 <= c.MaxLag
		res = append(res, st)
		from = to
	}
	return res
}

// capacity is the highest offered rate of a valid phase that answered at
// least frac of its queries complete within the deadline.
func capacity(ps []PhaseStats, frac float64) float64 {
	best := 0.0
	for _, p := range ps {
		if p.Valid && p.CompleteFrac >= frac && p.Rate > best {
			best = p.Rate
		}
	}
	return best
}

func printTable(w io.Writer, ps []PhaseStats) {
	fmt.Fprintf(w, "%8s %6s %8s %9s %6s %6s %6s %6s %6s %7s %7s %8s %5s %6s %s\n",
		"offered", "sent", "goodput", "complete%", "part", "stale", "shed", "error", "p50ms", "p99ms", "pkept", "sendlag", "cpu", "lag99", "valid")
	for _, p := range ps {
		v := "ok"
		if !p.Valid {
			v = "INVALID"
		}
		kept := "-"
		if p.Kept >= 0 {
			kept = fmt.Sprintf("%.3f", p.Kept)
		}
		fmt.Fprintf(w, "%8.0f %6d %8.1f %8.1f%% %6d %6d %6d %6d %6.1f %7.1f %7s %8.1f %4.0f%% %6.1f %s\n",
			p.Rate, p.Sent, p.Goodput, 100*p.CompleteFrac, p.Kinds["partial"], p.Kinds["stale"], p.Kinds["shed"], p.Kinds["error"],
			p.P50, p.P99, kept, p.SendLagP99, 100*p.CPUMax, p.LagP99, v)
	}
}

func loadShards(dir string) ([]*search.Index, error) {
	files, err := filepath.Glob(filepath.Join(dir, "shard-*.idx"))
	if err != nil || len(files) == 0 {
		return nil, fmt.Errorf("no shard-*.idx in %s", dir)
	}
	var out []*search.Index
	for _, path := range files {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		ix, err := search.Load(bufio.NewReaderSize(f, 1<<20))
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %v", path, err)
		}
		out = append(out, ix)
	}
	return out, nil
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "realload:", err)
	os.Exit(1)
}

func main() {
	var c config
	u := flag.String("url", "http://127.0.0.1:8080", "aggregator")
	qfile := flag.String("queries", "data/queries.tsv", "count<TAB>text lines to draw queries from (cmd/wikiload -queries)")
	empty := flag.Bool("empty", false, "send empty queries: the ceiling of the RPC path with no search work")
	phases := flag.String("phases", "20s@50", "load phases, DURATION@QPS, comma-separated")
	flag.DurationVar(&c.Deadline, "deadline", 300*time.Millisecond, "an answer counts within this time of its scheduled arrival (use the aggregator's)")
	flag.Int64Var(&c.Seed, "seed", 1, "seed of the queries and arrival times")
	cpus := flag.String("client-cpus", "", `CPUs of the load generator and aggregator, e.g. "8-11" (default: the whole machine)`)
	flag.Var(&c.Events, "at", `"DURATION=COMMAND": run a shell command this long after the measured load starts, e.g. a kill of a replica (repeatable)`)
	flag.DurationVar(&c.Warmup, "warmup", 3*time.Second, "unmeasured closed-loop warm-up")
	flag.Float64Var(&c.MaxLag, "max-lag", 10, "validity: largest p99 lateness of sends and of a 5 ms sleep, ms")
	flag.IntVar(&c.K, "k", 10, "results per query (the aggregator's -k), for the true top k")
	indexDir := flag.String("index-dir", "", "shard-N.idx files: report how much of the true top k partial answers keep")
	nq := flag.Int("n", 20000, "queries to draw (with repeats, by weight)")
	capFrac := flag.Float64("capacity-frac", 0.99, "capacity: highest rate with at least this fraction complete in the deadline")
	label := flag.String("label", "", "environment label stored with the results, e.g. cloud-4cpu or laptop-12cpu")
	out := flag.String("out", "", "write the results as JSON to this file")
	flag.Parse()
	c.URL = strings.TrimRight(*u, "/")
	var err error
	if c.Phases, err = parsePhases(*phases); err == nil {
		c.CPUs, err = parseCPUs(*cpus)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "realload:", err)
		os.Exit(2)
	}
	qs := make([]string, *nq) // all empty with -empty
	if !*empty {
		f, err := os.Open(*qfile)
		if err != nil {
			fail(err)
		}
		ns, err := readNames(f)
		f.Close()
		if err != nil {
			fail(fmt.Errorf("%s: %v", *qfile, err))
		}
		qs = drawQueries(ns, *nq, rand.New(rand.NewSource(c.Seed+1000)))
	}
	var shards []*search.Index
	if *indexDir != "" {
		if shards, err = loadShards(*indexDir); err != nil {
			fail(err)
		}
	}
	outs, samples, lags, err := run(c, qs, os.Stdout)
	if err != nil {
		fail(err)
	}
	ps := phaseStats(c, outs, samples, lags, shards)
	printTable(os.Stdout, ps)
	capQPS := capacity(ps, *capFrac)
	fmt.Printf("capacity_qps %.0f\n", capQPS)
	if *out != "" {
		res := map[string]any{
			"label": *label, "url": c.URL, "seed": c.Seed, "phases": *phases, "deadline_ms": c.Deadline.Milliseconds(),
			"empty_queries": *empty, "client_cpus": *cpus, "events": c.Events.String(),
			"capacity_frac": *capFrac, "capacity_qps": capQPS, "per_phase": ps, "time": time.Now().UTC().Format(time.RFC3339),
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			fail(err)
		}
	}
}
