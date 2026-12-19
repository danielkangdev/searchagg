package hedge

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"
)

var raceEnabled bool // set by race_test.go

// Without censored samples the Kaplan-Meier p95 is the old order statistic.
func TestQuantile95MatchesOrderStatistic(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for n := 1; n <= 300; n++ {
		s := make([]sample, n)
		d := make([]time.Duration, n)
		for i := range s {
			d[i] = time.Duration(rng.Intn(1000))
			s[i] = sample{d: d[i]}
		}
		sort.Slice(d, func(a, b int) bool { return d[a] < d[b] })
		if got, want := quantile95(s), d[n*95/100]; got != want {
			t.Fatalf("n=%d: got %v, want %v", n, got, want)
		}
	}
}

// Censored samples above every event leave the survival curve above 5%:
// the p95 is then at least the largest sample.
func TestQuantile95HeavyCensoring(t *testing.T) {
	s := []sample{{1, false}, {2, false}, {3, true}, {4, true}}
	if got := quantile95(s); got != 4 {
		t.Fatalf("got %v, want 4", got)
	}
	// Ten censored samples in the middle (51..60): survival is 0.5 after
	// 50, then falls by 1/40 per event; it first drops below 5% at the 37th
	// event after the censoring, 97. Uncensored, the answer would be 96.
	var xs []sample
	for i := 1; i <= 100; i++ {
		xs = append(xs, sample{time.Duration(i), i > 50 && i <= 60})
	}
	if got := quantile95(xs); got != 97 {
		t.Fatalf("got %v, want 97", got)
	}
	for i := range xs {
		xs[i].censored = false
	}
	if got := quantile95(xs); got != 96 {
		t.Fatalf("uncensored: got %v, want 96", got)
	}
}

func TestCensoredIgnoredUnlessEnabled(t *testing.T) {
	tr := NewLatencyTracker(4, 1, 7)
	tr.ObserveCensored(100)
	if tr.P95() != 7 || tr.seen != 0 {
		t.Fatal("censored sample recorded with Censored off")
	}
	tr.Censored = true
	tr.ObserveCensored(100)
	if tr.seen != 1 {
		t.Fatal("censored sample not recorded with Censored on")
	}
}

// hedgeLoop simulates one shard client, closed loop: each request's hedge
// fires at the tracker's current p95 (with the aggregator's 15 ms floor);
// the primary and the hedge take independent log-normal times (median 12 ms,
// sigma 0.5, as in the bench's nominal model); a hedge that answers first
// cancels the primary. It returns the fraction of requests whose primary
// crossed the threshold: the hedge demand, which should be 5%.
//
// mode "drop": a cancelled primary is not recorded (the tracker before the
// fix); "full": its true latency is recorded (a counterfactual no real
// client has); "km": it is recorded as right-censored.
func hedgeLoop(seed int64, n, window, every int, mode string) float64 {
	rng := rand.New(rand.NewSource(seed))
	logn := func() time.Duration {
		return time.Duration(12e6 * math.Exp(0.5*rng.NormFloat64()))
	}
	tr := NewLatencyTracker(window, every, 40*time.Millisecond)
	tr.Censored = mode == "km"
	exceed := 0
	for i := 0; i < n; i++ {
		th := max(tr.P95(), 15*time.Millisecond)
		lp := logn()
		if lp <= th {
			tr.Observe(lp)
			continue
		}
		exceed++
		if done := th + logn(); done < lp {
			switch mode {
			case "full":
				tr.Observe(lp)
			case "km":
				tr.ObserveCensored(done)
			}
			continue
		}
		tr.Observe(lp)
	}
	return float64(exceed) / float64(n)
}

// TestTrackerBias separates the candidate causes of a hedge demand above
// the 5% target. Run with -v for the table (results/tracker-bias.txt).
func TestTrackerBias(t *testing.T) {
	n := 100_000
	if raceEnabled {
		n = 20_000 // the race detector slows the loop down about tenfold
	}
	type row struct {
		name                string
		window, every       int
		mode                string
		lo, hi, mean, worst float64
	}
	rows := []row{
		{name: "tracker as used (drop cancelled primaries)", window: 256, every: 32, mode: "drop", lo: 0.055, hi: 0.07},
		{name: "counterfactual: record true latency", window: 256, every: 32, mode: "full", lo: 0.047, hi: 0.053},
		{name: "fix: cancelled primaries right-censored (KM)", window: 256, every: 32, mode: "km", lo: 0.047, hi: 0.053},
		{name: "staleness ruled out: recompute every sample", window: 256, every: 1, mode: "full", lo: 0.047, hi: 0.053},
		{name: "sample size ruled out: window 4096", window: 4096, every: 32, mode: "full", lo: 0.047, hi: 0.053},
		{name: "drop, recompute every sample", window: 256, every: 1, mode: "drop", lo: 0.055, hi: 0.07},
		{name: "drop, window 4096", window: 4096, every: 32, mode: "drop", lo: 0.055, hi: 0.07},
	}
	seeds := []int64{1, 2, 3}
	for i := range rows {
		r := &rows[i]
		for _, s := range seeds {
			d := hedgeLoop(s, n, r.window, r.every, r.mode)
			r.mean += d / float64(len(seeds))
			r.worst = math.Max(r.worst, math.Abs(d-0.05))
			if d < r.lo || d > r.hi {
				t.Errorf("%s, seed %d: hedge demand %.4f outside [%.3f, %.3f]", r.name, s, d, r.lo, r.hi)
			}
		}
	}
	out := fmt.Sprintf("hedge demand, target 5%%; %d requests per seed, seeds %v\n", n, seeds)
	for _, r := range rows {
		out += fmt.Sprintf("%-46s window %4d every %2d: mean %.2f%%, worst |d-5%%| %.2f pts\n", r.name, r.window, r.every, 100*r.mean, 100*r.worst)
	}
	t.Log("\n" + out)
}
