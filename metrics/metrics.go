// Package metrics is a small, dependency-free implementation of counters,
// gauges and histograms that renders the Prometheus text exposition format.
// (client_golang could not be downloaded in the build environment.)
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

type Counter struct{ v atomic.Int64 }

func (c *Counter) Add(n int64)  { c.v.Add(n) }
func (c *Counter) Inc()         { c.v.Add(1) }
func (c *Counter) Value() int64 { return c.v.Load() }

type Gauge struct{ f func() float64 }

// Histogram has fixed upper bounds (seconds); counts are cumulative on output.
type Histogram struct {
	bounds []float64
	mu     sync.Mutex // guards counts and sum, so a scrape sees both at one instant
	counts []int64    // per bucket, non-cumulative; last = +Inf
	sum    float64
}

func NewHistogram(bounds []float64) *Histogram {
	return &Histogram{bounds: bounds, counts: make([]int64, len(bounds)+1)}
}

func (h *Histogram) Observe(v float64) {
	i := sort.SearchFloat64s(h.bounds, v)
	h.mu.Lock()
	h.counts[i]++
	h.sum += v
	h.mu.Unlock()
}

// snapshot copies the state under the lock, so the caller can write it out
// without blocking Observe.
func (h *Histogram) snapshot() (counts []int64, sum float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]int64(nil), h.counts...), h.sum
}

// LatencyBuckets: 14 bounds, 5 ms to 2 s.
var LatencyBuckets = []float64{.005, .01, .02, .03, .05, .075, .1, .15, .2, .3, .4, .6, 1, 2}

type series struct {
	name, help, kind string
	labels           string
	counter          *Counter
	gauge            *Gauge
	hist             *Histogram
}

// Registry renders all registered series.
type Registry struct {
	mu     sync.Mutex
	series []*series
	index  map[string]*series
}

func NewRegistry() *Registry { return &Registry{index: map[string]*series{}} }

func labelString(kv []string) string {
	if len(kv) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i+1 < len(kv); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=%q", kv[i], kv[i+1])
	}
	b.WriteByte('}')
	return b.String()
}

func (r *Registry) get(name, help, kind string, kv []string, mk func(*series)) *series {
	key := name + labelString(kv)
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.index[key]; ok {
		return s
	}
	s := &series{name: name, help: help, kind: kind, labels: labelString(kv)}
	mk(s)
	r.series = append(r.series, s)
	r.index[key] = s
	return s
}

// Counter returns the counter for name and label pairs, creating it once.
func (r *Registry) Counter(name, help string, kv ...string) *Counter {
	return r.get(name, help, "counter", kv, func(s *series) { s.counter = &Counter{} }).counter
}

func (r *Registry) Gauge(name, help string, f func() float64, kv ...string) {
	r.get(name, help, "gauge", kv, func(s *series) { s.gauge = &Gauge{f} })
}

// CounterFunc exposes a monotonically increasing value read from f.
func (r *Registry) CounterFunc(name, help string, f func() float64, kv ...string) {
	r.get(name, help, "counter", kv, func(s *series) { s.gauge = &Gauge{f} })
}

func (r *Registry) Histogram(name, help string, bounds []float64, kv ...string) *Histogram {
	return r.get(name, help, "histogram", kv, func(s *series) { s.hist = NewHistogram(bounds) }).hist
}

func withLabel(labels, k, v string) string {
	if labels == "" {
		return fmt.Sprintf("{%s=%q}", k, v)
	}
	return labels[:len(labels)-1] + fmt.Sprintf(",%s=%q}", k, v)
}

// WriteText renders the Prometheus text format.
func (r *Registry) WriteText(w io.Writer) {
	r.mu.Lock()
	ss := append([]*series(nil), r.series...)
	r.mu.Unlock()
	sort.SliceStable(ss, func(i, j int) bool { return ss[i].name < ss[j].name })
	last := ""
	for _, s := range ss {
		if s.name != last {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", s.name, s.help, s.name, s.kind)
			last = s.name
		}
		switch {
		case s.counter != nil:
			fmt.Fprintf(w, "%s%s %d\n", s.name, s.labels, s.counter.Value())
		case s.gauge != nil:
			fmt.Fprintf(w, "%s%s %g\n", s.name, s.labels, s.gauge.f())
		case s.hist != nil:
			counts, sum := s.hist.snapshot()
			var cum int64
			for i, b := range s.hist.bounds {
				cum += counts[i]
				fmt.Fprintf(w, "%s_bucket%s %d\n", s.name, withLabel(s.labels, "le", fmt.Sprint(b)), cum)
			}
			cum += counts[len(s.hist.bounds)]
			fmt.Fprintf(w, "%s_bucket%s %d\n", s.name, withLabel(s.labels, "le", "+Inf"), cum)
			if math.IsNaN(sum) {
				sum = 0
			}
			fmt.Fprintf(w, "%s_sum%s %g\n%s_count%s %d\n", s.name, s.labels, sum, s.name, s.labels, cum)
		}
	}
}
