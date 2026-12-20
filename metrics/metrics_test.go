package metrics

import (
	"bytes"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func render(r *Registry) string {
	var b bytes.Buffer
	r.WriteText(&b)
	return b.String()
}

func TestWriteTextFormat(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("lat_seconds", "Latency.", []float64{0.5, 1}, "op", "read")
	// 0.5 is exactly on a bound, and "le" is inclusive.
	for _, v := range []float64{0.25, 0.5, 0.75, 4} {
		h.Observe(v)
	}
	r.Counter("req_total", "Requests.", "outcome", "ok").Add(3)
	r.Gauge("in_flight", "In flight.", func() float64 { return 2 })
	r.Counter("req_total", "Requests.", "outcome", "error").Inc()

	want := `# HELP in_flight In flight.
# TYPE in_flight gauge
in_flight 2
# HELP lat_seconds Latency.
# TYPE lat_seconds histogram
lat_seconds_bucket{op="read",le="0.5"} 2
lat_seconds_bucket{op="read",le="1"} 3
lat_seconds_bucket{op="read",le="+Inf"} 4
lat_seconds_sum{op="read"} 5.5
lat_seconds_count{op="read"} 4
# HELP req_total Requests.
# TYPE req_total counter
req_total{outcome="ok"} 3
req_total{outcome="error"} 1
`
	if got := render(r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestSameSeriesIsShared(t *testing.T) {
	r := NewRegistry()
	r.Counter("req_total", "Requests.", "outcome", "ok").Inc()
	r.Counter("req_total", "Requests.", "outcome", "ok").Inc()
	if got := render(r); strings.Count(got, "\nreq_total{") != 1 || !strings.Contains(got, `req_total{outcome="ok"} 2`) {
		t.Fatalf("want one series with value 2, got:\n%s", got)
	}
}

// observingWriter records a value after every line it receives, which is what
// live traffic does to a scrape, but at a known point.
type observingWriter struct {
	bytes.Buffer
	h *Histogram
}

func (w *observingWriter) Write(p []byte) (int, error) {
	w.h.Observe(0.1)
	return w.Buffer.Write(p)
}

// Regression: _count was read after the buckets were written, so a request
// finishing during a scrape made _count larger than the +Inf bucket. The
// Prometheus format requires them to be equal.
func TestHistogramScrapeIsConsistent(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("lat_seconds", "Latency.", []float64{0.5, 1})
	w := &observingWriter{h: h}
	r.WriteText(w)
	checkHistogram(t, w.String())
}

func TestHistogramScrapeUnderLoad(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("lat_seconds", "Latency.", []float64{0.5, 1})
	const workers, each = 4, 5000
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				h.Observe(1)
			}
		}()
	}
	for i := 0; i < 200; i++ {
		text := render(r)
		checkHistogram(t, text)
		// Every observation is 1, so the sum must equal the count too.
		sum, count := sumRe.FindStringSubmatch(text), countRe.FindStringSubmatch(text)
		if sum == nil || sum[1] != count[1] {
			t.Fatalf("_sum and _count are from different instants:\n%s", text)
		}
	}
	wg.Wait()
	if got := render(r); !strings.Contains(got, fmt.Sprintf("lat_seconds_count %d\n", workers*each)) {
		t.Fatalf("lost observations:\n%s", got)
	}
}

var (
	infRe   = regexp.MustCompile(`(?m)^lat_seconds_bucket\{le="\+Inf"\} (\d+)$`)
	sumRe   = regexp.MustCompile(`(?m)^lat_seconds_sum (\d+)$`)
	countRe = regexp.MustCompile(`(?m)^lat_seconds_count (\d+)$`)
)

func checkHistogram(t *testing.T, text string) {
	t.Helper()
	inf, count := infRe.FindStringSubmatch(text), countRe.FindStringSubmatch(text)
	if inf == nil || count == nil {
		t.Fatalf("missing +Inf bucket or _count:\n%s", text)
	}
	a, _ := strconv.Atoi(inf[1])
	b, _ := strconv.Atoi(count[1])
	if a != b {
		t.Fatalf("+Inf bucket %d != _count %d:\n%s", a, b, text)
	}
}
