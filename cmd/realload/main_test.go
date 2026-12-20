package main

import (
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"searchagg/search"
)

func TestParsePhases(t *testing.T) {
	ps, err := parsePhases("10s@50, 2m@400.5")
	if err != nil || len(ps) != 2 || ps[1].Dur != 2*time.Minute || ps[1].Rate != 400.5 {
		t.Fatalf("%v %v", ps, err)
	}
	for _, bad := range []string{"", "10s", "x@5", "10s@0", "-1s@5"} {
		if _, err := parsePhases(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestParseCPUs(t *testing.T) {
	s, err := parseCPUs("0-2,6")
	if err != nil || len(s) != 4 || !s[0] || !s[2] || !s[6] || s[3] {
		t.Fatalf("%v %v", s, err)
	}
	if s, err := parseCPUs(""); s != nil || err != nil {
		t.Fatal("empty list should mean the whole machine")
	}
	if _, err := parseCPUs("3-1"); err == nil {
		t.Fatal("reversed range accepted")
	}
}

// The schedule is fixed by the seed and has the asked rate in each phase.
func TestSchedule(t *testing.T) {
	ps := []phase{{20 * time.Second, 50}, {10 * time.Second, 400}}
	a := schedule(ps, []string{"x"}, rand.New(rand.NewSource(3)))
	b := schedule(ps, []string{"x"}, rand.New(rand.NewSource(3)))
	if len(a) != len(b) || a[100] != b[100] {
		t.Fatal("not deterministic")
	}
	n1 := 0
	for i, x := range a {
		if i > 0 && x.At < a[i-1].At {
			t.Fatal("not sorted")
		}
		if x.At < 20*time.Second {
			n1++
		}
	}
	if math.Abs(float64(n1)-1000) > 120 || math.Abs(float64(len(a)-n1)-4000) > 250 {
		t.Fatalf("%d and %d arrivals, want about 1000 and 4000", n1, len(a)-n1)
	}
}

func TestDrawQueriesByWeight(t *testing.T) {
	ns, err := readNames(strings.NewReader("90\tMoon\n10\tSun\n"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, q := range drawQueries(ns, 10000, rand.New(rand.NewSource(1))) {
		if q == "Moon" {
			n++
		}
	}
	if n < 8800 || n > 9200 {
		t.Fatalf("Moon drawn %d of 10000 times, want about 9000", n)
	}
	if _, err := readNames(strings.NewReader("x\tMoon\n")); err == nil {
		t.Fatal("bad count accepted")
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		code int
		body string
		want string
		ids  int
	}{
		{200, `{"hits":[{"id":1}],"complete":true}`, "complete", 0},
		{200, `{"hits":[{"id":4},{"id":2}],"complete":false}`, "partial", 2},
		{200, `{"hits":[],"complete":true,"stale":true}`, "stale", 0},
		{503, `{"error":"agg: overloaded, query shed","shed":true}`, "shed", 0},
		{503, `{"error":"agg: only 1/3 shards answered"}`, "error", 0},
		{502, `oops`, "error", 0},
	}
	for _, c := range cases {
		if got, ids := classify(c.code, []byte(c.body)); got != c.want || len(ids) != c.ids {
			t.Errorf("%d %s: %s %v, want %s", c.code, c.body, got, ids, c.want)
		}
	}
}

func TestCapacity(t *testing.T) {
	ps := []PhaseStats{
		{Rate: 100, CompleteFrac: 1, Valid: true},
		{Rate: 200, CompleteFrac: 0.991, Valid: true},
		{Rate: 300, CompleteFrac: 0.95, Valid: true},
		{Rate: 400, CompleteFrac: 1, Valid: false}, // generator fell behind: not valid
	}
	if c := capacity(ps, 0.99); c != 200 {
		t.Fatalf("capacity %v, want 200", c)
	}
}

// A partial answer keeps the share of the true top k it contains; the
// truth is the merged shard top k, equal to a single index.
func TestKept(t *testing.T) {
	docs := []search.Doc{
		{ID: 1, Title: "moon", Text: "moon moon"}, {ID: 2, Title: "moon", Text: "moon"},
		{ID: 3, Title: "sun", Text: "moon sun"}, {ID: 4, Title: "earth", Text: "water"},
	}
	tr := truth(search.BuildShards(docs, 2), "moon", 10)
	want := search.Build(docs).Search("moon", 10)
	if len(tr) != 3 || len(want) != 3 {
		t.Fatalf("truth %+v", tr)
	}
	for i := range tr {
		if tr[i].ID != want[i].ID {
			t.Fatalf("truth %+v, want %+v", tr, want)
		}
	}
	if k := kept([]uint64{uint64(tr[0].ID), 99}, tr); k != 1.0/3 {
		t.Fatalf("kept %v", k)
	}
	if k := kept(nil, nil); k != 1 {
		t.Fatalf("no matches: kept %v, want 1", k)
	}
}

// Only partial answers count for the share kept, and a phase without any
// lateness observation is not valid.
func TestPhaseStatsKeptAndValidity(t *testing.T) {
	shards := search.BuildShards([]search.Doc{{ID: 1, Title: "moon", Text: "moon"}, {ID: 2, Title: "moon", Text: "moon moon"}}, 1)
	c := config{Phases: []phase{{time.Second, 2}, {time.Second, 1}}, Deadline: time.Second, MaxLag: 10, K: 10}
	outs := []outcome{{Q: "moon", Kind: "complete"}, {Q: "moon", Kind: "partial", IDs: []uint64{1}}, {At: time.Second, Q: "moon", Kind: "complete"}}
	ps := phaseStats(c, outs, nil, []lagObs{{At: time.Millisecond, Lag: 1}}, shards)
	if ps[0].Kept != 0.5 || ps[1].Kept != -1 {
		t.Fatalf("kept %v and %v, want 0.5 and -1", ps[0].Kept, ps[1].Kept)
	}
	if !ps[0].Valid || ps[1].Valid {
		t.Fatalf("valid %v and %v, want true and false", ps[0].Valid, ps[1].Valid)
	}
}

// A kill that fails, or never runs, fails the experiment.
func TestFailedEventIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"complete":true}`)
	}))
	defer srv.Close()
	try := func(cmd string, at time.Duration) error {
		c := config{URL: srv.URL, Phases: []phase{{200 * time.Millisecond, 50}}, Deadline: time.Second, Events: events{{at, cmd}}}
		_, _, _, err := run(c, []string{"x"}, io.Discard)
		return err
	}
	if try("exit 1", 0) == nil || try("true", time.Minute) == nil {
		t.Error("a failed or skipped event passed")
	}
	if err := try("true", 0); err != nil {
		t.Error(err)
	}
}
