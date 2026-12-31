package main

import (
	"context"
	"math"
	"math/rand"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"searchagg/search"
	"searchagg/shard"
	"searchagg/wiki"
)

func fixtureDocs(t *testing.T) []search.Doc {
	f, err := os.Open("../../wiki/testdata/fixture.xml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var docs []search.Doc
	wiki.Read(f, func(a wiki.Article) error {
		docs = append(docs, search.Doc{ID: a.ID, Title: a.Title, Text: a.Text})
		return nil
	})
	return docs
}

// replicaStats holds each test cluster's replica stats, shard-major.
var replicaStats = map[*testing.T][]*shard.Stats{}

// startCluster serves each shard of docs from two replicas over HTTP.
func startCluster(t *testing.T, docs []search.Doc, shards int) ([][]string, []*httptest.Server) {
	var addrs [][]string
	var all []*httptest.Server
	for s, ix := range search.BuildShards(docs, shards) {
		var reps []string
		for r := 0; r < 2; r++ {
			st := &shard.Stats{}
			replicaStats[t] = append(replicaStats[t], st)
			srv := httptest.NewServer(&shard.Server{Shard: s, Replica: r, Workers: 2, MaxConcurrency: 64,
				CheckCancel: true, Stats: st, Engine: ix.Engine()})
			t.Cleanup(srv.Close)
			reps = append(reps, srv.URL)
			all = append(all, srv)
		}
		addrs = append(addrs, reps)
	}
	return addrs, all
}

func opts() options {
	return options{Deadline: 2 * time.Second, K: 10, Hedge: true, Coalesce: true, HedgeFloor: 5 * time.Millisecond, Budget: 0.05, MaxMissing: 1, QueueLimit: 48}
}

// Through the real aggregator and HTTP shards, the answer equals a single
// index of all documents: same documents, order and scores.
func TestAggregatorEqualsSingleIndex(t *testing.T) {
	docs := fixtureDocs(t)
	single := search.Build(docs)
	addrs, _ := startCluster(t, docs, 3)
	a := newAggregator(addrs, opts())
	rng := rand.New(rand.NewSource(1))
	qs := []string{"moon earth orbit", "search engine index", "programming language", "coffee", "zzzz"}
	for i := 0; i < 30; i++ {
		d := docs[rng.Intn(len(docs))]
		ts := search.Tokenize(d.Text)
		qs = append(qs, ts[rng.Intn(len(ts))]+" "+ts[rng.Intn(len(ts))])
	}
	for i, q := range qs {
		r, err := a.Search(context.Background(), q, uint64(i), true)
		if err != nil {
			t.Fatalf("%q: %v", q, err)
		}
		want := single.Search(q, 10)
		if !r.Complete || len(r.Hits) != len(want) {
			t.Fatalf("%q: complete %v, %d hits, want %d", q, r.Complete, len(r.Hits), len(want))
		}
		for j := range want {
			if int(r.Hits[j].ID) != want[j].ID || math.Abs(r.Hits[j].Score-want[j].Score) > 1e-9 || r.Hits[j].Title != want[j].Title {
				t.Fatalf("%q hit %d: got %d %q, want %d %q", q, j, r.Hits[j].ID, r.Hits[j].Title, want[j].ID, want[j].Title)
			}
		}
	}
}

// With every replica of one shard down, the answer is partial: the other
// shards' hits, and the missing shard named.
func TestShardDownGivesPartialAnswer(t *testing.T) {
	docs := fixtureDocs(t)
	addrs, srvs := startCluster(t, docs, 3)
	srvs[0].Close() // shard 0, both replicas
	srvs[1].Close()
	a := newAggregator(addrs, opts())
	r, err := a.Search(context.Background(), "planet", 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if r.Complete || r.Covered != 2 || len(r.Missing) != 1 || r.Missing[0] != 0 {
		t.Fatalf("got complete %v covered %d missing %v", r.Complete, r.Covered, r.Missing)
	}
	for _, h := range r.Hits {
		if search.ShardOf(int(h.ID), 3) == 0 {
			t.Fatalf("hit %d from the dead shard", h.ID)
		}
	}
}

// One dead replica per shard: every answer is still complete (failover).
func TestReplicaDownStillComplete(t *testing.T) {
	docs := fixtureDocs(t)
	addrs, srvs := startCluster(t, docs, 3)
	srvs[0].Close()
	srvs[3].Close()
	srvs[5].Close()
	a := newAggregator(addrs, opts())
	for i := 0; i < 20; i++ {
		r, err := a.Search(context.Background(), "water sun", uint64(i), true)
		if err != nil || !r.Complete {
			t.Fatalf("query %d: %+v %v", i, r, err)
		}
	}
}

// Turning hedging off leaves failover on.
func TestFailoverWithoutHedging(t *testing.T) {
	addrs, srvs := startCluster(t, fixtureDocs(t), 1)
	srvs[0].Close()
	o := opts()
	o.Hedge = false
	a := newAggregator(addrs, o)
	for i := 0; i < 10; i++ {
		if r, err := a.Search(context.Background(), "water sun", uint64(i), true); err != nil || !r.Complete {
			t.Fatalf("query %d: %+v %v", i, r, err)
		}
	}
}

func TestParseShards(t *testing.T) {
	got, err := parseShards("a:1,b:1; c:2")
	if err != nil || len(got) != 2 || strings.Join(got[0], " ") != "http://a:1 http://b:1" || got[1][0] != "http://c:2" {
		t.Fatalf("%v %v", got, err)
	}
	if _, err := parseShards("a:1;;b"); err == nil {
		t.Fatal("empty shard accepted")
	}
}

// The search page shows titles, escaped snippets and how many shards answered.
func TestSearchPage(t *testing.T) {
	addrs, _ := startCluster(t, fixtureDocs(t), 3)
	h := page(newAggregator(addrs, opts()))
	get := func(url string) (int, string) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", url, nil))
		return rec.Code, rec.Body.String()
	}
	code, body := get("/?q=inverted+index")
	if code != 200 || !strings.Contains(body, "<h2>Inverted index</h2>") || !strings.Contains(body, "3 of 3 shards answered") {
		t.Fatalf("code %d, body:\n%s", code, body)
	}
	if _, body = get("/?q=%3Cscript%3E"); strings.Contains(body, "<script>") {
		t.Fatal("query not escaped")
	}
	if code, _ = get("/nothing"); code != 404 {
		t.Fatalf("unknown path: %d", code)
	}
}

// With both copies of a shard gone the page still shows results, marks the
// shard as gone and says which one is missing.
func TestSearchPageNamesTheMissingShard(t *testing.T) {
	addrs, srvs := startCluster(t, fixtureDocs(t), 3)
	srvs[2].Close() // shard 1, both replicas
	srvs[3].Close()
	rec := httptest.NewRecorder()
	page(newAggregator(addrs, opts())).ServeHTTP(rec, httptest.NewRequest("GET", "/?q=computer", nil))
	body := rec.Body.String()
	for _, want := range []string{"2 of 3 shards answered", `<i></i><i class="gone"></i><i></i>`, "shard 1 did not answer", `<div class="hit">`} {
		if !strings.Contains(body, want) {
			t.Fatalf("no %q in:\n%s", want, body)
		}
	}
}

func TestMissingNames(t *testing.T) {
	for want, missing := range map[string][]int{"shard 1": {1}, "shards 1 and 3": {1, 3}, "shards 0, 1 and 3": {0, 1, 3}} {
		if got := (pageData{Missing: missing}).MissingNames(); got != want {
			t.Errorf("%v: %q, want %q", missing, got, want)
		}
	}
}

// Queries that come without a request ID are spread over the replicas, and
// queries that differ only in case, punctuation, repeats and stop words are
// one query (one coalescing and cache key).
func TestNoRIDSpreadsAndQueriesAreNormalized(t *testing.T) {
	addrs, _ := startCluster(t, fixtureDocs(t), 1)
	a := newAggregator(addrs, opts())
	for i := 0; i < 40; i++ {
		rec := httptest.NewRecorder()
		a.ServeHTTP(rec, httptest.NewRequest("GET", "/search?q=moon+"+strconv.Itoa(i), nil))
		if rec.Code != 200 {
			t.Fatalf("%d: %s", rec.Code, rec.Body)
		}
	}
	st := replicaStats[t]
	if r0, r1 := st[0].Requests.Load(), st[1].Requests.Load(); r0 < 5 || r1 < 5 {
		t.Fatalf("replica requests %d and %d: not spread", r0, r1)
	}
	r1, err1 := a.Search(context.Background(), "The Moon!", 1, true)
	r2, err2 := a.Search(context.Background(), "moon", 2, true)
	if err1 != nil || err2 != nil || len(r1.Hits) == 0 || !reflect.DeepEqual(r1.Hits, r2.Hits) {
		t.Fatalf("normalized queries differ: %v %v\n%+v\n%+v", err1, err2, r1, r2)
	}
	if got := search.NormalizeQuery("The  MOON, the moon!"); got != "moon" {
		t.Fatalf("NormalizeQuery: %q", got)
	}
}
