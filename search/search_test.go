package search

import (
	"bytes"
	"context"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"testing"

	"searchagg/wiki"
)

func fixture(t *testing.T) []Doc {
	t.Helper()
	f, err := os.Open("../wiki/testdata/fixture.xml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var docs []Doc
	wiki.Read(f, func(a wiki.Article) error { docs = append(docs, Doc{a.ID, a.Title, a.Text}); return nil })
	return docs
}

// random builds n documents from a Zipf-distributed vocabulary, so that
// terms have very different frequencies and lengths vary.
func random(seed int64, n int) []Doc {
	rng := rand.New(rand.NewSource(seed))
	z := rand.NewZipf(rng, 1.1, 1, 499)
	var docs []Doc
	for i := 0; i < n; i++ {
		var w []string
		for j := 0; j < 5+rng.Intn(80); j++ {
			w = append(w, "w"+string(rune('a'+z.Uint64()%26))+string(rune('a'+z.Uint64()/26)))
		}
		docs = append(docs, Doc{ID: 1000 + i*7, Title: w[0], Text: strings.Join(w[1:], " ")})
	}
	return docs
}

// bruteForce scores every document directly from its text, with no index.
func bruteForce(docs []Doc, q string, k int) []Hit {
	total := 0
	var tfs []map[string]int
	var lens []int
	for _, d := range docs {
		ts := Tokenize(d.Title + " " + d.Text)
		tf := map[string]int{}
		for _, t := range ts {
			tf[t]++
		}
		tfs = append(tfs, tf)
		lens = append(lens, len(ts))
		total += len(ts)
	}
	avg := float64(total) / float64(len(docs))
	var hits []Hit
	for i, d := range docs {
		s, match := 0.0, false
		for _, t := range QueryTerms(q) {
			df := 0
			for _, tf := range tfs {
				if tf[t] > 0 {
					df++
				}
			}
			if tfs[i][t] > 0 {
				match = true
				s += TermScore(IDF(len(docs), df), tfs[i][t], lens[i], avg)
			}
		}
		if match {
			hits = append(hits, Hit{ID: d.ID, Score: s, Title: d.Title})
		}
	}
	sort.Slice(hits, func(a, b int) bool {
		if hits[a].Score != hits[b].Score {
			return hits[a].Score > hits[b].Score
		}
		return hits[a].ID < hits[b].ID
	})
	if len(hits) > k {
		hits = hits[:k]
	}
	return hits
}

func same(t *testing.T, what string, got, want []Hit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d hits, want %d", what, len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID || math.Abs(got[i].Score-want[i].Score) > 1e-9 {
			t.Fatalf("%s: hit %d is %d (%.6f), want %d (%.6f)", what, i, got[i].ID, got[i].Score, want[i].ID, want[i].Score)
		}
	}
}

func queries(docs []Doc, rng *rand.Rand, n int) []string {
	var qs []string
	for i := 0; i < n; i++ {
		var w []string
		for j := 0; j < 1+rng.Intn(3); j++ {
			ts := Tokenize(docs[rng.Intn(len(docs))].Text)
			if len(ts) > 0 {
				w = append(w, ts[rng.Intn(len(ts))])
			}
		}
		qs = append(qs, strings.Join(w, " "))
	}
	return qs
}

func TestMatchesBruteForce(t *testing.T) {
	for name, docs := range map[string][]Doc{"fixture": fixture(t), "random": random(1, 400)} {
		ix := Build(docs)
		rng := rand.New(rand.NewSource(2))
		for _, q := range append(queries(docs, rng, 200), "moon earth", "BM25 search engine", "nothingmatches") {
			for _, k := range []int{1, 10, 1000} {
				same(t, name+" "+q, ix.Search(q, k), bruteForce(docs, q, k))
			}
		}
	}
}

// The merged top-k of the shards equals the top-k of a single index.
func TestShardedEqualsSingle(t *testing.T) {
	docs := random(3, 600)
	single := Build(docs)
	rng := rand.New(rand.NewSource(4))
	for _, n := range []int{2, 3, 7} {
		shards := BuildShards(docs, n)
		count := 0
		for _, ix := range shards {
			count += len(ix.Docs)
		}
		if count != len(docs) {
			t.Fatalf("%d shards hold %d documents, want %d", n, count, len(docs))
		}
		for _, q := range queries(docs, rng, 100) {
			same(t, q, merged(shards, q, 10), single.Search(q, 10))
		}
	}
}

// merged is what the aggregator does: each shard's top k, merged by score,
// ties to the smaller ID.
func merged(shards []*Index, q string, k int) []Hit {
	var m []Hit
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

// Edge cases, single index and every shard count against the brute-force
// scorer: exact ties (duplicate documents score the same and must come out
// by ID), repeated and absent query terms, and fewer matches than k.
func TestEdgeCases(t *testing.T) {
	docs := []Doc{
		{ID: 50, Title: "pie", Text: "red apple pie"},
		{ID: 10, Title: "pie", Text: "red apple pie"}, // duplicate of 50: an exact tie
		{ID: 30, Title: "pie", Text: "red apple pie"},
		{ID: 20, Title: "d", Text: "green apple tart with apple sauce"},
		{ID: 40, Title: "e", Text: "blue whale song"},
		{ID: 60, Title: "f", Text: "red red red sky"},
	}
	docs = append(docs, random(9, 60)...)
	for _, q := range []string{
		"apple", "red apple", "apple apple apple", "Apple, RED!",
		"zzzz apple", "zzzz", "the", "", "whale", "red pie tart sauce sky",
	} {
		for _, k := range []int{1, 2, 3, 10} {
			want := bruteForce(docs, q, k)
			same(t, q, Build(docs).Search(q, k), want)
			for _, n := range []int{1, 2, 3, 7} {
				same(t, q, merged(BuildShards(docs, n), q, k), want)
			}
		}
	}
	h := Build(docs).Search("red apple pie", 3)
	if len(h) != 3 || h[0].ID != 10 || h[1].ID != 30 || h[2].ID != 50 {
		t.Fatalf("tie not broken by ID: %+v", h)
	}
}

// A cancelled search stops early with the context's error.
func TestSearchContextCancelled(t *testing.T) {
	ix := Build(random(1, 2000))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var terms []string // the most frequent terms: well over checkEvery postings
	for t := range ix.Postings {
		terms = append(terms, t)
	}
	sort.Slice(terms, func(a, b int) bool { return len(ix.Postings[terms[a]]) > len(ix.Postings[terms[b]]) })
	q := strings.Join(terms[:5], " ")
	if _, err := ix.SearchContext(ctx, q, 10); err != context.Canceled {
		t.Fatalf("err %v, want context.Canceled", err)
	}
	if h, err := ix.SearchContext(context.Background(), q, 10); err != nil || len(h) != 10 {
		t.Fatalf("%d hits, %v", len(h), err)
	}
}

func TestRanking(t *testing.T) {
	ix := Build(fixture(t))
	for q, want := range map[string]string{
		"inverted index posting list": "Inverted index",
		"iron oxide surface":          "Mars",
		"orbit 384,000 kilometres":    "Moon",
		"caffeine espresso":           "Coffee",
		"hedged requests":             "Tail latency",
	} {
		hits := ix.Search(q, 3)
		if len(hits) == 0 || hits[0].Title != want {
			t.Errorf("%q: top hit %v, want %q", q, hits, want)
		}
	}
}

func TestSnippetShowsQueryTerm(t *testing.T) {
	ix := Build(fixture(t))
	h := ix.Search("olympus", 1)
	if len(h) != 1 || !strings.Contains(h[0].Snippet, "Olympus Mons") {
		t.Fatalf("got %+v", h)
	}
}

func TestSaveLoad(t *testing.T) {
	docs := random(5, 200)
	ix := BuildShards(docs, 3)[1]
	var b bytes.Buffer
	if err := ix.Save(&b); err != nil {
		t.Fatal(err)
	}
	got, err := Load(&b)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range queries(docs, rand.New(rand.NewSource(6)), 50) {
		same(t, q, got.Search(q, 10), ix.Search(q, 10))
	}
}

func TestTokenize(t *testing.T) {
	got := strings.Join(Tokenize("The Moon's orbit: 27 days, and São Paulo!"), "|")
	if got != "moon|s|orbit|27|days|são|paulo" {
		t.Fatalf("got %q", got)
	}
}
