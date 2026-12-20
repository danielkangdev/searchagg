// Package search is a small inverted index with BM25 ranking.
//
// A document is indexed as its title followed by its text. The tokenizer
// lowercases, splits on anything that is not a letter or digit, and drops a
// short list of English stop words; there is no stemming. Each term maps to
// a posting list of (document, term frequency), in document order.
//
// Scores use collection statistics (number of documents, average length,
// document frequency per term). A document's score is the BM25 score of its
// title and text together plus TitleWeight times the BM25 score of its title
// alone, so that the article named by a query ranks above articles that
// mention it. An index built for one shard of a larger
// collection carries the statistics of the whole collection, so a document
// gets the same score on its shard as in a single index of everything, and
// the merged top-k of all shards equals the top-k of that single index.
package search

import (
	"container/heap"
	"context"
	"encoding/gob"
	"io"
	"math"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"searchagg/shard"
)

// BM25 parameters (the usual defaults).
const (
	K1 = 1.2
	B  = 0.75
)

// TitleWeight is the weight of the title's own BM25 score. It was chosen with
// cmd/evalsearch on one half of Simple English Wikipedia's redirects.
var TitleWeight = 1.0

// SnippetSource is how much of a document's text is kept for snippets.
const SnippetSource = 2000

var stop = map[string]bool{}

func init() {
	for _, w := range strings.Fields("a an and are as at be by for from has have in is it its of on or that the this to was were which with") {
		stop[w] = true
	}
}

// Tokenize returns the index terms of s, in order.
func Tokenize(s string) []string {
	var out []string
	for _, f := range strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}) {
		if !stop[f] {
			out = append(out, f)
		}
	}
	return out
}

type Doc struct {
	ID    int    `json:"id"`
	Title string `json:"title"`
	Text  string `json:"text"`
}

type Posting struct {
	Doc     int32  // position in Index.Docs
	TF      uint16 // occurrences of the term in title + text, at most 65535
	TitleTF uint16 // occurrences in the title
}

type DocInfo struct {
	ID    int
	Title string
	Len   int    // terms in title + text
	TLen  int    // terms in title
	Text  string // the first SnippetSource bytes or a little less, for snippets
}

// Stats are collection statistics. DF holds every term of this index's
// vocabulary; terms it lacks match nothing here, so their DF is not needed.
type Stats struct {
	N       int
	AvgLen  float64
	AvgTLen float64 // average title length
	DF      map[string]int
}

type Index struct {
	Docs     []DocInfo
	Postings map[string][]Posting
	Stats    Stats
}

type Hit struct {
	ID      int     `json:"id"`
	Score   float64 `json:"s"`
	Title   string  `json:"title"`
	Snippet string  `json:"snippet"`
}

func terms(d Doc) []string { return Tokenize(d.Title + " " + d.Text) }

// build indexes docs; stats are filled by the caller.
func build(docs []Doc) *Index {
	ix := &Index{Postings: map[string][]Posting{}}
	for i, d := range docs {
		ts := terms(d)
		title := Tokenize(d.Title)
		tf, ttf := map[string]int{}, map[string]int{}
		for _, t := range ts {
			tf[t]++
		}
		for _, t := range title {
			ttf[t]++
		}
		for t, n := range tf {
			ix.Postings[t] = append(ix.Postings[t], Posting{int32(i), uint16(min(n, math.MaxUint16)), uint16(min(ttf[t], math.MaxUint16))})
		}
		text := d.Text
		if len(text) > SnippetSource {
			cut := SnippetSource
			for cut > 0 && !utf8.RuneStart(text[cut]) {
				cut-- // do not split a character
			}
			text = text[:cut]
		}
		ix.Docs = append(ix.Docs, DocInfo{d.ID, d.Title, len(ts), len(title), text})
	}
	return ix
}

// Build indexes docs as one collection.
func Build(docs []Doc) *Index { return BuildShards(docs, 1)[0] }

// ShardOf assigns a document to one of n shards by a hash of its id.
func ShardOf(id, n int) int { return int(shard.Mix(uint64(id)) % uint64(n)) }

// BuildShards splits docs into n shards and indexes each one with the
// statistics of the whole collection.
func BuildShards(docs []Doc, n int) []*Index {
	parts := make([][]Doc, n)
	for _, d := range docs {
		s := ShardOf(d.ID, n)
		parts[s] = append(parts[s], d)
	}
	out := make([]*Index, n)
	df := map[string]int{}
	total, totalTitle := 0, 0
	for s := range parts {
		out[s] = build(parts[s])
		for t, ps := range out[s].Postings {
			df[t] += len(ps)
		}
		for _, d := range out[s].Docs {
			total += d.Len
			totalTitle += d.TLen
		}
	}
	avg, avgTitle := 0.0, 0.0
	if len(docs) > 0 {
		avg = float64(total) / float64(len(docs))
		avgTitle = float64(totalTitle) / float64(len(docs))
	}
	for _, ix := range out {
		ix.Stats = Stats{N: len(docs), AvgLen: avg, AvgTLen: avgTitle, DF: make(map[string]int, len(ix.Postings))}
		for t := range ix.Postings {
			ix.Stats.DF[t] = df[t]
		}
	}
	return out
}

// IDF is the BM25 inverse document frequency (never negative).
func IDF(n, df int) float64 {
	return math.Log(1 + (float64(n)-float64(df)+0.5)/(float64(df)+0.5))
}

// TermScore is one term's BM25 contribution.
func TermScore(idf float64, tf, docLen int, avgLen float64) float64 {
	f := float64(tf)
	return idf * f * (K1 + 1) / (f + K1*(1-B+B*float64(docLen)/avgLen))
}

// NormalizeQuery rewrites a query to the terms that are searched, so that
// "The Moon!" and "moon" are the same query.
func NormalizeQuery(q string) string { return strings.Join(QueryTerms(q), " ") }

// QueryTerms are the distinct terms of a query, in order of first use.
func QueryTerms(q string) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range Tokenize(q) {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

// Search returns the k best documents for q. Ties go to the smaller id, so
// the order is the same on every shard and in a single index.
func (ix *Index) Search(q string, k int) []Hit {
	hits, _ := ix.SearchContext(context.Background(), q, k)
	return hits
}

// checkEvery is how many postings (or candidates) are handled between checks
// for cancellation, so a query whose caller has gone (a hedge that lost, an
// expired deadline) stops using the CPU.
const checkEvery = 1024

// SearchContext is Search that gives up with ctx.Err() once ctx is done.
func (ix *Index) SearchContext(ctx context.Context, q string, k int) ([]Hit, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	qt := QueryTerms(q)
	acc := map[int32]float64{}
	n := 0
	for _, t := range qt {
		ps := ix.Postings[t]
		if len(ps) == 0 {
			continue
		}
		idf := IDF(ix.Stats.N, ix.Stats.DF[t])
		for _, p := range ps {
			if n++; n%checkEvery == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			d := &ix.Docs[p.Doc]
			s := TermScore(idf, int(p.TF), d.Len, ix.Stats.AvgLen)
			if p.TitleTF > 0 {
				s += TitleWeight * TermScore(idf, int(p.TitleTF), d.TLen, ix.Stats.AvgTLen)
			}
			acc[p.Doc] += s
		}
	}
	h := &topK{ix: ix}
	for d, s := range acc {
		if n++; n%checkEvery == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		c := cand{d, s}
		if h.Len() < k {
			heap.Push(h, c)
		} else if k > 0 && h.better(c, h.c[0]) {
			h.c[0] = c
			heap.Fix(h, 0)
		}
	}
	sort.Slice(h.c, func(i, j int) bool { return h.better(h.c[i], h.c[j]) })
	hits := make([]Hit, len(h.c))
	for i, c := range h.c {
		d := ix.Docs[c.doc]
		hits[i] = Hit{ID: d.ID, Score: c.score, Title: d.Title, Snippet: Snippet(d.Text, qt)}
	}
	return hits, nil
}

type cand struct {
	doc   int32
	score float64
}

// topK is a min-heap of the k best candidates: the worst one is on top.
type topK struct {
	ix *Index
	c  []cand
}

func (h *topK) better(a, b cand) bool {
	if a.score != b.score {
		return a.score > b.score
	}
	return h.ix.Docs[a.doc].ID < h.ix.Docs[b.doc].ID
}
func (h *topK) Len() int           { return len(h.c) }
func (h *topK) Less(i, j int) bool { return h.better(h.c[j], h.c[i]) }
func (h *topK) Swap(i, j int)      { h.c[i], h.c[j] = h.c[j], h.c[i] }
func (h *topK) Push(x any)         { h.c = append(h.c, x.(cand)) }
func (h *topK) Pop() any           { x := h.c[len(h.c)-1]; h.c = h.c[:len(h.c)-1]; return x }

// Snippet returns about 30 words of text around the first query term, or
// the start of the text if none occurs in it.
func Snippet(text string, qt []string) string {
	words := strings.Fields(text)
	want := map[string]bool{}
	for _, t := range qt {
		want[t] = true
	}
	at := 0
	for i, w := range words {
		ts := Tokenize(w)
		if len(ts) > 0 && want[ts[0]] {
			at = i
			break
		}
	}
	from := max(at-8, 0)
	to := min(from+30, len(words))
	s := strings.Join(words[from:to], " ")
	if from > 0 {
		s = "... " + s
	}
	if to < len(words) {
		s += " ..."
	}
	return s
}

// Save writes the index with encoding/gob.
func (ix *Index) Save(w io.Writer) error { return gob.NewEncoder(w).Encode(ix) }

// Load reads an index written by Save.
func Load(r io.Reader) (*Index, error) {
	var ix Index
	if err := gob.NewDecoder(r).Decode(&ix); err != nil {
		return nil, err
	}
	return &ix, nil
}

// Engine adapts the index to shard.Server.Engine.
func (ix *Index) Engine() func(ctx context.Context, q string, k int) ([]shard.Hit, error) {
	return func(ctx context.Context, q string, k int) ([]shard.Hit, error) {
		hits, err := ix.SearchContext(ctx, q, k)
		if err != nil {
			return nil, err
		}
		out := make([]shard.Hit, len(hits))
		for i, h := range hits {
			out[i] = shard.Hit{ID: uint64(h.ID), Score: h.Score, Title: h.Title, Snippet: h.Snippet}
		}
		return out, nil
	}
}
