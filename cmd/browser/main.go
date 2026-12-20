//go:build js && wasm

// Command browser runs a whole search cluster inside a web page: the same
// index, shard server and aggregator packages as the real cluster, compiled
// to WebAssembly. Requests between the aggregator and the replicas go through
// an in-memory http.RoundTripper instead of sockets, and the page can stop a
// replica (connections are refused) or slow it down. Everything else, such as
// hedging, failover, ejection and partial answers, is the code in this
// repository, unchanged.
//
//	GOOS=js GOARCH=wasm go build -o searchagg.wasm ./cmd/browser
//
// It defines three functions on the page:
//
//	searchaggStart(jsonl, shards, replicas) -> {docs, terms, ms}
//	searchaggSet(shard, replica, "up" | "slow" | "down")
//	searchaggQuery(q) -> Promise of a JSON string (see answer)
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"syscall/js"
	"time"

	"searchagg/agg"
	"searchagg/rpc"
	"searchagg/search"
	"searchagg/shard"
)

const (
	deadline  = 300 * time.Millisecond
	slowBy    = 120 * time.Millisecond // added by the page's "slow" state
	networkRT = 2 * time.Millisecond   // stands in for a round trip between machines
)

// span is one request from the aggregator to a replica, times in ms since
// the query began.
type span struct {
	Shard   int     `json:"shard"`
	Replica int     `json:"replica"`
	Start   float64 `json:"start"`
	End     float64 `json:"end"`
	Result  string  `json:"result"` // ok, refused, cancelled, error
}

type answer struct {
	Hits    []agg.Hit `json:"hits"`
	Ms      float64   `json:"ms"`
	Covered int       `json:"covered"`
	Total   int       `json:"total"`
	Missing []int     `json:"missing"`
	Error   string    `json:"error,omitempty"`
	Spans   []span    `json:"spans"`
}

// cluster is the replicas and the network between them and the aggregator.
type cluster struct {
	mu       sync.Mutex
	shards   int
	replicas map[string]*node // by host name
	began    map[string]time.Time
	spans    map[string][]*span // by request ID
}

type node struct {
	shard, replica int
	server         *shard.Server
	state          string
}

func (c *cluster) RoundTrip(r *http.Request) (*http.Response, error) {
	rid := r.URL.Query().Get("rid")
	c.mu.Lock()
	n := c.replicas[r.URL.Host]
	state := n.state
	began, open := c.began[rid]
	s := &span{Shard: n.shard, Replica: n.replica, Start: ms(time.Since(began)), Result: "ok"}
	if open { // else the query has already been answered
		c.spans[rid] = append(c.spans[rid], s)
	}
	c.mu.Unlock()
	finish := func(result string) {
		c.mu.Lock()
		s.End, s.Result = ms(time.Since(began)), result
		c.mu.Unlock()
	}

	wait := networkRT
	if state == "slow" {
		wait += slowBy
	}
	select {
	case <-time.After(wait):
	case <-r.Context().Done():
		finish("cancelled")
		return nil, r.Context().Err()
	}
	if state == "down" {
		finish("refused")
		return nil, errors.New("connection refused")
	}
	rec := httptest.NewRecorder()
	n.server.ServeHTTP(rec, r)
	if r.Context().Err() != nil {
		finish("cancelled")
		return nil, r.Context().Err()
	}
	if rec.Code != http.StatusOK {
		finish("error")
	} else {
		finish("ok")
	}
	resp := rec.Result()
	resp.Request = r
	return resp, nil
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// start indexes the articles and builds the cluster, with the settings of
// cmd/searchagg.
func start(jsonl []byte, shards, replicas int) (*cluster, *agg.Aggregator, int, int, error) {
	var docs []search.Doc
	sc := bufio.NewScanner(bytes.NewReader(jsonl))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var d search.Doc
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			return nil, nil, 0, 0, err
		}
		docs = append(docs, d)
	}
	if err := sc.Err(); err != nil {
		return nil, nil, 0, 0, err
	}
	c := &cluster{shards: shards, replicas: map[string]*node{}, began: map[string]time.Time{}, spans: map[string][]*span{}}
	client := &http.Client{Transport: c}
	var reps [][]*rpc.Replica
	terms := map[string]bool{}
	for s, ix := range search.BuildShards(docs, shards) {
		for t := range ix.Postings {
			terms[t] = true
		}
		var rs []*rpc.Replica
		for r := 0; r < replicas; r++ {
			host := fmt.Sprintf("s%dr%d", s, r)
			c.replicas[host] = &node{shard: s, replica: r, state: "up", server: &shard.Server{
				Shard: s, Replica: r, Workers: 1, MaxConcurrency: 64, CheckCancel: true,
				Stats: &shard.Stats{}, Engine: ix.Engine()}}
			rs = append(rs, &rpc.Replica{Base: "http://" + host, Client: client})
		}
		reps = append(reps, rs)
	}
	a := agg.New(agg.Config{
		Replicas: reps, K: 10,
		DefaultDeadline: deadline, MergeReserve: 5 * time.Millisecond,
		Hedge: true, HedgeFloor: 5 * time.Millisecond,
		InstanceRatio: 0.05, InstanceBurst: 64, ShardRatio: 0.2, ShardBurst: 4,
		SatLimit: 16, QueueLimit: 48, CensoredTracker: true,
		Partial: true, MaxMissing: 1, RPCLimit: 8192,
		NoOverloadFailover: true, EjectFor: 2 * time.Second,
		Normalize: search.NormalizeQuery,
	})
	return c, a, len(docs), len(terms), nil
}

func query(c *cluster, a *agg.Aggregator, q string) answer {
	rid := a.NewRID()
	key := strconv.FormatUint(rid, 10)
	began := time.Now()
	c.mu.Lock()
	c.began[key] = began
	c.mu.Unlock()
	res, err := a.Search(context.Background(), q, rid, true)
	out := answer{Ms: ms(time.Since(began)), Total: c.shards}
	var ie *agg.IncompleteError
	switch {
	case errors.As(err, &ie):
		out.Covered, out.Error = ie.Covered, "too few shards answered"
	case err != nil:
		out.Error = err.Error()
	default:
		out.Hits, out.Covered, out.Missing = res.Hits, res.Covered, res.Missing
	}
	time.Sleep(time.Millisecond) // let cancelled requests record their end
	c.mu.Lock()
	for _, s := range c.spans[key] {
		v := *s
		if v.End == 0 {
			v.End, v.Result = out.Ms, "cancelled"
		}
		out.Spans = append(out.Spans, v)
	}
	delete(c.spans, key)
	delete(c.began, key)
	c.mu.Unlock()
	return out
}

func main() {
	var c *cluster
	var a *agg.Aggregator
	js.Global().Set("searchaggStart", js.FuncOf(func(_ js.Value, args []js.Value) any {
		b := make([]byte, args[0].Get("length").Int())
		js.CopyBytesToGo(b, args[0])
		t0 := time.Now()
		var docs, terms int
		var err error
		if c, a, docs, terms, err = start(b, args[1].Int(), args[2].Int()); err != nil {
			return map[string]any{"error": err.Error()}
		}
		return map[string]any{"docs": docs, "terms": terms, "ms": ms(time.Since(t0))}
	}))
	js.Global().Set("searchaggSet", js.FuncOf(func(_ js.Value, args []js.Value) any {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.replicas[fmt.Sprintf("s%dr%d", args[0].Int(), args[1].Int())].state = args[2].String()
		return nil
	}))
	js.Global().Set("searchaggQuery", js.FuncOf(func(_ js.Value, args []js.Value) any {
		q := strings.TrimSpace(args[0].String())
		run := js.FuncOf(func(_ js.Value, p []js.Value) any {
			go func() {
				b, _ := json.Marshal(query(c, a, q))
				p[0].Invoke(string(b))
			}()
			return nil
		})
		defer run.Release() // the Promise constructor has called it by then
		return js.Global().Get("Promise").New(run)
	}))
	if f := js.Global().Get("searchaggReady"); f.Type() == js.TypeFunction {
		f.Invoke()
	}
	select {}
}
