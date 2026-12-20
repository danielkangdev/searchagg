// Command searchagg is the aggregator in front of real shard replicas
// (cmd/searchd): it fans each query out to every shard, hedges slow
// replicas, merges the global top-k, returns partial results when allowed,
// and sheds queries under overload (package agg). It serves the JSON API at
// /search and metrics at /metrics.
//
//	searchagg -addr :8080 -shards "s0r0:8100,s0r1:8100;s1r0:8100,s1r1:8100"
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"searchagg/admit"
	"searchagg/agg"
	"searchagg/rpc"
	"searchagg/search"
)

type options struct {
	Deadline   time.Duration
	K          int
	Hedge      bool
	Coalesce   bool
	HedgeFloor time.Duration
	Budget     float64
	MaxMissing int
	Admit      bool
	AdmitCfg   admit.Config
	QueueLimit int64
}

// parseShards reads "a,b;c,d": shards separated by ";", replicas by ",".
func parseShards(v string) ([][]string, error) {
	var out [][]string
	for _, s := range strings.Split(v, ";") {
		var reps []string
		for _, r := range strings.Split(s, ",") {
			if r = strings.TrimSpace(r); r != "" {
				if !strings.Contains(r, "://") {
					r = "http://" + r
				}
				reps = append(reps, r)
			}
		}
		if len(reps) == 0 {
			return nil, fmt.Errorf("shard %d has no replicas in %q", len(out), v)
		}
		out = append(out, reps)
	}
	return out, nil
}

// newAggregator builds the aggregator with the settings the simulated
// experiments use ("combined" plus optional admission control).
func newAggregator(addrs [][]string, o options) *agg.Aggregator {
	client := &http.Client{Transport: rpc.NewTransport()}
	var reps [][]*rpc.Replica
	for _, s := range addrs {
		var rs []*rpc.Replica
		for _, a := range s {
			rs = append(rs, &rpc.Replica{Base: a, Client: client})
		}
		reps = append(reps, rs)
	}
	var adm *admit.Config
	if o.Admit {
		c := o.AdmitCfg
		adm = &c
	}
	return agg.New(agg.Config{
		Replicas: reps, K: o.K,
		DefaultDeadline: o.Deadline, MergeReserve: 5 * time.Millisecond,
		Hedge: o.Hedge, FailoverWithoutHedge: true, HedgeFloor: o.HedgeFloor,
		InstanceRatio: o.Budget, InstanceBurst: 64, ShardRatio: 0.2, ShardBurst: 4,
		SatLimit: 16, QueueLimit: o.QueueLimit, Breaker: true, CensoredTracker: true,
		Partial: o.MaxMissing > 0, MaxMissing: o.MaxMissing,
		Coalesce: o.Coalesce, StallAfter: o.Deadline / 2, MaxFlightsPerKey: 2,
		StaleTTL: 5 * time.Minute, StaleBytes: 32 << 20, DirectFetchRPCs: 128,
		MinRetryBudget: o.Deadline / 4, RPCLimit: 8192,
		Admission: adm, NoOverloadFailover: true, EjectFor: 2 * time.Second,
		Normalize: search.NormalizeQuery,
	})
}

func main() {
	var o options
	addr := flag.String("addr", ":8080", "listen address")
	shards := flag.String("shards", "", `replica addresses: "s0r0,s0r1;s1r0,s1r1" (";" between shards)`)
	flag.DurationVar(&o.Deadline, "deadline", 300*time.Millisecond, "end-to-end deadline of a query")
	flag.IntVar(&o.K, "k", 10, "results per query")
	flag.BoolVar(&o.Hedge, "hedge", true, "hedge slow replicas (failover after an error stays on)")
	flag.BoolVar(&o.Coalesce, "coalesce", true, "share one fan-out between identical queries in flight, and fall back to a stale cache")
	flag.DurationVar(&o.HedgeFloor, "hedge-floor", 5*time.Millisecond, "no hedge before this time")
	flag.Float64Var(&o.Budget, "budget", 0.05, "hedge budget (extra/primary)")
	flag.IntVar(&o.MaxMissing, "max-missing", 1, "shards a partial answer may lack (0 = only complete answers)")
	flag.BoolVar(&o.Admit, "admit", true, "admission control")
	flag.DurationVar(&o.AdmitCfg.Target, "admit-target", 10*time.Millisecond, "admission: queueing delay target")
	flag.DurationVar(&o.AdmitCfg.Window, "admit-window", 500*time.Millisecond, "admission: update window")
	flag.Float64Var(&o.AdmitCfg.Initial, "admit-initial", 64, "admission: initial limit on queries in flight")
	flag.Float64Var(&o.AdmitCfg.Max, "admit-max", 1024, "admission: largest limit")
	flag.Float64Var(&o.AdmitCfg.Increase, "admit-increase", 2, "admission: limit added per window below target")
	flag.Float64Var(&o.AdmitCfg.Beta, "admit-beta", 0.5, "admission: cut per unit of relative excess delay")
	flag.Float64Var(&o.AdmitCfg.Quantile, "admit-quantile", 0.5, "admission: quantile over replicas of their window delays (1 = the largest)")
	flag.Int64Var(&o.QueueLimit, "queue-limit", 48, "no hedge to a replica reporting this many requests in flight")
	flag.Parse()
	addrs, err := parseShards(*shards)
	if err != nil || *shards == "" {
		fmt.Fprintln(os.Stderr, "searchagg: -shards:", err)
		os.Exit(2)
	}
	a := newAggregator(addrs, o)
	mux := http.NewServeMux()
	mux.Handle("/search", a)
	mux.Handle("/metrics", a)
	mux.Handle("/", page(a))
	fmt.Printf("aggregator on %s: %d shards, deadline %v, admission %v\n", *addr, len(addrs), o.Deadline, o.Admit)
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, "searchagg:", err)
		os.Exit(1)
	}
}
