// Command diag measures single-query latency on an idle cluster.
package main

import (
	"context"
	"fmt"
	"sort"
	"time"

	"searchagg/agg"
	"searchagg/cluster"
)

func main() {
	for _, median := range []time.Duration{0, 12 * time.Millisecond} {
		c, _ := cluster.Start(cluster.Options{Shards: 64, Replicas: 3, Docs: 64000, Median: median, Sigma: 0.5, CheckCancel: true, MaxConcurrency: 64})
		a := agg.New(agg.Config{Replicas: c.Replicas, K: 10, DefaultDeadline: 2 * time.Second, MergeReserve: 10 * time.Millisecond,
			InstanceRatio: 0.05, InstanceBurst: 64, ShardRatio: 0.2, ShardBurst: 4, RPCLimit: 8192, MaxFlightsPerKey: 2,
			StaleTTL: time.Minute, StaleBytes: 1 << 20, StallAfter: time.Second, DirectFetchRPCs: 128})
		var xs []float64
		for i := 0; i < 60; i++ {
			t0 := time.Now()
			a.Search(context.Background(), fmt.Sprint("q", i), uint64(i), false)
			xs = append(xs, float64(time.Since(t0))/1e6)
		}
		sort.Float64s(xs)
		fmt.Printf("median=%v  sequential latency ms: p50 %.1f p90 %.1f max %.1f\n", median, xs[30], xs[54], xs[59])
		c.Close()
	}
}
