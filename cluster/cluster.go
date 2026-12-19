// Package cluster starts a set of shard replica servers on loopback TCP.
package cluster

import (
	"net"
	"net/http"
	"time"

	"searchagg/rpc"
	"searchagg/shard"
)

type Options struct {
	Shards, Replicas int
	Docs             int // documents 1..Docs, hashed to shards
	Median           time.Duration
	Sigma            float64
	MaxConcurrency   int64
	Workers          int // per replica; 0 = service time independent of load (see shard.Server)
	CheckCancel      bool
	Faults           *shard.Faults
	Seed             uint64
	// Tune lets a caller adjust one replica (e.g. make it slow) before start.
	Tune func(s *shard.Server)
}

type Cluster struct {
	Replicas   [][]*rpc.Replica
	Servers    [][]*shard.Server
	Stats      *shard.Stats
	Tombstones *shard.Tombstones
	Shards     [][]uint64 // documents per shard
	https      []*http.Server
}

func Start(o Options) (*Cluster, error) {
	c := &Cluster{Stats: &shard.Stats{}, Tombstones: &shard.Tombstones{}}
	if o.Faults != nil && o.Faults.Start.IsZero() {
		o.Faults.Start = time.Now()
	}
	c.Shards = make([][]uint64, o.Shards)
	for d := 1; d <= o.Docs; d++ {
		s := shard.ShardOf(uint64(d), o.Shards)
		c.Shards[s] = append(c.Shards[s], uint64(d))
	}
	client := &http.Client{Transport: rpc.NewTransport()}
	for s := 0; s < o.Shards; s++ {
		ix := &shard.Index{Docs: c.Shards[s], Dead: c.Tombstones}
		var reps []*rpc.Replica
		var srvs []*shard.Server
		for r := 0; r < o.Replicas; r++ {
			srv := &shard.Server{
				Shard: s, Replica: r, Index: ix,
				Median: o.Median, Sigma: o.Sigma,
				MaxConcurrency: o.MaxConcurrency, Workers: o.Workers, CheckCancel: o.CheckCancel,
				Faults: o.Faults, Stats: c.Stats,
			}
			if o.Faults != nil && o.Faults.ReloadPeriod > 0 {
				srv.Phase = time.Duration(shard.U(o.Seed, uint64(s), uint64(r), 99) * float64(o.Faults.ReloadPeriod))
			}
			if o.Tune != nil {
				o.Tune(srv)
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				c.Close()
				return nil, err
			}
			hs := &http.Server{Handler: srv, ReadHeaderTimeout: 5 * time.Second}
			go hs.Serve(ln)
			c.https = append(c.https, hs)
			reps = append(reps, &rpc.Replica{Base: "http://" + ln.Addr().String(), Client: client})
			srvs = append(srvs, srv)
		}
		c.Replicas = append(c.Replicas, reps)
		c.Servers = append(c.Servers, srvs)
	}
	return c, nil
}

func (c *Cluster) Close() {
	for _, h := range c.https {
		h.Close()
	}
}

// Reference returns the exact global top-k over live documents of the given
// shards (all shards if nil), for correctness and quality checks.
func (c *Cluster) Reference(qh uint64, k int, shards []int) []shard.Hit {
	if shards == nil {
		for s := range c.Shards {
			shards = append(shards, s)
		}
	}
	var all []uint64
	for _, s := range shards {
		all = append(all, c.Shards[s]...)
	}
	ix := &shard.Index{Docs: all, Dead: c.Tombstones}
	return ix.TopK(qh, k)
}
