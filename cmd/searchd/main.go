// Command searchd serves one replica of one shard of a real index (written
// by cmd/indexer) over HTTP, with the same protocol as the simulated shards:
// GET /s?q=...&k=...&rid=..., deadline in X-Deadline, load in X-Inflight and
// X-Queue-Delay, 503 when more than -max-concurrency requests are in.
//
//	searchd -index data/shard-0.idx -shard 0 -replica 1 -addr :8100
package main

import (
	"bufio"
	"flag"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"time"

	"searchagg/search"
	"searchagg/shard"
)

// NewServer wraps an index in a shard server with a real search engine.
func NewServer(ix *search.Index, shardNum, replica, workers int, maxConc int64) *shard.Server {
	return &shard.Server{
		Shard: shardNum, Replica: replica, Workers: workers, MaxConcurrency: maxConc,
		CheckCancel: true, Stats: &shard.Stats{},
		Engine: ix.Engine(),
	}
}

func load(path string) (*search.Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return search.Load(bufio.NewReaderSize(f, 1<<20))
}

func main() {
	path := flag.String("index", "data/shard-0.idx", "index file of this shard")
	addr := flag.String("addr", ":8100", "listen address")
	shardNum := flag.Int("shard", 0, "shard number (reported in replies)")
	replica := flag.Int("replica", 0, "replica number (reported in replies)")
	workers := flag.Int("workers", runtime.GOMAXPROCS(0), "searches run at once; the rest wait in a queue")
	maxConc := flag.Int64("max-concurrency", 64, "requests admitted at once, waiting ones included; more get a 503")
	flag.Parse()
	t0 := time.Now()
	ix, err := load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "searchd:", err)
		os.Exit(1)
	}
	fmt.Printf("shard %d replica %d: %d documents loaded in %v, listening on %s\n",
		*shardNum, *replica, len(ix.Docs), time.Since(t0).Round(time.Millisecond), *addr)
	srv := &http.Server{Addr: *addr, Handler: NewServer(ix, *shardNum, *replica, *workers, *maxConc), ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, "searchd:", err)
		os.Exit(1)
	}
}
