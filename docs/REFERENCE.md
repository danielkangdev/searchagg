# Reference

## Running a cluster

As local processes (needs Go 1.24 and bash):

    scripts/local-cluster.sh      # 3 shards x 2 replicas + aggregator
    scripts/kill-demo.sh          # in a second terminal: kill a replica, then its shard

With Docker:

    docker compose up --build     # same cluster; page on http://localhost:8080/
    MODE=compose scripts/kill-demo.sh

Both index the 36-article self-written fixture in `wiki/testdata`, unless
`data/articles.jsonl` exists. To get the real data (one download from
dumps.wikimedia.org, needs Go):

    sh scripts/fetch-wiki.sh      # dump -> data/articles.jsonl, data/queries.tsv

| Address | What it serves |
| --- | --- |
| `/` | the search page |
| `/search?q=...` | JSON: hits, `complete`, `covered` of `total` shards, `stale` |
| `/metrics` | Prometheus text format |

While one replica of a shard is down, answers stay complete: the dead replica
is ejected for 2 s at a time after a failed connection, so it stops taking
primaries. Once the whole shard is down, answers are partial and say which
shard is missing, or come from the cache of earlier complete answers.

## Tests and experiments

    go test -race ./...
    python3 scripts/figures.py    # redraw the README figures from results/

The real load test is `scripts/real-load.sh`, and the simulated experiments are
under "Run" in [EXPERIMENTS.md](EXPERIMENTS.md#run).

## Data and licence

`scripts/fetch-wiki.sh` downloads the latest `simplewiki-*-pages-articles.xml.bz2`
from the official Wikimedia dumps (dumps.wikimedia.org), checks its SHA-1
and records the URL, dump date and checksum in `data/SOURCE.txt`. The text
is by the contributors of Simple English Wikipedia under CC BY-SA 4.0 (and
GFDL). Neither the dump nor any index is committed (`data/` is ignored).
Main-namespace articles are kept, redirects and stubs (under 200 characters
of text) are dropped, and the wikitext is reduced to plain text by a simple
stripper (`wiki/`): good enough for an index, not a renderer.

## Layout

- search/    tokenizer, inverted index, BM25 top-k, snippets, shard builder
             with global statistics, save/load
- wiki/      reads MediaWiki XML dumps, wikitext to plain text, link texts
- cmd/wikiload  dump to articles (JSON lines) and the query proxy
- cmd/indexer   articles to shard-N.idx files
- cmd/searchd   one replica of one shard over HTTP
- cmd/searchagg the aggregator, with /search, /metrics and the search page
- cmd/realload  open-loop load generator for the real cluster
- cmd/evalsearch ranking quality on redirects, and how the title weight was chosen
- scripts/   fetch-wiki.sh, local-cluster.sh, kill-demo.sh, real-load.sh
- hedge/     per-shard state machine: hedge + failover, instance and per-shard
             budgets, CAS-reserved replica slots, server load signal,
             latency-inflation breaker (cluster-wide slowdown only),
             p95 hedge delay with optional censored samples (Kaplan-Meier),
             temporary ejection of unreachable replicas
- coalesce/  generation-safe request coalescing, per-key flight cap,
             byte-bounded LRU stale cache with TTL and version check, RPC limiter
- shard/     shard replica HTTP server: a real search engine, or simulated
             scoring with a log-normal service time and deterministic faults
             (reload slowdowns, hangs, errors, outages); deadline header,
             cancellation checks, concurrency limit, optional bounded worker
             queue that reports queueing delay
- admit/     admission control: limit on fan-outs in flight, driven by the
             queueing delay the shards report
- rpc/       HTTP client for one replica (deadline header, load signal)
- agg/       aggregator: fan-out, top-K merge, partial results, coalescing
             with failure isolation (stale, else one coalesced retry),
             stale fallback, global RPC limit, /search and /metrics
- metrics/   counters, gauges, histograms in Prometheus text format
- cluster/   starts N simulated shards x R replicas on loopback
- cmd/bench  simulated experiments; writes results/<tag>-seed<N>.json
- cmd/diag   idle single-query latency check (simulated)
- sim/       discrete simulations (budget ratios, partial-result quality)
- results/   the simulated runs and their console logs; results/real/ the
             real load test
