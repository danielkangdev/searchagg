# Walkthrough

How a query travels through the real search engine, which file does what,
and the trade-offs behind each step. (The simulated experiments use the
same aggregator with simulated shards; see the README.)

## Before any query: building the index

1. `scripts/fetch-wiki.sh` downloads the Simple English Wikipedia dump and
   checks its SHA-1.
2. `cmd/wikiload` streams the XML (`wiki/wiki.go`, `encoding/xml`), keeps
   main-namespace articles that are not redirects, and strips the wikitext
   to plain text. It writes one JSON line per article, plus
   `data/queries.tsv`: titles, redirect titles and link texts with their
   counts, from which the load test draws queries.
3. `cmd/indexer` assigns each article to a shard by a hash of its ID
   (`search.ShardOf`) and builds one index per shard
   (`search.BuildShards`), saved with `encoding/gob`.

An index (`search/search.go`) is a map from term to postings (document,
term frequency), plus per document its title, length and the first 2000
bytes of text for snippets. Terms come from `search.Tokenize`: lowercase
runs of letters and digits, minus a short stop-word list.

**Title score.** A document's score is the BM25 score of title and text
together plus a weight times the BM25 score of the title alone. Without it,
"albert einstein" ranked short articles that mention him above his own, long
one. The weight was chosen with `cmd/evalsearch` on half of the dump's
redirects (names with a known right article) and is reported on the other.

**Global statistics.** BM25 needs the number of documents, the average
document length and each term's document frequency. If every shard used
its own, the same document would score differently depending on its
shard, and the merged top 10 would differ from a single index. The indexer
therefore stores the statistics of the whole collection in every shard.
`search_test.go` checks that merged shard answers equal a single index and
a brute-force scorer, for 1, 2, 3 and 7 shards, ties included.
*Trade-off:* this is simple because the collection is static. Adding
documents would mean re-indexing, or exchanging statistics at query time.

## A query, step by step

**1. Aggregator front door** (`cmd/searchagg/main.go`, `page.go`,
`agg/agg.go: ServeHTTP, Search`). The search page and `/search` both call
`Aggregator.Search`. The query is normalized to its searched terms
(`search.NormalizeQuery`), so "The Moon!" and "moon" are one query. A
request without an ID gets one; the ID picks the primary replica of each
shard, so a fixed ID would send everything to the same replicas.

**2. Coalescing** (`coalesce/`). Identical queries in flight share one
fan-out, and with it the outcome: if that fan-out is shed, so are the
queries waiting for it. Complete answers go into a small stale cache used
only when the service is overloaded or failing.

**3. Admission control** (`admit/admit.go`). Before any shard request, the
fan-out must fit under a limit on fan-outs in flight. The limit grows while
the replicas report short queues and shrinks when the median replica's
queueing delay passes a target. A query that does not fit is shed whole:
answered from the stale cache if possible, else a 503. *Trade-off:* a
whole query is shed, rather than single shard requests, because a query
needs every shard; random rejection by each of K shards would ruin almost
every query. The median ignores one slow replica, but also one overloaded
shard (`admit_test.go` shows both); the load test compares it with the
largest replica delay.

**4. Fan-out** (`agg.fanout`, `hedge/hedge.go`). One `ShardClient` per
shard sends the request to a primary replica
(`rpc/rpc.go`: `GET /s?q=...&k=10&rid=...`, deadline in `X-Deadline`).
- *Hedging:* if the primary has not answered after its recent p95 latency
  (at least the hedge floor), a second replica is asked too, within a
  budget of about 5% extra requests; the first answer wins and the other is
  cancelled. *Trade-off:* hedging cuts the tail when one replica is slow
  (a pause, a busy neighbour); it cannot help a query that is slow on every
  replica, such as a very common term, and then only adds load. Whether it
  helps on real queries is one of the open measurements.
- *Failover and ejection:* a failed request is retried on another replica
  within a per-shard budget. A replica whose connection fails is kept out
  of primary selection for 2 s; after that it gets traffic again, which
  works as the recovery probe. It gets no hedges or failovers meanwhile. An overloaded replica (503) gets no failover,
  so that overload is not spread.

**5. The shard** (`cmd/searchd`, `shard/shard.go`). Each replica is a
process holding one shard's index. A request first needs a slot (at most
64 in flight, else 503) and then a worker (one per CPU; requests wait in a
queue). The time spent waiting is reported back in `X-Queue-Delay`: the
admission signal. The worker runs `search.Index.SearchContext`:
- for each query term, walk its postings and add the BM25 term score
  (k1 = 1.2, b = 0.75) to the document's accumulator;
- check at the start and every 1024 postings whether the caller has gone (hedge lost,
  deadline passed), and stop if so, to free the CPU;
- keep the best k in a size-k heap, ties broken by the smaller document
  ID, and build a snippet of about 30 words around the first query term.
*Trade-off:* scoring is exhaustive (no WAND or other pruning, no
compression): exact and easy to check against brute force, but a
common-term query touches a long postings list.

**6. Merge** (`agg.fanout`). Shard answers are merged by score, ties to the
smaller ID, so the result is the same as a single index. If shards are
missing, the answer is returned as partial when at most one is missing
(`-max-missing`), with the missing shards named; otherwise it is an
error. *Trade-off:* a partial answer is fast and available but loses that
shard's documents; the load test reports how much of the true top 10
the partial answers kept.

**7. Back to the admission controller.** Every reply carries its queueing
delay; an expired request or a 503 counts as a long wait. These feed the
next window's limit.

## Files at a glance

| File | Role |
|---|---|
| `wiki/wiki.go` | dump reader, wikitext stripper, link texts |
| `search/search.go` | tokenizer, index, BM25, top-k, snippets, shards, save/load |
| `cmd/wikiload`, `cmd/indexer` | dump to articles and queries; articles to shard files |
| `cmd/evalsearch` | ranking quality on redirects |
| `cmd/searchd` | one replica of one shard over HTTP |
| `shard/shard.go` | replica server: slots, worker queue, deadlines, reports |
| `rpc/rpc.go` | aggregator's HTTP client for one replica |
| `hedge/hedge.go` | per-shard hedging, failover, budgets, ejection |
| `admit/admit.go` | admission control |
| `coalesce/` | request coalescing, stale cache |
| `agg/agg.go` | the aggregator: fan-out, merge, partial results, metrics |
| `cmd/searchagg` | aggregator process, search page |
| `cmd/realload`, `scripts/real-load.sh` | open-loop load test of the real cluster |
| `scripts/local-cluster.sh`, `docker-compose.yml`, `scripts/kill-demo.sh` | running and breaking a cluster |

## Deliberately left out

Phrase and proximity search, fuzzy matching, learned ranking, index
compression and pruning, live index updates, and any UI beyond one HTML
form. Each would make the system larger than what it is meant to show:
sharding, replication, tail latency and overload in a search service.
