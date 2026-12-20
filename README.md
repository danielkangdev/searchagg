# SearchAgg

**A sharded search engine in Go that keeps answering when its machines are slow, overloaded or gone.**

[![CI](https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

![The search demo: a healthy query; one slow copy, whose shard is asked again; one stopped copy, replaced by the other; a whole shard stopped, with the missing results named; and the repaired cluster](docs/img/break-it.gif)

*The whole cluster compiled to WebAssembly. Break it yourself: [danielkangdev.github.io](https://danielkangdev.github.io/#search).*

| 220,392 Wikipedia articles, one 12-CPU laptop | Result | Compared with |
| --- | --- | --- |
| Highest load with 99% complete answers in 300 ms | **1,800 queries/s** (median 45 ms; 6.7 ms at 1,200/s) | 3,000/s with empty queries |
| Complete answers at twice the capacity | **66-70%** with admission control | 20-55% without |
| Errors at twice the capacity | **at most 14** of 48,000 | 11,609-24,113 without |
| Complete answers after one copy is killed | **98-100%** | 99.6-100% before |

Nothing is simulated in these runs. Ranges are three seeds. The last three rows use half the CPUs for the shards (capacity 800 queries/s), so that the load generator keeps up. Conditions and what did not work are under [Real load test](#real-load-test).

The index, the BM25 ranking, hedging, failover, partial answers and admission control are written from scratch with the Go standard library. How a query travels and what each file does: [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md).

## Try it

Without any download, a 36-article self-written fixture is indexed:

    scripts/local-cluster.sh      # 3 shards x 2 replicas + aggregator, as local processes
    # search page: http://127.0.0.1:8080/   JSON: /search?q=...   metrics: /metrics
    scripts/kill-demo.sh          # in a second terminal: kill a replica, then its shard

With Docker (the compose file has not been run by the author yet):

    docker compose up --build     # same cluster; page on http://localhost:8080/
    MODE=compose scripts/kill-demo.sh

With the real data (one download from dumps.wikimedia.org):

    sh scripts/fetch-wiki.sh      # dump -> data/articles.jsonl, data/queries.tsv
    scripts/local-cluster.sh      # or docker compose up --build

In the kill demo, while one replica of a shard is down, answers stay
complete (the dead replica is ejected for 2 s at a time after a failed
connection, so it stops taking primaries); once the whole shard is down,
answers are partial and say which shard is missing.

## Data and licence

`scripts/fetch-wiki.sh` downloads the latest `simplewiki-*-pages-articles.xml.bz2`
from the official Wikimedia dumps (dumps.wikimedia.org), checks its SHA-1
and records the URL, dump date and checksum in `data/SOURCE.txt`. The text
is by the contributors of Simple English Wikipedia under CC BY-SA 4.0 (and
GFDL). Neither the dump nor any index is committed (`data/` is ignored).
Main-namespace articles are kept, redirects and stubs (under 200 characters
of text) are dropped, and the wikitext is reduced to plain text by a simple
stripper (`wiki/`): good enough for an index, not a renderer.

## Real load test

`scripts/real-load.sh` runs one block at a time (each under 10 minutes) on a
freshly started cluster: by default 4 shards x 2 replicas, each replica a
process pinned to its own CPU with `GOMAXPROCS=1` and one search at a time
(so waiting happens in the replica's queue, where it is measured and
reported to the aggregator), and the aggregator and load generator on the
remaining CPUs. Nothing is simulated: no artificial service times, no
injected faults.

- **Queries** are drawn, seeded and weighted by frequency, from the dump's
  article titles, redirect titles and link texts. They are a proxy for what
  people type, not real user traffic.
- **Open loop**: Poisson arrivals fixed in advance; latency counts from the
  scheduled time, so a slow server cannot slow the load down.
- **Validity**: under real load a busy CPU is what is measured, so the CPU
  rule of the simulated runs does not apply. A phase is valid when the load
  generator keeps its schedule (p99 lateness of sends and of a 5 ms sleep at
  most 10 ms).
- **Capacity**: the highest offered rate of a valid phase with at least 99%
  of queries answered complete within the deadline (300 ms).
- **Partial answers**: the share of the true top 10 they kept, computed
  afterwards from the shard indexes.

Blocks: `E` the ceiling of the RPC path (empty queries), `C` the capacity
ramp (seed 11), `O<seed>` twice the capacity without and with admission
control, `H<seed>` hedging off and on, `K` a replica and then its shard
killed at 70% of the capacity, `KQ` the same with admission control on the
largest replica delay instead of the median. Settings are tuned on seed 11
only; seeds 1-3 are for reporting.

### Results

Compare numbers only within one set. Logs and JSON are in
`results/real/laptop-12cpu/` (8 CPUs for the shards, 4 for the aggregator and
load generator) and `results/real/laptop-12cpu-4for-shards/` (4 and 8).
December 2026, Docker on Windows 11.

**Capacity** is 1,800 queries/s with 8 shard CPUs (99.7% complete, p99 186 ms)
and 800 with 4. One step of the 4-CPU ramp, 600 queries/s, reached only 94.3%
while 800 reached 99.9%: the laptop is not a quiet machine.

**Overload**, 30 s at 1,600 queries/s, twice the capacity. Counts of about
48,000 queries; "cached" is an older answer served instead of an error.

| Seed | Admission control | Complete | Partial | Cached | Refused | Errors | Median |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | off | 20.2% | 13,221 | 1,028 | 0 | 24,113 | 284 ms |
| 1 | on | 70.4% | 881 | 9,231 | 4,133 | 0 | 103 ms |
| 2 | off | 28.3% | 16,952 | 1,022 | 0 | 16,451 | 285 ms |
| 2 | on | 65.8% | 782 | 10,851 | 4,815 | 11 | 106 ms |
| 3 | off | 54.9% | 9,342 | 694 | 0 | 11,609 | 131 ms |
| 3 | on | 69.1% | 754 | 9,907 | 4,174 | 14 | 106 ms |

**Killed processes**, at 70% of the capacity. With one copy of a shard dead,
100%, 99.5% and 98.0% of answers were complete. With both dead, the answers
were partial and kept 76% of the true top ten on average.

**Hedging showed no consistent benefit.** At 90% of the capacity it moved p99
from 154 to 20 ms, from 111 to 81 ms and from 76 to 146 ms on the three seeds.
The large gain in the simulated experiments below came from injected slow
replicas, which these runs do not have.

**Runs that do not count.** With 8 CPUs for the shards, the load generator
could not keep its schedule at 3,600 queries/s, so the overload runs of that
set are marked invalid. That is why the second set exists. `KQ` was not run.

**Ranking.** A title match adds to the score. Its weight was chosen on half of
Wikipedia's redirects ("JFK" should lead to John F. Kennedy). On 5,000 from
the other half, the right article came first 48.2% of the time, against 44.0%
without it (`cmd/evalsearch`). There is no notion of popularity: "albert
einstein" ranks a square named after him above the man.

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
- cmd/browser   the whole cluster compiled to WebAssembly, to run inside a web page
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

## Simulated experiments

Everything in this section uses simulated shards, not the search engine
above.

The same aggregator in front of a 64-shard x 3-replica cluster of simulated
index shards, with hedged requests, request coalescing, partial
results, end-to-end deadlines, cancellation, admission control and
Prometheus-format metrics.

All measurements come from a local loopback cluster on one machine, with
simulated service times and injected faults. They describe this model, not
any production system.

### Results at a glance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/results-dark.svg">
  <img alt="Failed requests fall from 6.61% (baseline) to 0.00% with all strategies combined; p95 latency falls from 350 ms to 66 ms" src="docs/img/results-light.svg">
</picture>

Median of three seeds (`results/nominal-seed*.json`), simulated cluster with
injected faults. Per seed, the combined setup failed at most 0.02% of requests;
its p95 was 63, 146 and 66 ms. The gain is smaller at p99 (391 to 308 ms), and
1.5-3% of its answers were partial or stale instead of complete.

The current code on a 12-CPU laptop (`results/laptop/nominal-seed*.json`,
December 2026) gives the same picture: failures fall from 6.49-6.94% to 0%,
p95 from about 350 ms to 75, 80 and 151 ms, p99 from 392 to 304-342 ms. The
chart shows the earlier runs. Seed 1 was run twice: in the first run the
laptop stalled for 0.8 s and the host-health rule below discards it.

### Overload

The original shard model has no capacity: a replica's service time does not
depend on its load, so the cluster cannot be overloaded. With
`-workers N` each replica serves N requests at once and queues the rest
(FIFO, at most `-max-concurrency` waiting plus served, more get a 503), so it
has a real capacity of replicas x workers / mean service time full fan-outs
per second.

**Scenario.** 16 shards x 3 replicas, 2 workers each, median service time
120 ms (log-normal, sigma 0.5, mean 136 ms): about 44 full fan-outs/s. Deadline
1 s, a partial answer may lack 1 shard. Distinct queries (`-uniform`), so
coalescing cannot absorb the load: the worst case for this service. The
trace offers 22 qps for 6 s, 90 qps for 10 s, then 22 qps for 10 s (about half,
twice, then half the capacity). Long service times keep the number of real
loopback RPCs per second low, so that the model, not the host, sets the
latency. Goodput counts answers within the deadline, measured from the
scheduled arrival (open-loop generator, no coordinated omission).

**Host health.** Fixed before any run was recorded: in every phase, machine
CPU max at most 70% and the p99 lateness of a 5 ms sleep at most 10 ms; a run
that breaks either is discarded (`sim/overload_table.py` marks it).

**Admission control** (`admit/`, checked in the aggregator before any shard
RPC, so a query is shed whole; independent rejection by K shards would
succeed only with probability (1-p)^K, as DAGOR (SoCC '18) points out).
The signal is the queueing delay that the shards report with each reply
(`X-Queue-Delay`), not response time, which also grows with slow replicas and
reloads that shedding cannot fix (DAGOR; Breakwater, OSDI '20). Per 500 ms
window: each replica's smallest delay (CoDel's window minimum), then the
median over replicas. A request that expires in a queue gets no reply, so,
once a replica has shown that it queues, an expiry counts as a wait of at
least the time the request was out; a 503 reports the full queue's
estimated wait and counts the same way. With the window minimum, expiries
and refusals decide a replica's value only when they are the majority of
its samples in the window (their smallest wait is then used); otherwise one
reply that found a free worker would hide a collapse. With as many replies
as expiries, the replies decide.
The limit
on fan-outs in flight grows by 2 per window below a 50 ms target (5% of the
deadline), only while at least half of it is in use, and is multiplied by
max(1 - 0.5 x excess/target, 0.5) above it (Breakwater's rule). A shed query
gets a stale answer if allowed, else a 503 counted as `shed`, not as an
error, and is never retried. Separately, `nofailover` sends no failover after
a 503 from an overloaded replica.

Choices made on seed 11 only, on a cloud machine whose numbers are not
published here:
- Window minimum against window mean (`-admit-mean`): the limit itself lets
  the shard queues drain between bursts of fan-outs, so the minimum stays
  lower and the limit rises further during the overload. That admits more
  queries, and in repeated runs more of them were answered within the
  deadline, though more slowly, than with the mean. The minimum was first
  rejected on that mechanism alone; after the expiry and warm-up fixes the
  measurements favoured it, and it is the default. Block M of
  `results/overload.sh` compares both on seeds 1-3.
- Targets: 25 ms (with the mean) answered as many queries with fewer errors
  but no more goodput; 100 ms admitted slightly more at higher latency. 50 ms
  (5% of the deadline) was kept.
- 90th percentile over replicas instead of the median (a query needs 15 of 16
  shards): lower tail latency for admitted queries but less goodput; kept as
  `-admit-quantile`, not the default.
- No failover after a 503 made no difference in this scenario: the existing
  server-load cutoff for extra requests (75% of `-max-concurrency`) already
  blocked nearly all of those failovers.
- A short queue (`-max-concurrency 4`) also collapses without protection,
  through 503s alone, and admission control barely helps: rechecked on the
  current code, it raised overload goodput only slightly. That queue is too
  short even at half load (many queries got no answer then), which admission
  control cannot fix. Before refusals counted
  like expiries, the minimum ignored them entirely and admission shed
  nothing in this setup.

A shed query is not counted as an error, but it gets no answer either, so
the error rate alone flatters admission control: judge it by goodput and by
the share of queries with no answer (errors plus shed), which
`sim/overload_table.py` prints per run and per phase.

**Results** (seeds 1-3, 12-CPU laptop, December 2026; median [range]). The
middle phase offers 90 queries/s, about twice the capacity, for 10 s:

| setup | answered in time, queries/s | no answer (errors + shed) | p50 of answers, ms |
| --- | --- | --- | --- |
| no strategies (`baseline`) | 3 [2-3] | 97.0% [96.7-97.3] | 745 |
| hedging, coalescing, partial results (`combined`) | 4 [4-4] | 96.0% [96.0-96.2] | 779 |
| `combined` + no failover on 503 (`nofailover`) | 3 [3-4] | 96.2% [96.0-96.4] | 787 |
| `combined` + admission control (`admit`) | **33** [32-34] | **62.9%** [62.4-65.7] | 665 |
| both (`protect`) | 34 [30-35] | 63.6% [62.1-66.3] | 675 |

- Admission control turns a collapse into partial service: it refuses about
  52 queries/s so that 33 of the 44 the cluster can serve finish in time. At
  twice the capacity at least half the queries must go unanswered.
- It is the whole effect. Skipping failover after a 503 adds nothing here.
- The tail of admitted queries stays at the deadline (p99 about 990 ms).
- Over the whole 26 s trace, queries without an answer fall from 69.8% to
  45.6%. The error rate falls from 69.8% to 3.9%, but mostly because errors
  became refusals.
- At a steady 22 queries/s without faults, protection shed nothing and p50
  and p99 did not change (354 and 665 ms, against 355 and 661 ms).
- Window mean instead of minimum: 30 queries/s [29-31] answered in time, but
  faster (p50 498 ms).
- Queue limit 8 instead of 18: 3 to 32 queries/s. Queue limit 4: 1 to 4, so
  protection does not rescue a queue that is too short.

Tables: `python3 sim/overload_table.py results/laptop overload` (also
`nofault`, `overload-mean`, `overload-cap4`, `overload-cap8`).

### Hedge delay bias

The hedge fires at the p95 of the last 256 primary latencies, so about 5% of
requests should cross it, yet the published runs sent about 6% extra
requests when the budget allowed it. A primary cancelled because its hedge
answered first was never recorded, which removes the slowest samples. A
seeded closed-loop test (`go test -v -run TestTrackerBias ./hedge`, output in
`results/tracker-bias.txt`, three seeds) gives a hedge demand of 6.27% with the
tracker as used, 6.26% when recomputing on every sample and 6.18% with a
4096-sample window (so neither staleness nor sample size explains it), and
5.07% when the cancelled primary is kept as a right-censored sample and the
p95 is read from a Kaplan-Meier estimate (`-km`, off by default).

This version does not reproduce the earlier runs in `results/` exactly, with
or without `-km`: the bench now warms up with 256 queries instead of 30,
measures latency from the scheduled arrival, and the hedge breaker also
records primaries that ran into the deadline or were cancelled by their
hedge (as lower bounds), so that it can open when no primary succeeds. The runs comparing 5% and 7.5% budgets with `-km` are in
`results/overload.sh` (blocks K1, K2, KO).

Results with the original shard model and its faults, seeds 1, 2 and 3 on the
laptop:

| hedge budget | `-km` | p99, ms | extra requests | complete answers |
| --- | --- | --- | --- | --- |
| 5% | off | 300 / 326 / 310 | 5.0 / 5.0 / 5.0% | 98.0 / 97.9 / 97.8% |
| 5% | on | **62 / 65 / 61** | 4.9 / 4.9 / 4.9% | 100.0 / 99.9 / 100.0% |
| 7.5% | off | 58 / 59 / 59 | 6.1 / 6.1 / 6.0% | 100.0 / 99.9 / 100.0% |
| 7.5% | on | 60 / 61 / 60 | 5.0 / 4.9 / 4.9% | 100.0 / 99.9 / 100.0% |

Without the correction the hedge demand (about 6%) exceeds a 5% budget, so
hedges are refused when they are needed and the tail is lost. With it the
demand fits. A 7.5% budget also solves this, without `-km`, for about a quarter
more extra requests; the correction then gains no latency. Under overload
with protection the two budgets did not differ.

### Run

    go test -race ./...
    go build -o /tmp/bench ./cmd/bench
    sh results/run.sh          # nominal x3 seeds + sensitivity; ~65 min on 2 cores
    sh results/overload.sh O1  # overload blocks, each under 10 min (see the script)
    python3 sim/sim.py

Fault model: replica-level faults are keyed by (request id, shard, replica)
and the primary replica is chosen by hashing the request id, so a request
sees the same faults in every experiment. Multi-shard outages are time
windows, so every request in a window sees the same outage.

## License

The code is under the [MIT](LICENSE) licence. Wikipedia text, when
downloaded, is under CC BY-SA 4.0 (see above).
