# SearchAgg: distributed search aggregation service

[![CI](https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Go 1.24](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](go.mod)
[![Standard library only](https://img.shields.io/badge/dependencies-none-brightgreen?logo=go&logoColor=white)](go.mod)
![Prometheus format](https://img.shields.io/badge/metrics-Prometheus%20format-E6522C?logo=prometheus&logoColor=white)

A Go query aggregation service in front of a 64-shard x 3-replica cluster of
simulated index shards, with hedged requests, request coalescing, partial
results, end-to-end deadlines, cancellation, admission control and
Prometheus-format metrics. Standard library only (Go 1.24.7 or later, as
`go.mod` requires).

All measurements come from a local loopback cluster on one machine, with
simulated service times and injected faults. They describe this model, not
any production system.

## Results at a glance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/results-dark.svg">
  <img alt="Failed requests fall from 6.61% (baseline) to 0.00% with all strategies combined; p95 latency falls from 350 ms to 66 ms" src="docs/img/results-light.svg">
</picture>

Median of three seeds (`results/nominal-seed*.json`), simulated cluster with
injected faults. Per seed, the combined setup failed at most 0.02% of requests;
its p95 was 63, 146 and 66 ms. The gain is smaller at p99 (391 to 308 ms), and
1.5-3% of its answers were partial or stale instead of complete.

## Layout

- hedge/     per-shard state machine: hedge + failover, instance and per-shard
             budgets, CAS-reserved replica slots, server load signal,
             latency-inflation breaker (cluster-wide slowdown only),
             p95 hedge delay with optional censored samples (Kaplan-Meier)
- coalesce/  generation-safe request coalescing, per-key flight cap,
             byte-bounded LRU stale cache with TTL and version check, RPC limiter
- shard/     shard replica HTTP server: real scoring, log-normal service time,
             deterministic faults (reload slowdowns, hangs, errors, outages),
             deadline header, cancellation checks, concurrency limit,
             optional bounded worker queue that reports queueing delay
- admit/     admission control: limit on fan-outs in flight, driven by the
             queueing delay the shards report
- rpc/       HTTP client for one replica (deadline header, load signal)
- agg/       aggregator: fan-out, top-K merge, partial results, coalescing
             with failure isolation (stale, else one coalesced retry),
             stale fallback, global RPC limit, /search and /metrics
- metrics/   counters, gauges, histograms in Prometheus text format
- cluster/   starts N shards x R replicas on loopback; brute-force reference
- cmd/bench  paired experiments and sensitivity scenarios; writes
             results/<tag>-seed<N>.json (see results/run.sh)
- cmd/diag   idle single-query latency check
- sim/       discrete simulations (budget ratios, partial-result quality)
- results/   the measured runs used in the design doc and their console logs

## Overload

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

Results for seeds 1-3 come from `results/overload.sh` on the 12-CPU laptop
and will be added under `results/laptop/` with their table
(`python3 sim/overload_table.py results/laptop overload`).

## Hedge delay bias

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

## Run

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

[MIT](LICENSE)
