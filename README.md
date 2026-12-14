# SearchAgg: distributed search aggregation service

A Go query aggregation service in front of a 64-shard x 3-replica cluster of
simulated index shards, with hedged requests, request coalescing, partial
results, end-to-end deadlines, cancellation and Prometheus-format metrics.
Standard library only (Go 1.21+, tested with 1.24).

All measurements come from a local loopback cluster on one machine, with
simulated service times and injected faults. They describe this model, not
any production system.

## Layout

- hedge/     per-shard state machine: hedge + failover, instance and per-shard
             budgets, CAS-reserved replica slots, server load signal,
             latency-inflation breaker (cluster-wide slowdown only)
- coalesce/  generation-safe request coalescing, per-key flight cap,
             byte-bounded LRU stale cache with TTL and version check, RPC limiter
- shard/     shard replica HTTP server: real scoring, log-normal service time,
             deterministic faults (reload slowdowns, hangs, errors, outages),
             deadline header, cancellation checks, concurrency limit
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

## Run

    go test -race ./...
    go build -o /tmp/bench ./cmd/bench
    sh results/run.sh          # nominal x3 seeds + sensitivity; ~65 min on 2 cores
    python3 sim/sim.py

Fault model: replica-level faults are keyed by (request id, shard, replica)
and the primary replica is chosen by hashing the request id, so a request
sees the same faults in every experiment. Multi-shard outages are time
windows, so every request in a window sees the same outage.
