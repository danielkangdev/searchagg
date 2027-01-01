# Changelog

## v0.2.1 (2026-12-31)

### Added

- A Docker image for amd64 and arm64 on `ghcr.io/danielkangdev/searchagg`, and
  `docker-compose.image.yml` to start the cluster from it without cloning.

### Changed

- The search page shows one square per shard and says which shard did not
  answer. It has a dark mode, a phone layout and example searches.
- The README figures are drawn from the files in `results/`.

## v0.2.0 (2026-12-22)

### Added

- A real search engine behind the aggregator: an inverted index with BM25
  ranking, a title weight and snippets, in `search/`.
- A loader for Simple English Wikipedia dumps, and commands to build the shard
  indexes (`indexer`), serve them (`searchd`) and search them (`searchagg`).
- A search page, and `docker compose up` for a cluster of 3 shards with 2
  copies each. `scripts/kill-demo.sh` stops a copy, then the whole shard.
- Admission control: a limit on searches in progress that follows the queueing
  delay the shards report. A refused query gets an older cached answer if there
  is one.
- Copies that cannot be reached are skipped for a short time.
- An open-loop load test of the real cluster (`scripts/real-load.sh`), with its
  results in `results/real/`.

### Changed

- The simulated shards can have a bounded worker queue, so the simulated
  cluster can be overloaded too.
- The hedge delay can count primaries that were cancelled by a hedge.
  `searchagg` has this on; the simulated benchmark has it as an option.
- Hits with the same score are ordered by document ID.
- The README is shorter. The experiments and the reference moved to `docs/`.

### Fixed

- `/metrics`: a histogram's buckets, `_sum` and `_count` now come from one
  consistent snapshot. Before, a request that finished during a scrape could
  make `_count` larger than the `+Inf` bucket, which the Prometheus text format
  does not allow.

## v0.1.0 (2026-12-19)

First tagged release.

- Hedged requests with budgets, failover and a latency-inflation breaker
- Request coalescing, stale fallback, partial results, end-to-end deadlines and
  cancellation
- Prometheus-format metrics; standard library only
