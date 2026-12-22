# Changelog

## Unreleased

### Fixed

- `scripts/kill-demo.sh` counted older answers from the cache as complete. They
  now have their own column.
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
