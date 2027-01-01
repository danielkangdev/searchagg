<div align="center">

<img alt="" src="docs/img/logo.svg" width="72">

# SearchAgg

**A sharded search engine in Go that keeps answering when its machines are slow, overloaded or gone.**

[![CI](https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/danielkangdev/searchagg)](https://github.com/danielkangdev/searchagg/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

[![Go 1.24](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](go.mod)
[![Dependencies: none, standard library only](https://img.shields.io/badge/dependencies-none-brightgreen)](go.mod)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)
![Metrics in Prometheus format](https://img.shields.io/badge/metrics-Prometheus%20format-E6522C?logo=prometheus&logoColor=white)

[Quick start](#quick-start) | [Walkthrough of the code](docs/WALKTHROUGH.md) | [Experiments](docs/EXPERIMENTS.md) | [Reference](docs/REFERENCE.md)

</div>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/killed-dark.svg">
  <img alt="Four shards with two copies each, at 840 queries per second. With every copy up, 100.0% of the answers are complete. With one copy of shard 1 killed, 99.9%. With both copies killed, every query still gets an answer, which keeps 76% of the best ten results." src="docs/img/killed-light.svg">
</picture>

It searches 220,392 Wikipedia articles. The index, the BM25 ranking, failover and overload protection are written from scratch with the Go standard library.

## See it happen

[![Browser recording: a search for black hole finds the article Black hole first, with 4 of 4 shards answering. After one copy of shard 2 is killed the results are the same. After the other copy is killed the page still answers, says that shard 2 is missing, and the article Black hole is gone. With one copy started again it is back.](docs/img/demo.gif)](docs/img/demo.mp4)

*4 shards with 2 copies of each, as separate processes. The kills are real; the bar with the commands was added for the recording. Text from [Simple English Wikipedia](https://simple.wikipedia.org/wiki/Black_hole), [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).*

## The path of a query

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/query-dark.svg">
  <img alt="Identical queries are searched once. If there is no room under the limit on searches in progress, the query is turned away early, with an older answer from the cache if there is one. Otherwise one copy of every shard is asked, or another copy if that one is slow or dead, and the best ten results of all shards are merged. How long queries wait at the shards sets the limit." src="docs/img/query-light.svg">
</picture>

The articles are split over several shards, and each shard runs as two copies. If a whole shard is gone, the answer is partial and names it. [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md) follows one query through the code and explains the trade-offs.

## Features

| Feature | What you get |
| --- | --- |
| **Search** | An inverted index with BM25 ranking, extra weight for titles, and snippets. |
| **Failover** | Every shard runs as several copies. A copy that cannot be reached is skipped for a short time. |
| **Partial&nbsp;answers** | If a whole shard is gone or too slow, you get the rest and the name of the missing shard. |
| **Overload&nbsp;protection** | A limit on searches in progress that adjusts itself to how long queries wait. |
| **Shared&nbsp;work** | Identical queries are searched once, and an older answer can fill in when a search fails. |
| **Hedging** | Asks a second copy when the first is slow, within a budget. `-hedge=false` turns it off. |
| **Operations** | A search page, a JSON API and Prometheus metrics. |

## Too many queries at once

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/overload-dark.svg">
  <img alt="Complete answers in an overload of 1,600 queries per second: 25.8% and 24.9% in the two unprotected runs, 61.7% and 86.0% in the two protected runs. Without protection about 40% of the queries got nothing in time." src="docs/img/overload-light.svg">
</picture>

Admission control turns queries away early so that the rest finish in time. In the two protected runs, 5,163 and 979 of about 48,000 queries got neither a fresh nor an older answer, against 19,042 and 19,501 without protection. The first unprotected run is left out because the load generator fell behind.

## How much it can take

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/load-dark.svg">
  <img alt="Lowest share of complete answers in the valid ramps: 99.6% at 1,200 queries per second, 96.0% at 1,500, 91.9% at 1,800. Hedging raised the median p99 from 13 to 57 ms and made it worse in all five pairs of runs." src="docs/img/load-light.svg">
</picture>

- **Load.** 1,200 queries/s held in all four ramps, with a median of 2–7 ms and a p99 of 9–107 ms.
- **A killed copy under more load.** The other copy takes over, so spare capacity decides how well that goes. At 1,260 queries/s the lowest share of complete answers fell from 96.8% to 93.4%.
- **Hedging did not help.** Asking a second copy when the first is slow made p99 worse in every pair. It helped a lot only in a simulation with slow copies added on purpose.

An answer counts as complete when every shard replied within 300 ms. These tests used 4 shards with 2 copies each, all on one 12-CPU laptop, with nothing simulated. The method, all tables, the runs that do not count and the simulated experiments are in [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md).

## Quick start

You need Docker. This starts the cluster with a small test set of 36 articles:

```bash
docker compose up --build          # http://localhost:8080
docker compose kill s1r0           # in a second terminal: kill one copy of shard 1, then search again
docker compose kill s1r1           # and the other copy
```

To try it without cloning or building, download one file and run the published image:

```bash
curl -O https://raw.githubusercontent.com/danielkangdev/searchagg/main/docker-compose.image.yml
docker compose -f docker-compose.image.yml up
```

To search Wikipedia instead, download it first (needs Go 1.24, about 360 MB):

```bash
sh scripts/fetch-wiki.sh
docker compose up --build
```

## Documentation

- [Walkthrough](docs/WALKTHROUGH.md): one query through the code, step by step
- [Experiments](docs/EXPERIMENTS.md): the load tests and simulations, with the runs that do not count
- [Reference](docs/REFERENCE.md): running without Docker, the JSON API and the code layout

## Limits

SearchAgg is a project for learning and measuring. The whole cluster runs on one machine, so no real network is involved. The index is built once and cannot be updated while running, there is no phrase search, and the ranking knows nothing about popularity: "albert einstein" finds a square named after him before the man.

## License

[MIT](LICENSE). Wikipedia text, when downloaded, is under CC BY-SA 4.0; see [Data and licence](docs/REFERENCE.md#data-and-licence).
