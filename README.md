<h1 align="center">SearchAgg</h1>

<p align="center"><b>A sharded search engine in Go that keeps answering when its machines are slow, overloaded or gone.</b></p>

<p align="center">
  <a href="https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/danielkangdev/searchagg/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/danielkangdev/searchagg/releases"><img alt="Release" src="https://img.shields.io/github/v/release/danielkangdev/searchagg"></a>
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-blue.svg"></a>
  <a href="go.mod"><img alt="Go 1.24" src="https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white"></a>
  <a href="go.mod"><img alt="Dependencies: none, standard library only" src="https://img.shields.io/badge/dependencies-none-brightgreen"></a>
  <img alt="Metrics in Prometheus format" src="https://img.shields.io/badge/metrics-Prometheus%20format-E6522C?logo=prometheus&logoColor=white">
  <img alt="Docker Compose" src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white">
</p>

<p align="center"><a href="#demo">Demo</a> · <a href="#results">Results</a> · <a href="#how-it-works">How it works</a> · <a href="#quick-start">Quick start</a> · <a href="docs/WALKTHROUGH.md">Walkthrough</a> · <a href="docs/EXPERIMENTS.md">Experiments</a> · <a href="docs/REFERENCE.md">Reference</a></p>

## Demo

[![Browser recording: a search for black hole finds the article Black hole first, with 3 of 3 shards answering. After one copy of shard 1 is killed the results are the same. After the other copy is killed the page still answers, says that shard 1 is missing, and the article Black hole is gone. With one copy started again it is back.](docs/img/demo.gif)](docs/img/demo.mp4)

*220,392 Wikipedia articles, split over 3 shards with 2 copies of each. Killing one copy changes nothing. With both copies of shard 1 dead, the page still answers and says what is missing. The kills are real; the bar with the commands was added for the recording. Text from [Simple English Wikipedia](https://simple.wikipedia.org/wiki/Black_hole), [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).*

## Results

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/results-dark.svg">
  <img alt="Complete answers as load grows: 99.6% at 1,200 queries per second, 96.0% at 1,500, 91.9% at 1,800. After one copy of a shard is killed: 99.9% at 840 per second and 93.4% at 1,260, against 100.0% and 96.8% before. In an overload of 1,600 per second: 25.8% and 24.9% unprotected, 61.7% and 86.0% protected. Hedging raised p99 from 13 to 57 ms." src="docs/img/results-light.svg">
</picture>

An answer counts as complete when every shard replied within 300 ms. The load tests used 4 shards with 2 copies each (the demo above has 3 shards), all on one 12-CPU laptop, with nothing simulated.

- **Load.** 1,200 queries/s held in all four ramps, with a median of 2–7 ms and a p99 of 9–107 ms.
- **A killed copy.** The other copy takes over its load, so spare capacity decides how well that goes.
- **Overload.** At twice what half the CPUs can serve, admission control turns queries away early so that the rest finish in time. In the two protected runs, 5,163 and 979 of about 48,000 queries got neither a fresh nor an older answer, against 19,042 and 19,501 without protection.
- **Hedging did not help.** Asking a second copy when the first is slow made p99 worse in all five pairs of runs. It helped a lot only in a simulation with slow copies added on purpose.

The method, all tables, the runs that do not count and the simulated experiments are in [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md).

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/query-dark.svg">
  <img alt="Identical queries are searched once. If there is no room under the limit on searches in progress, the query gets an older answer from the cache or is refused at once. Otherwise every shard is asked, using another copy if one is slow or dead, and the best ten results of all shards are merged into a complete answer, or a partial one that names the missing shard. The shards report their waiting times, which set the limit." src="docs/img/query-light.svg">
</picture>

The articles are split over several shards, and each shard runs as two copies. The shards report how long queries wait in their queues, and the limit on searches in progress follows those times.

The index, the BM25 ranking, failover and overload protection are written from scratch with the Go standard library. [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md) follows one query through the code and explains the trade-offs.

## Quick start

You need Docker. This starts the cluster with a small test set of 36 articles:

```bash
docker compose up --build          # http://localhost:8080
docker compose kill s1r0           # in a second terminal: kill one copy of shard 1, then search again
docker compose kill s1r1           # and the other copy
```

To search Wikipedia instead, download it first (needs Go 1.24, about 360 MB):

```bash
sh scripts/fetch-wiki.sh
docker compose up --build
```

Running without Docker, the JSON API and the load tests are in [docs/REFERENCE.md](docs/REFERENCE.md).

## Limits

SearchAgg is a project for learning and measuring. The whole cluster runs on one machine, so no real network is involved. The index is built once and cannot be updated while running, there is no phrase search, and the ranking knows nothing about popularity: "albert einstein" finds a square named after him before the man.

## License

[MIT](LICENSE). Wikipedia text, when downloaded, is under CC BY-SA 4.0; see [Data and licence](docs/REFERENCE.md#data-and-licence).
