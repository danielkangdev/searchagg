# Check run of scripts/real-load.sh (cloud, not a measurement)

Machine: a 4-CPU cloud container (Intel Xeon @ 2.30GHz). Corpus: the
36-article self-written fixture (`wiki/testdata/fixture.xml`), because the
Wikimedia dumps were not reachable from it. Cluster: 2 shards x 2 replicas
on CPUs 0-1, aggregator and load generator on CPUs 2-3. Phases of 3-6 s.

These files show that every block runs end to end: the ramps, overload
with and without admission control, hedging off and on, and the kill of a
replica and then of its whole shard (with the share of the true top 10
kept). They say nothing about performance: a 36-article index costs
microseconds per query, so the cluster never saturated, and the
"capacity" in them is only the top of the ramp (`CAP=1000` was set by hand
for the later blocks). The real measurements need the full dump and run on
the 12-CPU laptop. Do not compare these numbers with any other machine's.
