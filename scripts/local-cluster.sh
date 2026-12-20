#!/usr/bin/env bash
# Start a real search cluster as separate local processes: SHARDS shards with
# REPLICAS replicas each (cmd/searchd) behind one aggregator (cmd/searchagg).
#
#   scripts/local-cluster.sh            # start, smoke-test, keep running
#   SMOKE_ONLY=1 scripts/local-cluster.sh   # start, smoke-test, stop
#
# Articles come from data/articles.jsonl (scripts/fetch-wiki.sh). Without it
# the small self-written fixture in wiki/testdata is indexed instead.
# Ports: aggregator AGG_PORT (8080); shard s replica r on 8100 + 10*s + r.
set -euo pipefail
cd "$(dirname "$0")/.."

SHARDS=${SHARDS:-3}
REPLICAS=${REPLICAS:-2}
AGG_PORT=${AGG_PORT:-8080}
WORK=${WORK:-data/cluster}
BIN="$WORK/bin"
mkdir -p "$BIN" "$WORK/logs"

for c in wikiload indexer searchd searchagg; do
	go build -o "$BIN/$c" "./cmd/$c"
done

ARTICLES=data/articles.jsonl
if [ ! -s "$ARTICLES" ]; then
	echo "no $ARTICLES: indexing the fixture in wiki/testdata (36 articles)"
	ARTICLES="$WORK/fixture.jsonl"
	"$BIN/wikiload" -in wiki/testdata/fixture.xml -out "$ARTICLES" -min-chars 0
fi
"$BIN/indexer" -in "$ARTICLES" -out "$WORK" -shards "$SHARDS"

PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }
trap cleanup EXIT INT TERM

spec=""
for ((s = 0; s < SHARDS; s++)); do
	reps=""
	for ((r = 0; r < REPLICAS; r++)); do
		port=$((8100 + 10 * s + r))
		"$BIN/searchd" -index "$WORK/shard-$s.idx" -shard "$s" -replica "$r" \
			-addr "127.0.0.1:$port" >"$WORK/logs/searchd-$s-$r.log" 2>&1 &
		PIDS+=($!)
		echo "$!" >"$WORK/searchd-$s-$r.pid"
		reps+="${reps:+,}127.0.0.1:$port"
	done
	spec+="${spec:+;}$reps"
done
"$BIN/searchagg" -addr "127.0.0.1:$AGG_PORT" -shards "$spec" >"$WORK/logs/searchagg.log" 2>&1 &
PIDS+=($!)

url="http://127.0.0.1:$AGG_PORT"
for _ in $(seq 1 100); do
	curl -fs "$url/metrics" >/dev/null 2>&1 && break
	sleep 0.1
done
# Replicas load their index before listening; wait until a query is complete.
for _ in $(seq 1 300); do
	curl -fs "$url/search?q=water" 2>/dev/null | grep -q '"complete":true' && break
	sleep 0.2
done
echo "smoke test: $url/search?q=search+engine"
curl -fsS "$url/search?q=search+engine" | head -c 600
echo

if [ -n "${SMOKE_ONLY:-}" ]; then
	exit 0
fi
echo "cluster running ($SHARDS shards x $REPLICAS replicas); search page at $url/"
echo "pids in $WORK/*.pid, logs in $WORK/logs; Ctrl-C stops everything"
wait
