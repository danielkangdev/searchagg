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
PORTS=()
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
		PORTS+=("$port")
		echo "$!" >"$WORK/searchd-$s-$r.pid"
		reps+="${reps:+,}127.0.0.1:$port"
	done
	spec+="${spec:+;}$reps"
done
url="http://127.0.0.1:$AGG_PORT"
# Every replica must answer by itself before the aggregator starts: through
# the aggregator, a missing replica is hidden by its partner.
wait_for() { # pid url: until it answers
	for _ in $(seq 1 600); do
		kill -0 "$1" 2>/dev/null || break
		curl -fs "$2" >/dev/null 2>&1 && return 0
		sleep 0.1
	done
	echo "$2 did not come up; see $WORK/logs" >&2
	exit 1
}
for i in "${!PIDS[@]}"; do
	wait_for "${PIDS[$i]}" "http://127.0.0.1:${PORTS[$i]}/s?q=water&k=1"
done
"$BIN/searchagg" -addr "127.0.0.1:$AGG_PORT" -shards "$spec" >"$WORK/logs/searchagg.log" 2>&1 &
PIDS+=($!)
wait_for "$!" "$url/search?q=water"
echo "smoke test: $url/search?q=search+engine"
curl -fsS "$url/search?q=search+engine" | head -c 600
echo

if [ -n "${SMOKE_ONLY:-}" ]; then
	exit 0
fi
echo "cluster running ($SHARDS shards x $REPLICAS replicas); search page at $url/"
echo "pids in $WORK/*.pid, logs in $WORK/logs; Ctrl-C stops everything"
wait
