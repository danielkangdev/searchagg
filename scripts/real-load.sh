#!/usr/bin/env bash
# Real load test of the search cluster: no simulated service times, no
# injected faults. Each block starts a fresh cluster (SHARDS x REPLICAS
# searchd processes behind one searchagg), runs cmd/realload against it, and
# stops it. Every block takes under 10 minutes.
#
#   scripts/real-load.sh BLOCK      BLOCK = E C CA O1 O2 O3 H1 H2 H3 K KQ
#
#   E   ceiling of the RPC path: empty queries, no search work, without
#       coalescing (they are all the same query) (about 2 min)
#   C   capacity: a ramp of real queries, seed 11, without admission control,
#       which would shed before the deadline is at risk (about 3 min)
#   CA  C with admission control, the default of cmd/searchagg (about 3 min)
#   O<seed>  overload at twice the capacity, without and with admission
#       control (about 2.5 min)
#   H<seed>  hedging off and on at half and 90% of the capacity (about 2 min)
#   K   a replica and then its whole shard killed under load at 70% of the
#       capacity, seeds 1..3, with the share of the true top 10 kept
#       (about 4 min). Once one replica is down its partner gets more than
#       it can serve.
#   KQ  K with admission control on the largest replica delay
#       (-admit-quantile=1) instead of the median (about 4 min)
#
# O, H, K and KQ need the capacity: CAP=<qps> (block C's "capacity_qps").
# Tune on seed 11 only (O11, H11, with AGG_FLAGS); report seeds 1..3.
#
# K_STEP is in whole seconds (e.g. 20s).
#
# Layout: replica i of the cluster is pinned to the i-th CPU of SHARD_CPUS (GOMAXPROCS=1, one
# search at a time, so waiting happens in the replica's queue, where it is
# measured and reported); the aggregator and load generator share the
# CPUs in CLIENT_CPUS. Defaults fit a 12-CPU machine: 4 shards x 2 replicas
# on CPUs 0-7, aggregator and load on 8-11.
#
# Results go to OUT (results/real/LABEL). Label each set with the machine
# it ran on, and never mix numbers from different machines.
set -euo pipefail
cd "$(dirname "$0")/.."

BLOCK=${1:?usage: scripts/real-load.sh E|C|O1|O2|O3|K}
SHARDS=${SHARDS:-4}
REPLICAS=${REPLICAS:-2}
CLIENT_CPUS=${CLIENT_CPUS:-8-11}
SHARD_CPUS=${SHARD_CPUS:-$(seq -s, 0 $((SHARDS * REPLICAS - 1)))} # replica i on the i-th, cycling
LABEL=${LABEL:?set LABEL to the machine, e.g. LABEL=laptop-12cpu}
OUT=${OUT:-results/real/$LABEL}
DEADLINE=${DEADLINE:-300ms}
STEP=${STEP:-15s}              # length of each ramp phase
O_STEPS=${O_STEPS:-10s 30s 20s} # overload: half, twice, half the capacity
K_STEP=${K_STEP:-20s}           # kill: all up, one replica down, shard down
H_STEP=${H_STEP:-30s}           # hedging: half and 90% of the capacity
RAMP=${RAMP:-25,50,100,200,300,400,600,800,1200}
EMPTY_RAMP=${EMPTY_RAMP:-200,500,1000,1500,2000,3000}
AGG_FLAGS=${AGG_FLAGS:-}       # extra searchagg flags, e.g. "-admit-target 5ms"
ARTICLES=data/articles.jsonl
QUERIES=data/queries.tsv
if [ -s "$ARTICLES" ] && [ -s "$QUERIES" ]; then
	WORK=${WORK:-data/real}
else # own directory, so that the two indexes cannot be mixed up
	echo "no $ARTICLES or $QUERIES (scripts/fetch-wiki.sh): using the 36-article fixture, a check run only"
	WORK=${WORK:-data}/fixture
	ARTICLES="$WORK/fixture.jsonl"
	QUERIES="$WORK/fixture-queries.tsv"
fi
BIN="$WORK/bin"
PORT=${PORT:-8080}
URL="http://127.0.0.1:$PORT"
mkdir -p "$BIN" "$WORK/logs" "$OUT"

# pin cpu-list command...: run pinned when taskset exists. It replaces the
# (sub)shell it runs in, so "pin ... &" leaves $! as the command's own pid.
pin() {
	if command -v taskset >/dev/null; then exec taskset -c "$@"; else shift; exec "$@"; fi
}

for c in wikiload indexer searchd searchagg realload; do
	go build -o "$BIN/$c" "./cmd/$c" # always: a stale binary would run old code
done

if [ ! -s "$ARTICLES" ]; then
	"$BIN/wikiload" -in wiki/testdata/fixture.xml -out "$ARTICLES" -queries "$QUERIES" -min-chars 0 >/dev/null
fi
if [ ! -s "$WORK/shard-0.idx" ] || [ "$ARTICLES" -nt "$WORK/shard-0.idx" ] ||
	[ search/search.go -nt "$WORK/shard-0.idx" ] ||
	[ "$(ls "$WORK"/shard-*.idx | wc -l)" -ne "$SHARDS" ]; then
	rm -f "$WORK"/shard-*.idx
	"$BIN/indexer" -in "$ARTICLES" -out "$WORK" -shards "$SHARDS"
fi

PIDS=()
PORTS=()
start_cluster() { # extra searchagg flags...
	local spec="" i=0 cpus
	IFS=, read -ra cpus <<<"$SHARD_CPUS"
	for ((s = 0; s < SHARDS; s++)); do
		local reps=""
		for ((r = 0; r < REPLICAS; r++)); do
			local port=$((8100 + 10 * s + r))
			GOMAXPROCS=1 pin "${cpus[$((i % ${#cpus[@]}))]}" "$BIN/searchd" -index "$WORK/shard-$s.idx" -shard "$s" -replica "$r" \
				-workers 1 -addr "127.0.0.1:$port" >"$WORK/logs/searchd-$s-$r.log" 2>&1 &
			PIDS+=($!)
			PORTS+=("$port")
			echo "$!" >"$WORK/searchd-$s-$r.pid"
			reps+="${reps:+,}127.0.0.1:$port"
			i=$((i + 1))
		done
		spec+="${spec:+;}$reps"
	done
	# Every replica must answer by itself before the aggregator starts: through
	# the aggregator, a missing replica is hidden by its partner.
	for i in "${!PIDS[@]}"; do
		for _ in $(seq 1 600); do
			kill -0 "${PIDS[$i]}" 2>/dev/null || { echo "a replica exited; see $WORK/logs" >&2; return 1; }
			curl -fs "http://127.0.0.1:${PORTS[$i]}/s?q=water&k=1" >/dev/null 2>&1 && continue 2
			sleep 0.1
		done
		echo "the replica on port ${PORTS[$i]} did not come up; see $WORK/logs" >&2
		return 1
	done
	# shellcheck disable=SC2086
	pin "$CLIENT_CPUS" "$BIN/searchagg" -addr "127.0.0.1:$PORT" -shards "$spec" -deadline "$DEADLINE" \
		$AGG_FLAGS "$@" >"$WORK/logs/searchagg.log" 2>&1 &
	PIDS+=($!)
	for _ in $(seq 1 100); do
		curl -fs "$URL/search?q=water" 2>/dev/null | grep -q '"complete":true' && return 0
		sleep 0.2
	done
	echo "cluster did not come up; see $WORK/logs" >&2
	return 1
}
stop_cluster() {
	kill "${PIDS[@]}" 2>/dev/null || true
	wait "${PIDS[@]}" 2>/dev/null || true
	PIDS=()
	PORTS=()
}
trap stop_cluster EXIT INT TERM

load() { # name args...: one realload run, table to the log, JSON to OUT
	local name=$1
	shift
	echo "== $name $*" | tee -a "$OUT/block-$BLOCK.log"
	pin "$CLIENT_CPUS" "$BIN/realload" -url "$URL" -queries "$QUERIES" -deadline "$DEADLINE" \
		-client-cpus "$CLIENT_CPUS" -label "$LABEL" -out "$OUT/$name.json" "$@" | tee -a "$OUT/block-$BLOCK.log"
}

phases() { # rates: "15s@25,15s@50,..."
	local p="" r
	for r in ${1//,/ }; do p+="${p:+,}$STEP@$r"; done
	echo "$p"
}

need_cap() {
	: "${CAP:?set CAP to the capacity in qps from block C}"
}

{
	echo "# $(date -u +%FT%TZ) block $BLOCK on $LABEL: $SHARDS shards x $REPLICAS replicas, client CPUs $CLIENT_CPUS, deadline $DEADLINE"
	echo "# $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2 | sed 's/^ //')"
	echo "# articles: $(wc -l <"$ARTICLES") from $ARTICLES"
} >>"$OUT/block-$BLOCK.log"

case $BLOCK in
E)
	start_cluster -coalesce=false -admit=false
	load empty-seed11 -empty -seed 11 -phases "$(phases "$EMPTY_RAMP")"
	;;
C | CA)
	admit=false name=capacity
	if [ "$BLOCK" = CA ]; then admit=true name=capacity-admit; fi
	start_cluster -admit="$admit"
	load "$name-seed11" -seed 11 -phases "$(phases "$RAMP")"
	;;
O*)
	need_cap
	seed=${BLOCK#O}
	lo=$((CAP / 2)) hi=$((CAP * 2))
	for admit in false true; do
		start_cluster -admit="$admit"
		read -r a b c <<<"$O_STEPS"
		load "overload-admit-$admit-seed$seed" -seed "$seed" -phases "$a@$lo,$b@$hi,$c@$lo"
		stop_cluster
	done
	;;
H*)
	need_cap
	seed=${BLOCK#H}
	for hedge in false true; do
		start_cluster -hedge="$hedge"
		load "hedge-$hedge-seed$seed" -seed "$seed" -phases "$H_STEP@$((CAP / 2)),$H_STEP@$((CAP * 9 / 10))"
		stop_cluster
	done
	;;
K | KQ)
	need_cap
	rate=$((CAP * 7 / 10))
	extra=() name=kill
	if [ "$BLOCK" = KQ ]; then extra=(-admit-quantile=1) name=kill-q1; fi
	for seed in 1 2 3; do
		start_cluster "${extra[@]}"
		k=${K_STEP%s}
		load "$name-seed$seed" -seed "$seed" -index-dir "$WORK" -phases "${k}s@$rate,${k}s@$rate,${k}s@$rate" \
			-at "${k}s=kill \$(cat $WORK/searchd-1-0.pid)" \
			-at "$((2 * k))s=kill \$(cat $WORK/searchd-1-1.pid)"
		stop_cluster
	done
	;;
*)
	echo "unknown block $BLOCK" >&2
	exit 2
	;;
esac
