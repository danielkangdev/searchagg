#!/usr/bin/env bash
# Failure demo: send queries to a running cluster, kill one replica of shard 1,
# then its other replica (the whole shard), and print what the answers look
# like each second: complete, partial (a shard missing), cached (an older
# complete answer), shed, or error.
#
#   scripts/local-cluster.sh &          # then, in another terminal:
#   scripts/kill-demo.sh                # kills local processes by pid file
#   MODE=compose scripts/kill-demo.sh   # after: docker compose up --build
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=${MODE:-local}
URL=${URL:-http://127.0.0.1:8080}
WORK=${WORK:-data/cluster}
KILL1_AT=${KILL1_AT:-5}   # seconds
KILL2_AT=${KILL2_AT:-12}
END_AT=${END_AT:-20}
QUERIES=(water moon "search engine" coffee "programming language" football
	volcano piano "hash function" train chess sun "tail latency" guitar)

kill_replica() { # shard replica
	if [ "$MODE" = compose ]; then
		docker compose kill "s$1r$2" >/dev/null
	else
		kill "$(cat "$WORK/searchd-$1-$2.pid")"
	fi
	echo "== killed shard $1 replica $2"
}

out=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$out"' EXIT

# Four query loops; each answer is one line in a per-second file.
for w in 1 2 3 4; do
	(
		i=$w
		while :; do
			q=${QUERIES[$((i % ${#QUERIES[@]}))]}
			i=$((i + 1))
			body=$(curl -s -m 2 -G "$URL/search" --data-urlencode "q=$q" || true)
			case $body in
			*'"stale":true'*) r=cached ;; # first: it also says "complete":true
			*'"complete":true'*) r=complete ;;
			*'"complete":false'*) r=partial ;;
			*'"shed":true'*) r=shed ;;
			*) r=error ;;
			esac
			echo "$r" >>"$out/$(date +%s)"
		done
	) &
done

start=$(date +%s)
printf '%-8s %9s %8s %7s %5s %6s\n' time complete partial cached shed error
for ((t = 1; t <= END_AT; t++)); do
	sleep 1
	f="$out/$((start + t - 1))"
	c() { grep -cx "$1" "$f" 2>/dev/null || true; }
	printf '%-8s %9s %8s %7s %5s %6s\n' "${t}s" "$(c complete)" "$(c partial)" "$(c cached)" "$(c shed)" "$(c error)"
	if [ "$t" -eq "$KILL1_AT" ]; then kill_replica 1 0; fi
	if [ "$t" -eq "$KILL2_AT" ]; then kill_replica 1 1; fi
done
echo "shard 1 is now down; restart the cluster to bring it back"
