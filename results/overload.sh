#!/bin/sh
# Overload, ablation and hedge-delay runs, in blocks of under 10 minutes each.
# Usage: sh results/overload.sh BLOCK    (BLOCK = N1 N2 N3 O1 O2 F C M K1 K2 KO)
# Writes results/laptop/<tag>-seed<N>.json and one log per block.
# Every number in these files is from a simulated cluster on one machine.
#
# Run order and expected time (from a timed check with short traces; a run of
# the 26 s overload trace takes about 40 s with warm-up, a 40 s original-model
# run about 45 s): N1 N2 N3 about 6.5 min each, O1 7, O2 3.5, F 6, C 8, M 4,
# K1 6, K2 3, KO 4; about 65 min in all, plus about 30 s per block to build
# the bench in a fresh container. Blocks are independent; any order works.
set -e
cd "$(dirname "$0")/.."
OUT=${OUT:-results/laptop}
B=${B:-/tmp/bench}
# EXTRA is appended to every run; only for a quick check of the script,
# e.g. OUT=/tmp/smoke EXTRA="-phases 2s@10" sh results/overload.sh O1
EXTRA=${EXTRA:-}
mkdir -p $OUT
[ -x $B ] || go build -o $B ./cmd/bench
LOG=$OUT/block-$1.log
run() { echo "== $*" >> $LOG; $B "$@" $EXTRA -out $OUT >> $LOG 2>&1; }

# Queueing model calibrated for overload (docs/EXPERIMENTS.md, "Overload"): 16 shards x 3
# replicas, 2 workers each, median service 120 ms, deadline 1 s, distinct
# queries, 22 -> 90 -> 22 qps (about half, then twice, the capacity).
Q="-uniform -shards 16 -workers 2 -max-missing 1 -outage-rate 0 -median 120ms -deadline 1s"
P="-phases 6s@22,10s@90,10s@22"
# Original model, short sensitivity setup (as results/s-budget-*).
S="-dur 40s -burst-at 15s -burst-len 10s"

case "$1" in
# (a) original model, nominal, all default experiments (about 7 min per seed)
N1) run -seed 1 -tag nominal ;;
N2) run -seed 2 -tag nominal ;;
N3) run -seed 3 -tag nominal ;;
# (b) queueing model under overload, with the protection ablations
O1) for s in 1 2; do run -seed $s $Q $P -max-concurrency 18 -exp baseline,combined,admit,nofailover,protect -tag overload; done ;;
O2) run -seed 3 $Q $P -max-concurrency 18 -exp baseline,combined,admit,nofailover,protect -tag overload ;;
# (c) queueing model, no faults, constant half load
F) for s in 1 2 3; do run -seed $s $Q -phases 26s@22 -hang 0 -err 0 -slow 0 -max-concurrency 18 -exp baseline,combined,protect -tag nofault; done ;;
# queue cap sweep: admission must also beat a short queue
C) for s in 1 2 3; do for c in 4 8; do run -seed $s $Q $P -max-concurrency $c -exp combined,protect -tag overload-cap$c; done; done ;;
# admission signal: per-replica window mean instead of the default minimum
M) for s in 1 2 3; do run -seed $s $Q $P -max-concurrency 18 -admit-mean -exp admit,protect -tag overload-mean; done ;;
# hedge delay with censored primaries (-km), budgets 5% and 7.5%, original model
K1) for s in 1 2; do for b in 0.05 0.075; do
      run -seed $s $S -exp combined -budget $b -tag k-budget-$b
      run -seed $s $S -exp combined -budget $b -km -tag k-budget-$b-km
    done; done ;;
K2) for b in 0.05 0.075; do
      run -seed 3 $S -exp combined -budget $b -tag k-budget-$b
      run -seed 3 $S -exp combined -budget $b -km -tag k-budget-$b-km
    done ;;
# the same budgets under overload, with protection
KO) for s in 1 2 3; do for b in 0.05 0.075; do
      run -seed $s $Q $P -max-concurrency 18 -exp protect -budget $b -km -tag overload-budget-$b-km
    done; done ;;
*) echo "unknown block $1" >&2; exit 2 ;;
esac
echo "BLOCK $1 DONE" >> $LOG
