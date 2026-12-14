#!/bin/sh
cd "$(dirname "$0")/.."
B=/tmp/bench
mkdir -p results/new
for s in 1 2 3; do $B -seed $s -tag nominal -out results/new >> results/new/nominal.log 2>&1; done
S="-dur 40s -burst-at 15s -burst-len 10s"
for s in 1 2; do
  $B $S -exp baseline,combined -seed $s -tag s-nominal -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-qps30 -qps 30 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-qps80 -qps 80 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-replica-half -hang 0.00025 -err 0.00025 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-replica-2x -hang 0.001 -err 0.001 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-outage-0 -outage-rate 0 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-outage-2x -outage-rate 0.4 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-reload-3x -slow 0.15 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-burst-0 -burst-qps 0 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp baseline,combined -seed $s -tag s-burst-70 -burst-qps 70 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp combined -seed $s -tag s-budget-3 -budget 0.03 -out results/new >> results/new/sens.log 2>&1
  $B $S -exp combined -seed $s -tag s-budget-10 -budget 0.10 -out results/new >> results/new/sens.log 2>&1
done
for s in 1 2; do $B $S -exp combined -seed $s -tag s-budget-7.5 -budget 0.075 -out results/new >> results/new/sens.log 2>&1; done
echo ALLDONE >> results/new/sens.log
