#!/bin/sh
# Continuous audit (assignment 1594, L2). One round runs, in order, the four
# seed sweeps (RandomSweep1495, CorrectnessSweep, NullEmptySweep1555,
# NestedFieldSweep1565), the checked corpus, and the stress harness at a
# 1 GB heap with spilling on. One JVM of at most AUDIT_HEAP per sweep, the
# newest green main (the caller checks it out; AUDIT_COMMIT records it).
#
#   audit.sh [rounds]        # default: round after round, AUDIT_ONCE=1 for one
#
# Env: AUDIT_DIR (default /data/opencode-state/scarlet-audit),
#      AUDIT_SEED (base seed; default: date +%s), AUDIT_SEEDS (seeds per
#      sweep; default 200), AUDIT_HEAP (default 3g),
#      AUDIT_SBT (default sbt), AUDIT_STRESS_CMD (default: make stress-nightly
#      against $AUDIT_DIR/stress-data), AUDIT_CORPUS_CMD (default: the checked
#      corpus testOnly), AUDIT_KUBECTL (default kubectl; empty to skip the
#      bench-pod pause), AUDIT_PAUSE_SEC (default 300),
#      AUDIT_WEEKLY_CMD (weekly 1593 part 1 hook; run on Sundays only).
#
# Each round writes one line to $AUDIT_DIR/rounds.log:
#   date commit seed cases agreed refused wrong errors seconds
# Wrong answers, errors and hangs are saved with their seed and SQL under
# the round folder and deduped into $AUDIT_DIR/failures.md: the same
# failure is reported once. A new failure is reported at the top of the
# lead note in notes by hand, with the command that repeats it.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
AUDIT_DIR=${AUDIT_DIR:-/data/opencode-state/scarlet-audit}
AUDIT_HEAP=${AUDIT_HEAP:-3g}
AUDIT_SBT=${AUDIT_SBT:-sbt}
AUDIT_SEEDS=${AUDIT_SEEDS:-200}
AUDIT_PAUSE_SEC=${AUDIT_PAUSE_SEC:-300}
KUBECTL=${AUDIT_KUBECTL-kubectl}
ROUNDS=${1:-}
if [ -n "${AUDIT_ONCE:-}" ]; then ROUNDS=1; fi
COMMIT=${AUDIT_COMMIT:-$(git rev-parse --short HEAD 2>/dev/null || echo unknown)}
mkdir -p "$AUDIT_DIR/rounds" "$AUDIT_DIR/failures"

counts_from_checkpoint() {
  # Print "cases agreed refused wrong errors" for a tab-separated
  # checkpoint whose third field is the status.
  awk -F '\t' '
    NF >= 3 && $1 ~ /^[0-9]+$/ {
      total++
      if ($3 == "Agreed") agreed++
      else if ($3 == "Refused") refused++
      else if ($3 == "Wrong") wrong++
      else errors++
    }
    END { printf "%d %d %d %d %d\n", total + 0, agreed + 0, refused + 0, wrong + 0, errors + 0 }
  ' "$1"
}

record_failure() {
  # $1: round dir, $2: failure line (seed and SQL included by the sweep).
  key=$(printf '%s' "$2" | tr -cd 'A-Za-z0-9' | tr 'A-Z' 'a-z')
  if [ -f "$AUDIT_DIR/failures/seen" ] && grep -qF "$key" "$AUDIT_DIR/failures/seen"; then
    return 0
  fi
  printf '%s\n' "$key" >> "$AUDIT_DIR/failures/seen"
  {
    echo "## $COMMIT $ROUND_SEED $DATE"
    echo
    echo "$2"
    echo
    echo "Round: $1"
    echo
  } >> "$AUDIT_DIR/failures.md"
}

bench_pod_exists() {
  [ -n "$KUBECTL" ] && "$KUBECTL" get pods -n bench --no-headers 2>/dev/null | grep -q .
}

run_round() {
  ROUND_SEED=${AUDIT_SEED:-$(date +%s)}
  DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  round="$AUDIT_DIR/rounds/$COMMIT-$ROUND_SEED-$ROUND_N"
  mkdir -p "$round"
  start=$(date +%s)
  cases=0; agreed=0; refused=0; wrong=0; errors=0
  for sweep in RandomSweep1495 CorrectnessSweep NullEmptySweep1555 NestedFieldSweep1565; do
    checkpoint="$round/$sweep.tsv"
    from=$ROUND_SEED
    until=$((ROUND_SEED + AUDIT_SEEDS - 1))
    set +e
    "$AUDIT_SBT" -J-Xmx"$AUDIT_HEAP" -batch \
      "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.$sweep $from $until $checkpoint" \
      > "$round/$sweep.log" 2>&1
    set -e
    # Failure lines the sweeps print themselves; hangs show as no checkpoint.
    grep -hE ' (WRONG|ERROR) ' "$round/$sweep.log" 2>/dev/null | while IFS= read -r line; do
      record_failure "$round" "$line"
    done || true
    if [ -f "$checkpoint" ]; then
      set -- $(counts_from_checkpoint "$checkpoint")
      cases=$((cases + $1)); agreed=$((agreed + $2)); refused=$((refused + $3))
      wrong=$((wrong + $4)); errors=$((errors + $5))
    else
      echo "no checkpoint for $sweep (hang or crash)" >> "$round/summary.txt"
      errors=$((errors + 1))
    fi
  done
  # Checked corpus: one fixed set, counted from the test report.
  set +e
  if [ -n "${AUDIT_CORPUS_CMD:-}" ]; then
    ${AUDIT_CORPUS_CMD} > "$round/corpus.log" 2>&1
  else
    "$AUDIT_SBT" -J-Xmx"$AUDIT_HEAP" -batch \
      "scarlet-tests/testOnly com.ewoodbury.scarlet.sql.TestCheckedQueryCorpus" \
      > "$round/corpus.log" 2>&1
  fi
  corpus_rc=$?
  set -e
  echo "corpus exit=$corpus_rc" >> "$round/summary.txt"
  grep -h 'Tests: succeeded' "$round/corpus.log" >> "$round/summary.txt" || true
  # Stress harness at 1 GB, spilling on (the default since #2140).
  if [ "${AUDIT_STRESS:-1}" != "0" ]; then
    set +e
    ${AUDIT_STRESS_CMD:-make stress-nightly STRESS_DATA_DIR=$AUDIT_DIR/stress-data} \
      > "$round/stress.log" 2>&1
    echo "stress exit=$?" >> "$round/summary.txt"
    set -e
  fi
  # Weekly 1593 part 1 (2.3 billion rows), Sundays only, when a hook is set.
  if [ "${AUDIT_WEEKLY:-}" != "0" ] && [ -n "${AUDIT_WEEKLY_CMD:-}" ] && [ "$(date +%u)" = 7 ]; then
    set +e
    ${AUDIT_WEEKLY_CMD} > "$round/weekly.log" 2>&1
    echo "weekly exit=$?" >> "$round/summary.txt"
    set -e
  fi
  seconds=$(( $(date +%s) - start ))
  printf '%s %s %s %d %d %d %d %d %d\n' "$DATE" "$COMMIT" "$ROUND_SEED" \
    "$cases" "$agreed" "$refused" "$wrong" "$errors" "$seconds" >> "$AUDIT_DIR/rounds.log"
}

ROUND_N=1
while [ -z "$ROUNDS" ] || [ "$ROUND_N" -le "$ROUNDS" ]; do
  run_round
  ROUND_N=$((ROUND_N + 1))
  if [ -n "$ROUNDS" ] && [ "$ROUND_N" -gt "$ROUNDS" ]; then break; fi
  # Stop between rounds while a benchmark pod exists in namespace bench.
  while bench_pod_exists; do
    echo "audit: bench pod running, waiting $AUDIT_PAUSE_SEC s"
    sleep "$AUDIT_PAUSE_SEC"
  done
done
