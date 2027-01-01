#!/bin/sh
# Audit loop checks with a fake sbt, corpus and stress command.
# No cluster, no sbt, no network.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

fail() {
  echo "FAIL $1" >&2
  exit 1
}

# Fake sbt: for runMain sweeps, write a checkpoint with one row of each
# status and print one WRONG line; for the corpus, print a test report.
cat > "$TMP/fake-sbt" <<'EOF'
#!/bin/sh
out=""
for arg in "$@"; do
  case $arg in
    *TestCheckedQueryCorpus*) echo "Tests: succeeded 3, failed 0" ;;
    *runMain*)
      # The runMain command arrives as one quoted word; the checkpoint is
      # its last word.
      out=${arg##* }
      ;;
  esac
done
if [ -n "$out" ]; then
  printf '%s\tarea\tAgreed\t1\t1\t0\tdetail\n' 1 > "$out"
  printf '%s\tarea\tRefused\t1\t1\t0\tdetail\n' 2 >> "$out"
  printf '%s\tarea\tWrong\t1\t1\t0\tdetail\n' 3 >> "$out"
  printf '%s\tarea\tError\t1\t1\t0\tdetail\n' 4 >> "$out"
  printf '1495 WRONG seed=3 area=demo: select bad\n'
fi
EOF
chmod +x "$TMP/fake-sbt"

AUDIT_DIR="$TMP/audit" AUDIT_SBT="$TMP/fake-sbt" AUDIT_SEED=1000 AUDIT_SEEDS=4 \
  AUDIT_COMMIT=abc1234 AUDIT_ONCE=1 AUDIT_KUBECTL="" AUDIT_STRESS=0 \
  AUDIT_CORPUS_CMD="true" \
  sh "$HERE/audit.sh" > "$TMP/out.log" 2>&1

round=$(ls -d "$TMP/audit/rounds"/* | head -1)
if [ -z "$round" ]; then fail "no round folder"; fi
for sweep in RandomSweep1495 CorrectnessSweep NullEmptySweep1555 NestedFieldSweep1565; do
  if [ ! -f "$round/$sweep.tsv" ]; then fail "missing checkpoint for $sweep"; fi
done
if [ ! -f "$round/corpus.log" ]; then fail "corpus did not run"; fi
if ! grep -q 'corpus exit=0' "$round/summary.txt"; then fail "corpus exit not recorded"; fi

# One line per round: date commit seed cases agreed refused wrong errors seconds.
# 4 sweeps x (1 agreed, 1 refused, 1 wrong, 1 error).
line=$(cat "$TMP/audit/rounds.log")
set -- $line
if [ "$2" != "abc1234" ] || [ "$3" != "1000" ] || [ "$4" != "16" ] || \
   [ "$5" != "4" ] || [ "$6" != "4" ] || [ "$7" != "4" ] || [ "$8" != "4" ]; then
  fail "rounds.log line wrong: $line"
fi

# The WRONG line from each sweep is saved once in failures.md, not four times.
n=$(grep -c 'select bad' "$TMP/audit/failures.md" || true)
if [ "$n" != "1" ]; then fail "failure should be reported once, got $n"; fi

echo "all audit checks passed"
