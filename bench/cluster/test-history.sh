#!/bin/sh
# History and report checks with fake result folders and a fake gh.
# No cluster, no network, no sbt.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

fail() {
  echo "FAIL $1" >&2
  exit 1
}

# Fake gh: logs every call, answers `issue list` from $GH_ISSUES_FILE, and
# appends a new issue JSON when `issue create` runs.
mkdir -p "$TMP/bin"
cat > "$TMP/bin/gh" <<'EOF'
#!/bin/sh
printf '%s\n' "$*" >> "$GH_LOG"
case "$1 $2" in
  "issue list")
    cat "$GH_ISSUES_FILE"
    ;;
  "issue create")
    n=$(awk 'END { print NR + 1 }' "$GH_ISSUES_FILE" 2>/dev/null || echo 1)
    printf '  {\n    "number": %s,\n    "title": "%s"\n  }\n' "$n" "$4" >> "$GH_ISSUES_FILE.tmp"
    printf '[\n' > "$GH_ISSUES_FILE.new"
    cat "$GH_ISSUES_FILE" >> "$GH_ISSUES_FILE.new"
    cat "$GH_ISSUES_FILE.tmp" >> "$GH_ISSUES_FILE.new"
    printf ']\n' >> "$GH_ISSUES_FILE.new"
    mv "$GH_ISSUES_FILE.new" "$GH_ISSUES_FILE"
    rm -f "$GH_ISSUES_FILE.tmp"
    ;;
  "issue comment")
    ;;
  *)
    echo "fake gh: unexpected $*" >&2
    exit 1
    ;;
esac
EOF
chmod +x "$TMP/bin/gh"
export PATH="$TMP/bin:$PATH"
export GH_LOG="$TMP/gh.log"
export GH_ISSUES_FILE="$TMP/issues.json"
printf '[]\n' > "$GH_ISSUES_FILE"

row() {
  printf '%s\t%s\t%s\t%s\th\t%s\t1\t0\t1\t0\t0\n' "$1" "$2" "$3" "$2" "$4"
}

make_folder() {
  dir=$1
  code=$2
  mkdir -p "$dir"
  {
    printf 'head=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n'
    printf 'base=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n'
  } > "$dir/meta.txt"
  printf 'mode=full\npart=all\n' > "$dir/timings.txt"
  printf '# table\n' > "$dir/table.md"
  printf '%s\n' "$code" > "$dir/exit_code"
}

# A slowdown night: head is past base on TPC-H Q1, noise on ClickBench Q00.
make_folder "$TMP/slow" 0
{
  printf 'slower\tTPC-H\tQ1\t100.0\t100.0\t120.0\t120.0\n'
  printf 'noise\tClickBench\tQ00\t50.0\t50.0\t50.0\t50.0\n'
  printf 'SUMMARY scored=2 faster=0 slower=1 noise=1\n'
} > "$TMP/slow/decision.txt"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q1 120.0 10.0 match
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q00 50.0 5.0 match
} > "$TMP/slow/head1.log"
cp "$TMP/slow/head1.log" "$TMP/slow/head2.log"

HISTORY_FILE="$TMP/history.jsonl"
export HIST_DATE=2027-01-01T10:00:00Z
sh "$HERE/history.sh" record "$TMP/slow" "$HISTORY_FILE" >/dev/null
if [ "$(wc -l < "$HISTORY_FILE" | tr -d ' ')" -ne 2 ]; then
  fail "slowdown night should record 2 history lines" "$HISTORY_FILE"
fi
if ! grep -q '"decision":"slower"' "$HISTORY_FILE"; then
  fail "slowdown history line missing"
fi
if ! grep -q '"ratio":12.000' "$HISTORY_FILE"; then
  fail "Q1 ratio should be 12.000 (120 ms over 10 ms)" "$HISTORY_FILE"
fi
if ! grep -q '"bytes_per_row":null' "$HISTORY_FILE"; then
  cat "$HISTORY_FILE" >&2
  fail "history should record bytes_per_row null when the sidecar is absent"
fi
if ! grep -q '"peak_heap_kb":null' "$HISTORY_FILE"; then
  cat "$HISTORY_FILE" >&2
  fail "history should record peak_heap_kb null when head logs omit it"
fi
if ! grep -q '"peak_pool_kb":null' "$HISTORY_FILE"; then
  cat "$HISTORY_FILE" >&2
  fail "history should record peak_pool_kb null when head logs omit it"
fi

: > "$GH_LOG"
GITHUB_STEP_SUMMARY="$TMP/summary.md" sh "$HERE/report.sh" "$TMP/slow" >/dev/null
if ! grep -q 'issue create --title Bench slowdown: TPC-H Q1' "$GH_LOG"; then
  fail "confirmed slowdown should open one issue" "$GH_LOG"
fi
if grep -q 'ClickBench Q00' "$GH_LOG"; then
  fail "noise must not open an issue" "$GH_LOG"
fi

# A second slow night for the same query adds to the open issue, it does
# not open a second one.
: > "$GH_LOG"
sh "$HERE/report.sh" "$TMP/slow" >/dev/null
if ! grep -q '^issue comment ' "$GH_LOG"; then
  fail "second night should comment on the open issue" "$GH_LOG"
fi
if grep -q 'issue create' "$GH_LOG"; then
  fail "second night must not open a duplicate issue" "$GH_LOG"
fi

# A noisy night: no slower, no mismatch, no issue.
make_folder "$TMP/noise" 0
printf 'noise\tTPC-H\tQ1\t100.0\t100.0\t100.0\t100.0\nSUMMARY scored=1 noise=1\n' > "$TMP/noise/decision.txt"
cp "$TMP/slow/head1.log" "$TMP/noise/head1.log"
cp "$TMP/slow/head1.log" "$TMP/noise/head2.log"
: > "$GH_LOG"
sh "$HERE/report.sh" "$TMP/noise" >/dev/null
if grep -q . "$GH_LOG"; then
  fail "noisy night must not call gh" "$GH_LOG"
fi

# A failed run adds no history.
make_folder "$TMP/failed" 3
printf 'mismatch\tTPC-H\tQ1\t\t\t\t\n' > "$TMP/failed/decision.txt"
before=$(wc -l < "$HISTORY_FILE" | tr -d ' ')
sh "$HERE/history.sh" record "$TMP/failed" "$HISTORY_FILE" >/dev/null
after=$(wc -l < "$HISTORY_FILE" | tr -d ' ')
if [ "$before" != "$after" ]; then
  fail "failed run added history"
fi

# A failed run is reported as one crash issue.
: > "$GH_LOG"
sh "$HERE/report.sh" "$TMP/failed" >/dev/null
if ! grep -q 'issue create --title Bench crash:' "$GH_LOG"; then
  fail "failed run should open one crash issue" "$GH_LOG"
fi

# Report over the recorded history: Q1 median ratio 12, Q00 10.
sh "$HERE/history.sh" report "$HISTORY_FILE" > "$TMP/report.txt"
if ! grep -q 'TPC-H *Q1' "$TMP/report.txt"; then
  fail "history report should list TPC-H Q1" "$TMP/report.txt"
fi
if ! grep -q 'worst 10:' "$TMP/report.txt"; then
  fail "history report should list the worst ten" "$TMP/report.txt"
fi

# Bytes for each input row, from the allocation gate's sidecar.
make_folder "$TMP/bytes" 0
printf 'noise\tTPC-H\tQ1\t100.0\t100.0\t100.0\t100.0\nSUMMARY scored=1 noise=1\n' > "$TMP/bytes/decision.txt"
cp "$TMP/slow/head1.log" "$TMP/bytes/head1.log"
cp "$TMP/slow/head1.log" "$TMP/bytes/head2.log"
printf 'TPC-H\tQ1\t4400\n' > "$TMP/bytes/bytes-per-row.tsv"
HIST_DATE=2027-01-01T12:00:00Z sh "$HERE/history.sh" record "$TMP/bytes" "$TMP/bytes-history.jsonl" >/dev/null
if ! grep -q '"bytes_per_row":4400' "$TMP/bytes-history.jsonl"; then
  cat "$TMP/bytes-history.jsonl" >&2
  fail "history should record bytes_per_row from the sidecar"
fi
if ! grep -q '"scarlet_ms":100.0' "$TMP/bytes-history.jsonl"; then
  cat "$TMP/bytes-history.jsonl" >&2
  fail "bytes sidecar should keep the speed fields"
fi

# Peak heap and pool columns from the head logs; mean of the two head passes.
make_folder "$TMP/memory" 0
printf 'noise\tTPC-H\tQ1\t100.0\t100.0\t100.0\t100.0\nSUMMARY scored=1 noise=1\n' > "$TMP/memory/decision.txt"
{
  echo "RANKED TPC-H"
  printf 'query\tscarlet_p50_ms\tduckdb_p50_ms\tratio\thypothesis\tstatus\tcores\tgcPct\tallocMb\tgcPauses\tmaxGcMs\tprocessPeakKb\tqueryHeapKb\tduckPeakKb\tqueryPoolKb\n'
  printf 'Q1\t100.0\t10.0\t10.0\tgroup and aggregate\tmatch\t1\t0\t1\t0\t0\t100000\t2048\t4096\t1024\n'
} > "$TMP/memory/head1.log"
{
  echo "RANKED TPC-H"
  printf 'query\tscarlet_p50_ms\tduckdb_p50_ms\tratio\thypothesis\tstatus\tcores\tgcPct\tallocMb\tgcPauses\tmaxGcMs\tprocessPeakKb\tqueryHeapKb\tduckPeakKb\tqueryPoolKb\n'
  printf 'Q1\t100.0\t10.0\t10.0\tgroup and aggregate\tmatch\t1\t0\t1\t0\t0\t100000\t4096\t4096\t3072\n'
} > "$TMP/memory/head2.log"
HIST_DATE=2027-01-01T13:00:00Z sh "$HERE/history.sh" record "$TMP/memory" "$TMP/memory-history.jsonl" >/dev/null
if ! grep -q '"peak_heap_kb":3072' "$TMP/memory-history.jsonl"; then
  cat "$TMP/memory-history.jsonl" >&2
  fail "history should record mean peak_heap_kb from the head logs"
fi
if ! grep -q '"peak_pool_kb":2048' "$TMP/memory-history.jsonl"; then
  cat "$TMP/memory-history.jsonl" >&2
  fail "history should record mean peak_pool_kb from the head logs"
fi

echo "all history checks passed"
