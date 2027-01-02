#!/bin/sh
# Scorer and interference checks. No cluster and no sbt.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

row() {
  name=$1
  ms=$2
  status=$3
  printf '%s\t%s\t%s\t%s\th\t%s\t1\t0\t1\t0\t0\n' "$name" "$ms" "$ms" "$ms" "$status"
}

# A full ranked row with a processPeakKb value (field 11). Fields 12 and 13
# are queryHeapKb and duckPeakKb.
peak_row() {
  printf '%s\t%s\t%s\t%s\th\t%s\t1\t0\t1\t0\t0\t%s\t0\t0\n' "$1" "$2" "$2" "$2" "$3" "$4"
}

mismatch_row() {
  printf '%s\t\t\t\tgroup and aggregate\tmismatch different\t\t\t\t\t\n' "$1"
}

unsupported_row() {
  printf '%s\t\t\t\tgroup and aggregate\tunsupported overflow\t\t\t\t\t\n' "$1"
}

refused_row() {
  printf '%s\t\t\t\th\trefused decimal value does not fit precision 18\t\t\t\t\t\n' "$1"
}

unexpected_row() {
  printf '%s\t\t\t\th\tunsupported IllegalArgumentException: something else\t\t\t\t\t\n' "$1"
}

score() {
  out=$1
  mode=$2
  part=$3
  query=$4
  expect=$5
  same=$6
  set +e
  awk -f "$HERE/score.awk" \
    -v out="$out" \
    -v mode="$mode" \
    -v part="$part" \
    -v query="$query" \
    -v known="$HERE/known-mismatch.txt" \
    -v expect="$expect" \
    -v same="$same" \
    -v crash="$out/crash.txt" \
    > "$out/decision.txt" 2> "$out/score.err"
  rc=$?
  set -e
  printf '%s\n' "$rc"
}

fail() {
  echo "FAIL $1" >&2
  if [ -f "$2" ]; then
    cat "$2" >&2
  fi
  exit 1
}

# The bug: progress rows between the ranked tables reuse Q10-Q22.
# The old parser kept the TPC-H label and counted them again.
poison() {
  dest=$1
  {
    row Q10 1.0 match
    row Q1 1.0 match
    echo "RANKED TPC-H"
    echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
    row Q1 100.0 match
    row Q10 200.0 match
    echo "SUITE click"
    row Q10 1.0 match
    row Q32 9.0 match
    echo "RANKED ClickBench"
    echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
    row Q10 10.0 match
    mismatch_row Q32
  } > "$dest"
}

legacy_q10() {
  awk -F '\t' '
    {
      n = split($0, f, "\t")
      if ($0 ~ /^RANKED /) { split($0, h, " "); suite = h[2]; next }
      if (suite == "") next
      if (f[1] == "query") next
      if (n < 6 || f[1] !~ /^Q[0-9][0-9]*$/) next
      if (suite == "TPC-H" && f[1] == "Q10") value = f[2]
    }
    END { print value + 0 }
  ' "$1"
}

mkdir -p "$TMP/double"
poison "$TMP/double/base1.log"
cp "$TMP/double/base1.log" "$TMP/double/head1.log"
cp "$TMP/double/base1.log" "$TMP/double/base2.log"
cp "$TMP/double/base1.log" "$TMP/double/head2.log"
cat > "$TMP/double/expect.txt" <<'EOF'
TPC-H Q1
TPC-H Q10
ClickBench Q10
ClickBench Q32
EOF
: > "$TMP/double/crash.txt"
rc=$(score "$TMP/double" full all "" "$TMP/double/expect.txt" 0)
if [ "$rc" -ne 0 ]; then
  fail "double-count fixture should pass" "$TMP/double/decision.txt"
fi
got=$(awk -F '\t' '$1=="noise" && $2=="TPC-H" && $3=="Q10" { print $4 }' "$TMP/double/decision.txt")
if [ "$got" != "200.0" ]; then
  fail "TPC-H Q10 was $got, the progress row leaked into the table" "$TMP/double/decision.txt"
fi
if awk -F '\t' '$2=="TPC-H" && $3=="Q32"' "$TMP/double/decision.txt" | grep -q .; then
  fail "ClickBench Q32 was scored as TPC-H" "$TMP/double/decision.txt"
fi
legacy=$(legacy_q10 "$TMP/double/base1.log")
if [ "$legacy" = "200" ]; then
  fail "legacy parser no longer reproduces the double-count bug" "$TMP/double/base1.log"
fi
echo "double-count fixture ok (legacy would have kept $legacy)"

mkdir -p "$TMP/dup"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q1 100.0 match
  row Q1 110.0 match
} > "$TMP/dup/base1.log"
cp "$TMP/dup/base1.log" "$TMP/dup/head1.log"
cp "$TMP/dup/base1.log" "$TMP/dup/base2.log"
cp "$TMP/dup/base1.log" "$TMP/dup/head2.log"
echo "TPC-H Q1" > "$TMP/dup/expect.txt"
: > "$TMP/dup/crash.txt"
rc=$(score "$TMP/dup" full tpch "" "$TMP/dup/expect.txt" 0)
if [ "$rc" -ne 3 ]; then
  fail "duplicate Q1 exited $rc" "$TMP/dup/decision.txt"
fi
echo "duplicate query exits 3"

mkdir -p "$TMP/newmm"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q2 40.0 match
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  mismatch_row Q32
} > "$TMP/newmm/base1.log"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  mismatch_row Q2
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  mismatch_row Q32
} > "$TMP/newmm/head1.log"
echo "TPC-H Q2" > "$TMP/newmm/expect.txt"
echo "ClickBench Q32" >> "$TMP/newmm/expect.txt"
: > "$TMP/newmm/crash.txt"
rc=$(score "$TMP/newmm" check all "" "$TMP/newmm/expect.txt" 0)
if [ "$rc" -ne 3 ]; then
  fail "new Q2 mismatch exited $rc" "$TMP/newmm/decision.txt"
fi
if ! grep -q 'new mismatch TPC-H Q2' "$TMP/newmm/score.err"; then
  fail "new mismatch did not name TPC-H Q2" "$TMP/newmm/score.err"
fi
echo "new mismatch exits 3 and keeps the known ClickBench Q32"

mkdir -p "$TMP/known"
{
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  mismatch_row Q32
} > "$TMP/known/base1.log"
echo "ClickBench Q32" > "$TMP/known/expect.txt"
: > "$TMP/known/crash.txt"
rc=$(score "$TMP/known" check click "" "$TMP/known/expect.txt" 1)
if [ "$rc" -ne 0 ]; then
  fail "known ClickBench Q32 mismatch exited $rc" "$TMP/known/decision.txt"
fi
echo "known mismatch is allowed"

mkdir -p "$TMP/empty"
: > "$TMP/empty/base1.log"
: > "$TMP/empty/head1.log"
: > "$TMP/empty/base2.log"
: > "$TMP/empty/head2.log"
: > "$TMP/empty/crash.txt"
rc=$(score "$TMP/empty" full all "" "" 0)
if [ "$rc" -ne 4 ]; then
  fail "empty logs exited $rc" "$TMP/empty/decision.txt"
fi
echo "empty result exits 4"

mkdir -p "$TMP/crash"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q1 10.0 match
} > "$TMP/crash/base1.log"
cp "$TMP/crash/base1.log" "$TMP/crash/head1.log"
cp "$TMP/crash/base1.log" "$TMP/crash/base2.log"
cp "$TMP/crash/base1.log" "$TMP/crash/head2.log"
echo "TPC-H Q1" > "$TMP/crash/expect.txt"
echo "base1 1" > "$TMP/crash/crash.txt"
rc=$(score "$TMP/crash" full tpch Q1 "$TMP/crash/expect.txt" 0)
if [ "$rc" -ne 3 ]; then
  fail "crash file exited $rc" "$TMP/crash/decision.txt"
fi
echo "crash exits 3"

mkdir -p "$TMP/all"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  i=1
  while [ "$i" -le 22 ]; do
    row "Q$i" 100.0 match
    i=$((i + 1))
  done
  echo "SUITE click"
  row Q10 1.0 match
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  i=0
  while [ "$i" -le 42 ]; do
    row "$(printf 'Q%02d' "$i")" 50.0 match
    i=$((i + 1))
  done
} > "$TMP/all/base1.log"
cp "$TMP/all/base1.log" "$TMP/all/head1.log"
cp "$TMP/all/base1.log" "$TMP/all/base2.log"
cp "$TMP/all/base1.log" "$TMP/all/head2.log"
: > "$TMP/all/crash.txt"
rc=$(score "$TMP/all" full all "" "" 0)
if [ "$rc" -ne 0 ]; then
  fail "65 queries exited $rc" "$TMP/all/decision.txt"
fi
summary=$(awk '$1=="SUMMARY" { print }' "$TMP/all/decision.txt")
case $summary in
  *"scored=65"*|*"scored=64"*"known=1"*) ;;
  *) fail "expected 65 queries once: $summary" "$TMP/all/decision.txt" ;;
esac
# Q32 is numeric here, so it is scored rather than a known mismatch.
rows=$(awk -F '\t' '$2=="TPC-H" && $3=="Q10" { c++ } $2=="ClickBench" && $3=="Q10" { c++ } END { print c+0 }' "$TMP/all/decision.txt")
if [ "$rows" -ne 2 ]; then
  fail "Q10 should appear once per suite, got $rows" "$TMP/all/decision.txt"
fi
echo "65 queries once, and the between-table Q10 did not collide"

mkdir -p "$TMP/miss"
cp "$TMP/all/base1.log" "$TMP/miss/base1.log"
awk '!(NR>1 && $1=="Q22")' "$TMP/miss/base1.log" > "$TMP/miss/cut.log"
# Drop the ranked TPC-H Q22 row only. Keep it simple: rebuild without Q22.
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  i=1
  while [ "$i" -le 21 ]; do
    row "Q$i" 100.0 match
    i=$((i + 1))
  done
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  i=0
  while [ "$i" -le 42 ]; do
    row "$(printf 'Q%02d' "$i")" 50.0 match
    i=$((i + 1))
  done
} > "$TMP/miss/base1.log"
cp "$TMP/miss/base1.log" "$TMP/miss/head1.log"
cp "$TMP/miss/base1.log" "$TMP/miss/base2.log"
cp "$TMP/miss/base1.log" "$TMP/miss/head2.log"
: > "$TMP/miss/crash.txt"
rc=$(score "$TMP/miss" full all "" "" 0)
if [ "$rc" -ne 3 ]; then
  fail "missing Q22 exited $rc" "$TMP/miss/decision.txt"
fi
echo "missing query exits 3"

mkdir -p "$TMP/unsup"
{
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  unsupported_row Q15
} > "$TMP/unsup/base1.log"
cp "$TMP/unsup/base1.log" "$TMP/unsup/head1.log"
cp "$TMP/unsup/base1.log" "$TMP/unsup/base2.log"
cp "$TMP/unsup/base1.log" "$TMP/unsup/head2.log"
: > "$TMP/unsup/crash.txt"
rc=$(score "$TMP/unsup" full click Q15 "" 0)
if [ "$rc" -ne 0 ]; then
  fail "standing unsupported exited $rc" "$TMP/unsup/decision.txt"
fi
if ! grep -q '^unsupported	ClickBench	Q15' "$TMP/unsup/decision.txt"; then
  fail "standing unsupported was not reported" "$TMP/unsup/decision.txt"
fi
echo "standing unsupported does not fail"

mkdir -p "$TMP/alone"
{
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  unsupported_row Q15
  mismatch_row Q32
} > "$TMP/alone/base1.log"
printf 'ClickBench Q15
ClickBench Q32
' > "$TMP/alone/expect.txt"
: > "$TMP/alone/crash.txt"
rc=$(score "$TMP/alone" check click "" "$TMP/alone/expect.txt" 1)
if [ "$rc" -ne 3 ]; then
  fail "unsupported on a commit checked alone exited $rc" "$TMP/alone/decision.txt"
fi
echo "unsupported on a commit checked alone exits 3"

mkdir -p "$TMP/regressed"
{
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q15 10.0 match
} > "$TMP/regressed/base1.log"
{
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  unsupported_row Q15
} > "$TMP/regressed/head1.log"
: > "$TMP/regressed/crash.txt"
rc=$(score "$TMP/regressed" check click Q15 "" 0)
if [ "$rc" -ne 3 ]; then
  fail "head unsupported exited $rc" "$TMP/regressed/decision.txt"
fi
echo "head becoming unsupported exits 3"

mkdir -p "$TMP/fixed"
{
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  unsupported_row Q15
} > "$TMP/fixed/base1.log"
{
  echo "RANKED ClickBench"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q15 10.0 match
} > "$TMP/fixed/head1.log"
: > "$TMP/fixed/crash.txt"
rc=$(score "$TMP/fixed" check click Q15 "" 0)
if [ "$rc" -ne 0 ]; then
  fail "fixed unsupported exited $rc" "$TMP/fixed/decision.txt"
fi
if ! grep -q '^ok	ClickBench	Q15' "$TMP/fixed/decision.txt"; then
  fail "fixed unsupported was not ok" "$TMP/fixed/decision.txt"
fi
echo "base unsupported and head match is ok"

mkdir -p "$TMP/sf10"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  row Q1 100.0 match
  row Q2 100.0 match
} > "$TMP/sf10/base1.log"
cp "$TMP/sf10/base1.log" "$TMP/sf10/head1.log"
cp "$TMP/sf10/base1.log" "$TMP/sf10/base2.log"
cp "$TMP/sf10/base1.log" "$TMP/sf10/head2.log"
printf 'TPC-H Q1\nTPC-H Q2\n' > "$TMP/sf10/expect.txt"
: > "$TMP/sf10/crash.txt"
rc=$(score "$TMP/sf10" full tpch-sf10 "Q1,Q2" "$TMP/sf10/expect.txt" 0)
if [ "$rc" -ne 0 ]; then
  fail "SF10 Q1 match exited $rc" "$TMP/sf10/decision.txt"
fi
grep -q '^noise	TPC-H	Q1' "$TMP/sf10/decision.txt" || fail "Q1 was not timed" "$TMP/sf10/decision.txt"
grep -q '^noise	TPC-H	Q2' "$TMP/sf10/decision.txt" || fail "Q2 was not timed as usual" "$TMP/sf10/decision.txt"
grep -q 'refused=0' "$TMP/sf10/decision.txt" || fail "refused was counted" "$TMP/sf10/decision.txt"
echo "tpch-sf10 Q1 is timed and scored like every other query"

mkdir -p "$TMP/sf10all"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  i=1
  while [ "$i" -le 22 ]; do
    row "Q$i" 100.0 match
    i=$((i + 1))
  done
} > "$TMP/sf10all/base1.log"
cp "$TMP/sf10all/base1.log" "$TMP/sf10all/head1.log"
cp "$TMP/sf10all/base1.log" "$TMP/sf10all/base2.log"
cp "$TMP/sf10all/base1.log" "$TMP/sf10all/head2.log"
: > "$TMP/sf10all/crash.txt"
rc=$(score "$TMP/sf10all" full tpch-sf10 "" "" 0)
if [ "$rc" -ne 0 ]; then
  fail "full tpch-sf10 set exited $rc" "$TMP/sf10all/decision.txt"
fi
grep -q 'scored=22' "$TMP/sf10all/decision.txt" || fail "full tpch-sf10 set did not score all 22 queries" "$TMP/sf10all/decision.txt"
echo "tpch-sf10 scores all 22 queries, Q1 included"

mkdir -p "$TMP/sf10bad"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  unexpected_row Q1
  row Q2 100.0 match
} > "$TMP/sf10bad/base1.log"
cp "$TMP/sf10bad/base1.log" "$TMP/sf10bad/head1.log"
cp "$TMP/sf10bad/base1.log" "$TMP/sf10bad/base2.log"
cp "$TMP/sf10bad/base1.log" "$TMP/sf10bad/head2.log"
printf 'TPC-H Q1\nTPC-H Q2\n' > "$TMP/sf10bad/expect.txt"
: > "$TMP/sf10bad/crash.txt"
rc=$(score "$TMP/sf10bad" full tpch-sf10 "Q1,Q2" "$TMP/sf10bad/expect.txt" 0)
if [ "$rc" -ne 3 ]; then
  fail "unexpected SF10 Q1 failure exited $rc" "$TMP/sf10bad/decision.txt"
fi
echo "an unexpected SF10 Q1 failure exits 3"

mkdir -p "$TMP/sf10mm"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  mismatch_row Q1
  row Q2 100.0 match
} > "$TMP/sf10mm/base1.log"
cp "$TMP/sf10mm/base1.log" "$TMP/sf10mm/head1.log"
cp "$TMP/sf10mm/base1.log" "$TMP/sf10mm/base2.log"
cp "$TMP/sf10mm/base1.log" "$TMP/sf10mm/head2.log"
printf 'TPC-H Q1\nTPC-H Q2\n' > "$TMP/sf10mm/expect.txt"
: > "$TMP/sf10mm/crash.txt"
rc=$(score "$TMP/sf10mm" full tpch-sf10 "Q1,Q2" "$TMP/sf10mm/expect.txt" 0)
if [ "$rc" -ne 3 ]; then
  fail "SF10 Q1 mismatch exited $rc" "$TMP/sf10mm/decision.txt"
fi
echo "an SF10 Q1 mismatch exits 3"

mkdir -p "$TMP/sf1refused"
{
  echo "RANKED TPC-H"
  echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status"
  refused_row Q1
} > "$TMP/sf1refused/base1.log"
cp "$TMP/sf1refused/base1.log" "$TMP/sf1refused/head1.log"
cp "$TMP/sf1refused/base1.log" "$TMP/sf1refused/base2.log"
cp "$TMP/sf1refused/base1.log" "$TMP/sf1refused/head2.log"
: > "$TMP/sf1refused/crash.txt"
rc=$(score "$TMP/sf1refused" full tpch Q1 "" 0)
if [ "$rc" -ne 3 ]; then
  fail "refused row at SF1 exited $rc" "$TMP/sf1refused/decision.txt"
fi
echo "a refused row fails at SF1 too"

peak_fixture() {
  dest=$1
  base=$2
  head=$3
  {
    echo "RANKED TPC-H"
    echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status	cores	gcPct	allocMb	gcPauses	maxGcMs	processPeakKb	queryHeapKb	duckPeakKb"
    peak_row Q1 100.0 match "$base"
  } > "$dest/base1.log"
  {
    echo "RANKED TPC-H"
    echo "query	scarlet_p50_ms	duckdb_p50_ms	ratio	hypothesis	status	cores	gcPct	allocMb	gcPauses	maxGcMs	processPeakKb	queryHeapKb	duckPeakKb"
    peak_row Q1 100.0 match "$head"
  } > "$dest/head1.log"
  echo "TPC-H Q1" > "$dest/expect.txt"
  : > "$dest/crash.txt"
}

mkdir -p "$TMP/peakhot"
peak_fixture "$TMP/peakhot" 100000 130000
rc=$(score "$TMP/peakhot" check tpch "" "$TMP/peakhot/expect.txt" 0)
if [ "$rc" -ne 3 ]; then
  fail "peak regression exited $rc" "$TMP/peakhot/decision.txt"
fi
if ! grep -q 'peak regression TPC-H Q1 baseline 100000 KiB new 130000 KiB' "$TMP/peakhot/score.err"; then
  fail "peak regression did not name the query, baseline and new peak" "$TMP/peakhot/score.err"
fi
if ! grep -q '^peak-regression' "$TMP/peakhot/decision.txt"; then
  fail "peak regression was not emitted as a verdict" "$TMP/peakhot/decision.txt"
fi
echo "peak regression exits 3 and names query, baseline and new peak"

rc=0
awk -f "$HERE/score.awk" -v out="$TMP/peakhot" -v mode=check -v part=tpch -v query="" \
  -v known="$HERE/known-mismatch.txt" -v expect="$TMP/peakhot/expect.txt" -v same=0 -v crash="" \
  -v peaks=off > "$TMP/peakhot/off.txt" 2>&1 || rc=$?
if [ "$rc" -ne 0 ] || grep -q '^peak-regression' "$TMP/peakhot/off.txt"; then
  fail "a check of answers alone judged peak memory, exit $rc" "$TMP/peakhot/off.txt"
fi
echo "a check of answers alone does not judge peak memory"

mkdir -p "$TMP/peakfloor"
peak_fixture "$TMP/peakfloor" 10000 12000
rc=$(score "$TMP/peakfloor" check tpch "" "$TMP/peakfloor/expect.txt" 0)
if [ "$rc" -ne 0 ]; then
  fail "small-query peak over the floor-free percentage exited $rc" "$TMP/peakfloor/decision.txt"
fi
echo "peak under the 16 MiB floor does not fail"

mkdir -p "$TMP/peakok"
peak_fixture "$TMP/peakok" 100000 105000
rc=$(score "$TMP/peakok" check tpch "" "$TMP/peakok/expect.txt" 0)
if [ "$rc" -ne 0 ]; then
  fail "peak within 10% exited $rc" "$TMP/peakok/decision.txt"
fi
echo "peak within 10% passes"

sh "$HERE/interference.sh" selftest

echo "all scorer checks passed"
