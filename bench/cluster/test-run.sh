#!/bin/sh
# Drive run.sh with a fake JVM, a fake sampler, and a small local repository.
# No cluster, no sbt, no network. Checks the retry, early stop, correctness,
# commit lookup, and timing-program rules.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin" "$TMP/h"
cp "$HERE/run.sh" "$HERE/score.awk" "$HERE/known-mismatch.txt" "$TMP/h/"

export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
src=modules/scarlet-bench/src/test/scala/com/ewoodbury/scarlet/execution
git init -q -b main "$TMP/repo"
g() { git -C "$TMP/repo" "$@"; }
mkdir -p "$TMP/repo/$src"
echo "profile v1" > "$TMP/repo/$src/DuckDbProfile.scala"
echo "compare v1" > "$TMP/repo/$src/ProfileCompare.scala"
g add . && g commit -qm base
OLD=$(g rev-parse HEAD)
echo engine > "$TMP/repo/engine"
g add . && g commit -qm engine
ENGINE=$(g rev-parse HEAD)
g checkout -q -b feature
echo "profile v2 calls Helper.peak()" > "$TMP/repo/$src/DuckDbProfile.scala"
echo "object Helper uses Deeper" > "$TMP/repo/$src/Helper.scala"
echo "object Deeper names DuckDbProfile" > "$TMP/repo/$src/Deeper.scala"
echo "object TestOther" > "$TMP/repo/$src/TestOther.scala"
g add . && g commit -qm "new profile"
BRANCH=$(g rev-parse HEAD)
g checkout -q --detach
echo pr > "$TMP/repo/pr"
g add . && g commit -qm "pull request only"
PULL=$(g rev-parse HEAD)
g update-ref refs/pull/9/head "$PULL"
g checkout -q main

# taskset -c LIST cmd...
printf '#!/bin/sh\nshift 2\nexec "$@"\n' > "$TMP/bin/taskset"
# sbt: a classpath that names the worktree. Fails when told to.
cat > "$TMP/bin/sbt" <<'S'
#!/bin/sh
if [ -f "$T/sbt-fails-overlay" ]; then
  case $PWD in *-p*) echo "does not compile"; exit 1 ;; esac
fi
mkdir -p "$PWD/test-classes"
echo "$PWD/test-classes:$PWD/engine"
S
# java: pass number n takes its behaviour from $T/plan line n:
#   <state> <answer>   state ok|hot, answer match|mismatch|crash|<ms>|peak=<KiB>
cat > "$TMP/bin/java" <<'S'
#!/bin/sh
case $1 in -version) echo fake; exit 0 ;; esac
n=$(cat "$T/n"); n=$((n + 1)); echo "$n" > "$T/n"
answer=$(sed -n "${n}p" "$T/plan" | cut -d' ' -f2)
args=${1#@}
grep test-classes "$args" | sed "s|:.*||; s|.*/src/||; s|/test.*|| ; s|^|w$PROFILE_WARMUP |" >> "$T/ran"
echo "duckPeak=${PROFILE_DUCK_PEAK:-unset}" >> "$T/ran"
echo "sf=${PROFILE_SF:-unset}" >> "$T/ran"
echo "hits=${PROFILE_HITS:-unset}" >> "$T/ran"
echo "hits_path=${PROFILE_HITS_PATH:-unset}" >> "$T/ran"
[ "$answer" = crash ] && exit 9
if [ "${PROFILE_FIRST_RUN:-}" = "1" ]; then
  case $PROFILE_PART in tpch*) first_suite=tpch ;; *) first_suite=click ;; esac
  case $answer in *[!0-9.]*) printf 'FIRST %s %s %s  unsupported %s\n' "$first_suite" "$PROFILE_QUERY" "${PROFILE_FIRST_ENGINE:-scarlet}" "$answer" ;;
  *) printf 'FIRST %s %s %s %s ok\n' "$first_suite" "$PROFILE_QUERY" "${PROFILE_FIRST_ENGINE:-scarlet}" "$answer" ;; esac
  exit 0
fi
if [ "$PROFILE_PART" = "click-10m" ] || [ "$PROFILE_PART" = "click" ] || [ "$PROFILE_PART" = "click-100m" ]; then
  echo "RANKED ClickBench"
  query_name=Q01
else
  echo "RANKED TPC-H"
  query_name=Q1
fi
if [ "$answer" = refused ]; then printf '%s\t\t\t\th\trefused decimal value does not fit precision 18\t\t\t\t\t\n' "$query_name"
elif [ "$answer" = unsupported ]; then printf '%s\t\t\t\th\tunsupported IllegalArgumentException: something else\t\t\t\t\t\n' "$query_name"
elif [ "$answer" = mismatch ]; then printf '%s\t\t\t\th\tmismatch x\t\t\t\t\t\n' "$query_name"
else
  peak=
  case $answer in peak=*) peak=${answer#peak=}; answer=match ;; esac
  case $answer in match) ms=100.0 ;; *) ms=$answer ;; esac
  printf '%s\t%s\t100.0\t1\th\tmatch\t1\t0\t1\t0\t0\t%s\n' "$query_name" "$ms" "$peak"
fi
S
cat > "$TMP/h/interference.sh" <<'S'
#!/bin/sh
case $1 in
  siblings) echo 24-31 ;;
  sample) if [ -f "$T/never-quiet" ]; then echo hot; else echo ok; fi ;;
  watch)
    while kill -0 "$2" 2>/dev/null; do sleep 0.02; done
    state=$(sed -n "$(cat "$T/n")p" "$T/plan" | cut -d' ' -f1)
    if [ "$state" = hot ] && [ "$5" = 1 ]; then echo ABORT; fi
    echo "$state" >> "$3.x"; cat "$3.x" >> "$3"; rm "$3.x"
    [ "$state" = hot ] && [ "$5" = 1 ] && echo ABORT >> "$3"
    exit 0 ;;
  judge) echo "fake $(tr '\n' ' ' < "$2")"; grep -q hot "$2" && exit 0; exit 1 ;;
esac
S
chmod +x "$TMP/bin/"*

# go <case> <mode> <base> <head> <wanted exit> then the plan on stdin
go() {
  T="$TMP/$1"
  export T
  mkdir -p "$T/data/tpch-sf-1.0"
  for t in customer lineitem nation orders part partsupp region supplier; do
    : > "$T/data/tpch-sf-1.0/$t.parquet"
  done
  : > "$T/data/hits1m.parquet"
  echo 0 > "$T/n"
  cat > "$T/plan"
  set +e
  PATH="$TMP/bin:$PATH" BENCH_ROOT="$T" BENCH_REPO="$TMP/repo" BENCH_JAVA="$TMP/bin/java" \
    SBT="$TMP/bin/sbt" BENCH_QUIET_WAIT=0 BENCH_ID=x BENCH_MODE=$2 BENCH_BASE=$3 BENCH_HEAD=$4 \
    PROFILE_PART=tpch PROFILE_QUERY=Q1 \
    sh "$TMP/h/run.sh" > "$T/log" 2>&1
  rc=$?
  set -e
  O="$T/results/x"
  [ "$rc" -eq "$5" ] || no "$1 exited $rc, wanted $5"
  [ "$(cat "$O/exit_code")" = "$5" ] || no "$1 wrote exit_code $(cat "$O/exit_code")"
}
no() { echo "FAIL $1" >&2; cat "$T/log" >&2; exit 1; }

# Like go, but for part tpch-sf10. sf10missing keeps the SF1 data and drops
# the SF10 data, to prove there is no fallback to SF1.
go_sf10() {
  T="$TMP/$1"
  export T
  if [ "$1" = sf10missing ]; then
    mkdir -p "$T/data/tpch-sf-1.0"
    for t in customer lineitem nation orders part partsupp region supplier; do
      : > "$T/data/tpch-sf-1.0/$t.parquet"
    done
  else
    mkdir -p "$T/data/tpch-sf-10.0"
    for t in customer lineitem nation orders part partsupp region supplier; do
      : > "$T/data/tpch-sf-10.0/$t.parquet"
    done
  fi
  : > "$T/data/hits1m.parquet"
  echo 0 > "$T/n"
  cat > "$T/plan"
  set +e
  PATH="$TMP/bin:$PATH" BENCH_ROOT="$T" BENCH_REPO="$TMP/repo" BENCH_JAVA="$TMP/bin/java" \
    SBT="$TMP/bin/sbt" BENCH_QUIET_WAIT=0 BENCH_ID=x BENCH_MODE=$2 BENCH_BASE=$3 BENCH_HEAD=$4 \
    PROFILE_PART=tpch-sf10 PROFILE_QUERY=Q1 \
    sh "$TMP/h/run.sh" > "$T/log" 2>&1
  rc=$?
  set -e
  O="$T/results/x"
  [ "$rc" -eq "$5" ] || no "$1 exited $rc, wanted $5"
  [ "$(cat "$O/exit_code")" = "$5" ] || no "$1 wrote exit_code $(cat "$O/exit_code")"
}
passes() { [ "$(cat "$T/n")" -eq "$1" ] || no "ran $(cat "$T/n") passes, wanted $1"; }

go quiet full "$OLD" "$ENGINE" 0 <<'P'
ok match
ok match
ok match
ok match
P
passes 4
[ "$(grep -c '^duckPeak=1$' "$T/ran")" -eq 4 ] || no "PROFILE_DUCK_PEAK was not defaulted to 1"
[ "$(grep -c '^sf=1$' "$T/ran")" -eq 4 ] || no "the default part did not run at SF1"
echo "a quiet run is four passes and exit 0, with the DuckDB peak column on by default"

# Like go, but for part click-10m. click10mmissing keeps no hits file at all,
# to prove there is no fallback to hits1m.parquet.
go_click10m() {
  T="$TMP/$1"
  export T
  if [ "$1" != click10mmissing ]; then
    mkdir -p "$T/data"
    : > "$T/data/hits10m.parquet"
  fi
  mkdir -p "$T"
  echo 0 > "$T/n"
  cat > "$T/plan"
  set +e
  PATH="$TMP/bin:$PATH" BENCH_ROOT="$T" BENCH_REPO="$TMP/repo" BENCH_JAVA="$TMP/bin/java" \
    SBT="$TMP/bin/sbt" BENCH_QUIET_WAIT=0 BENCH_ID=x BENCH_MODE=$2 BENCH_BASE=$3 BENCH_HEAD=$4 \
    PROFILE_PART=click-10m PROFILE_QUERY=Q01 \
    sh "$TMP/h/run.sh" > "$T/log" 2>&1
  rc=$?
  set -e
  O="$T/results/x"
  [ "$rc" -eq "$5" ] || no "$1 exited $rc, wanted $5"
  [ "$(cat "$O/exit_code")" = "$5" ] || no "$1 wrote exit_code $(cat "$O/exit_code")"
}

go_sf10 sf10quiet full "$OLD" "$ENGINE" 0 <<'P'
ok match
ok match
ok match
ok match
P
passes 4
[ "$(grep -c '^sf=10$' "$T/ran")" -eq 4 ] || no "tpch-sf10 did not run at SF10"
grep -q '^noise	TPC-H	Q1' "$O/decision.txt" || no "SF10 Q1 was not timable"
echo "tpch-sf10 runs at SF10 and scores Q1 without failing"

go_sf10 sf10missing full "$OLD" "$ENGINE" 1 </dev/null
grep -q 'tpch-sf10 data missing' "$T/log" || no "missing SF10 data was not named"
echo "missing SF10 data fails naming the path, with no fallback to SF1"

go_click10m click10mquiet full "$OLD" "$ENGINE" 0 <<'P'
ok match
ok match
ok match
ok match
P
passes 4
[ "$(grep -c '^hits=10000000$' "$T/ran")" -eq 4 ] || no "click-10m did not run at 10000000 hits"
[ "$(grep -c 'hits_path=.*hits10m.parquet$' "$T/ran")" -eq 4 ] || no "click-10m did not use hits10m.parquet"
echo "click-10m uses the 10M file at 10000000 rows and reports four passes"

go_click10m click10mmissing full "$OLD" "$ENGINE" 1 </dev/null
grep -q 'click-10m data missing' "$T/log" || no "missing 10M data was not named"
echo "missing 10M data fails naming the path, with no fallback to hits1m"

# Like go_click10m, but for part click-100m. click100mmissing keeps no 100M
# file, to prove there is no fallback to the 10M or 1M file.
go_click100m() {
  T="$TMP/$1"
  export T
  if [ "$1" != click100mmissing ]; then
    mkdir -p "$T/data"
    : > "$T/data/hits100m.parquet"
  fi
  mkdir -p "$T"
  echo 0 > "$T/n"
  cat > "$T/plan"
  set +e
  PATH="$TMP/bin:$PATH" BENCH_ROOT="$T" BENCH_REPO="$TMP/repo" BENCH_JAVA="$TMP/bin/java" \
    SBT="$TMP/bin/sbt" BENCH_QUIET_WAIT=0 BENCH_ID=x BENCH_MODE=$2 BENCH_BASE=$3 BENCH_HEAD=$4 \
    PROFILE_PART=click-100m PROFILE_QUERY=Q01 \
    sh "$TMP/h/run.sh" > "$T/log" 2>&1
  rc=$?
  set -e
  O="$T/results/x"
  [ "$rc" -eq "$5" ] || no "$1 exited $rc, wanted $5"
  [ "$(cat "$O/exit_code")" = "$5" ] || no "$1 wrote exit_code $(cat "$O/exit_code")"
}

go_click100m click100mquiet full "$OLD" "$ENGINE" 0 <<'P'
ok match
ok match
ok match
ok match
P
passes 4
[ "$(grep -c '^hits=100000000$' "$T/ran")" -eq 4 ] || no "click-100m did not run at 100000000 hits"
[ "$(grep -c 'hits_path=.*hits100m.parquet$' "$T/ran")" -eq 4 ] || no "click-100m did not use hits100m.parquet"
echo "click-100m uses the 100M file at 100000000 rows and reports four passes"

go_click100m click100mmissing full "$OLD" "$ENGINE" 1 </dev/null
grep -q 'click-100m data missing' "$T/log" || no "missing 100M data was not named"
echo "missing 100M data fails naming the path, with no fallback to 10M or 1M"

# first-run: one fresh JVM per query, engine and repetition, five each.
# Two revisions, three TPC-H queries, two engines, five reps: 60 launches.
go_first() {
  T="$TMP/$1"
  export T
  mkdir -p "$T/data/tpch-sf-10.0"
  for t in customer lineitem nation orders part partsupp region supplier; do
    : > "$T/data/tpch-sf-10.0/$t.parquet"
  done
  echo 0 > "$T/n"
  cat > "$T/plan"
  set +e
  PATH="$TMP/bin:$PATH" BENCH_ROOT="$T" BENCH_REPO="$TMP/repo" BENCH_JAVA="$TMP/bin/java" \
    SBT="$TMP/bin/sbt" BENCH_QUIET_WAIT=0 BENCH_ID=x BENCH_MODE=first-run \
    BENCH_BASE=$2 BENCH_HEAD=$3 PROFILE_PART=tpch-sf10 \
    sh "$TMP/h/run.sh" > "$T/log" 2>&1
  rc=$?
  set -e
  O="$T/results/x"
  [ "$rc" -eq "$4" ] || no "$1 exited $rc, wanted $4"
  [ "$(cat "$O/exit_code")" = "$4" ] || no "$1 wrote exit_code $(cat "$O/exit_code")"
}
go_first firstquiet "$OLD" "$ENGINE" 0 <<'P'
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
P
passes 60
grep -q '^| head | tpch | Q3 | scarlet | 5 | 102.0 |' "$O/first-run.md" || no "first-run.md lacks the head Q3 scarlet median"
grep -q '^| base | tpch | Q9 | duck | 5 |' "$O/first-run.md" || no "first-run.md lacks the base Q9 duck row"
grep -q '^FIRST tpch Q13 scarlet' "$O/first-run/"*.log || no "first-run launches did not print FIRST lines"
echo "first-run launches 60 fresh JVMs and reports medians and spread"

go_sf10 sf10unexpected full "$OLD" "$ENGINE" 3 <<'P'
ok unsupported
ok unsupported
ok unsupported
ok unsupported
P
echo "an unexpected SF10 Q1 failure exits 3"

go peakonce full "$OLD" "$ENGINE" 0 <<'P'
ok peak=1000000
ok peak=1500000
ok peak=1000000
ok peak=1500000
ok peak=1000000
ok peak=1000000
ok peak=1000000
ok peak=1500000
P
passes 8
grep -q '^unconfirmed	TPC-H	Q1' "$O/decision.txt" || no "a peak that did not repeat was kept"
echo "more memory that does not repeat is withdrawn"

go peaktwice full "$OLD" "$ENGINE" 3 <<'P'
ok peak=1000000
ok peak=1500000
ok peak=1000000
ok peak=1500000
ok peak=1000000
ok peak=1500000
ok peak=1000000
ok peak=1500000
ok peak=1000000
ok peak=1500000
ok peak=1000000
ok peak=1500000
P
passes 12
grep -q '^peak-regression	TPC-H	Q1' "$O/decision.txt" || no "a peak that repeated was dropped"
echo "more memory in every repeat fails the run"

go retry full "$OLD" "$ENGINE" 0 <<'P'
ok match
hot match
ok match
ok match
ok match
P
passes 5
[ -f "$O/head1.try1.log" ] || no "the disturbed attempt was not kept"
echo "one disturbed pass is run again and the result is valid"

go stop full "$OLD" "$ENGINE" 2 <<'P'
ok match
ok match
hot match
hot match
hot match
ok match
P
passes 5
grep -q '^ok	TPC-H	Q1' "$O/decision.txt" || no "the correctness rows are missing"
grep -Eq '^(faster|slower|noise)' "$O/decision.txt" && no "a stopped run called a timing"
echo "three disturbed attempts stop the timing, keep correctness, exit 2"

touch "$TMP/marker"
mkdir -p "$TMP/busy" && : > "$TMP/busy/never-quiet"
# The fake judge reads the sample file, so a busy machine stays hot.
go busy full "$OLD" "$ENGINE" 2 <<'P'
hot match
hot match
P
passes 2
[ "$(grep '^w' "$T/ran" | sort -u | cut -d' ' -f1 | sort -u)" = w0 ] || no "the correctness-only passes were timed"
echo "a machine that is never quiet still gets both revisions checked"

mkdir -p "$TMP/busybad" && : > "$TMP/busybad/never-quiet"
go busybad full "$OLD" "$ENGINE" 3 <<'P'
hot match
hot mismatch
P
echo "a wrong answer on a busy machine exits 3"

go flaky full "$OLD" "$ENGINE" 3 <<'P'
ok match
hot mismatch
ok match
ok match
ok match
P
echo "a wrong answer in a discarded attempt still exits 3"

go crash full "$OLD" "$ENGINE" 3 <<'P'
ok match
hot crash
ok match
ok match
P
passes 4
echo "a crash is not retried and exits 3"

mkdir -p "$TMP/check" && : > "$TMP/check/never-quiet"
go check check "$OLD" "$ENGINE" 0 <<'P'
hot match
hot match
P
passes 2
grep -q interfered=1 "$O/timings.txt" || no "check did not record the interference"
echo "check mode ignores interference and records it"

go checkbad check "$ENGINE" "$ENGINE" 3 <<'P'
ok mismatch
P
passes 1
echo "check mode fails on a mismatch"

go falsecall full "$OLD" "$ENGINE" 0 <<'P'
ok 100
ok 110
ok 101
ok 112
ok 100
ok 101
ok 102
ok 100
P
passes 8
grep -q '^unconfirmed	TPC-H	Q1' "$O/decision.txt" || no "a call that did not repeat was kept"
grep -q 'slower=0 unconfirmed=1' "$O/decision.txt" || no "the summary is wrong"
echo "a call that does not repeat is withdrawn"

go realcall full "$OLD" "$ENGINE" 0 <<'P'
ok 100
ok 110
ok 101
ok 112
ok 100
ok 111
ok 102
ok 110
ok 100
ok 111
ok 102
ok 110
P
passes 12
grep -q '^slower	TPC-H	Q1' "$O/decision.txt" || no "a call that repeated was lost"
echo "a call that repeats twice stands"

go flip full "$OLD" "$ENGINE" 0 <<'P'
ok 100
ok 110
ok 101
ok 112
ok 110
ok 100
ok 110
ok 100
P
grep -q '^unconfirmed' "$O/decision.txt" || no "the opposite direction confirmed a call"
echo "the opposite direction does not confirm"

go clear full "$OLD" "$ENGINE" 0 <<'P'
ok 100
ok 50
ok 101
ok 52
P
passes 4
grep -q '^faster	TPC-H	Q1' "$O/decision.txt" || no "a clear call was lost"
echo "a clear gap needs no confirmation"

go confirmbad full "$OLD" "$ENGINE" 3 <<'P'
ok 100
ok 110
ok 101
ok 112
ok 100
ok mismatch
ok 102
ok 110
P
echo "a wrong answer in a confirmation pass exits 3"

short=$(echo "$BRANCH" | cut -c1-9)
pr=$(echo "$PULL" | cut -c1-9)
go fetch check "$pr" "$short" 0 <<'P'
ok match
ok match
P
grep -q "head=$BRANCH" "$O/meta.txt" || no "the unmerged branch did not resolve"
grep -q "base=$PULL" "$O/meta.txt" || no "the pull request commit did not resolve"
echo "short SHAs of an unmerged branch and of a pull request resolve"

# A mirror made by "git clone --bare" has no fetch refspec.
T="$TMP/stale"
mkdir -p "$T/cache"
git clone -q --bare --single-branch -b main "$TMP/repo" "$T/cache/scarlet.git"
go stale check "$OLD" "$BRANCH" 0 <<'P'
ok match
ok match
P
echo "an old bare mirror picks up a branch pushed later"

go gone check "$OLD" 0123456789012345678901234567890123456789 1 </dev/null
grep -q "Push the branch first" "$T/log" || no "the missing commit was not explained"
echo "a commit that was never pushed is named"

go overlay full "$ENGINE" "$BRANCH" 0 <<'P'
ok match
ok match
ok match
ok match
P
base_dir=$(head -n 1 "$T/ran" | cut -d' ' -f2)
case $base_dir in "$ENGINE"-p*) ;; *) no "the base ran its own timing program: $base_dir" ;; esac
[ "$(cat "$T/cache/src/$base_dir/$src/DuckDbProfile.scala")" = "profile v2 calls Helper.peak()" ] || no "overlay missing"
for f in Helper Deeper; do
  [ -f "$T/cache/src/$base_dir/$src/$f.scala" ] || no "overlay lacks $f.scala, which the timing program needs"
done
[ ! -e "$T/cache/src/$base_dir/$src/TestOther.scala" ] || no "overlay copied an unrelated file"
echo "both revisions run the head's timing program"

mkdir -p "$TMP/noapi" && : > "$TMP/noapi/sbt-fails-overlay"
go noapi check "$ENGINE" "$BRANCH" 0 <<'P'
ok match
ok match
P
grep -q "different timing programs" "$O/table.md" || no "no warning about the timing programs"
echo "a base that cannot build it falls back with a warning"

echo "all run.sh checks passed"
