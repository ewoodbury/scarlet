#!/bin/sh
# One container, one sbt build per commit, then java for every pass.
# Modes: check (each revision once), target (named queries, four passes),
# full (four passes). Exit 2 interference, 3 bad result, 4 empty result.
#
# A timed pass waits for quiet CPUs, and a pass that is disturbed is thrown
# away and run again, at most BENCH_TRIES times. When that is not enough the
# timing stops there, each revision is still checked once, and the exit is 2.
# check mode never waits and never fails for interference.
set -eu
if (set -o pipefail) 2>/dev/null; then
  set -o pipefail
fi

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
BASE_IN="${BENCH_BASE:?set BENCH_BASE}"
HEAD_IN="${BENCH_HEAD:?set BENCH_HEAD}"
CPUS="${BENCH_CPUS:-8-15}"
PART="${PROFILE_PART:-all}"
QUERY="${PROFILE_QUERY:-}"
MODE="${BENCH_MODE:-full}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BENCH_ID="${BENCH_ID:-$STAMP}"
# Only test-run.sh sets BENCH_ROOT.
ROOT="${BENCH_ROOT:-}"
OUT="$ROOT/results/${BENCH_ID}"
MIRROR="$ROOT/cache/scarlet.git"
START=$(date +%s)
INTERFERED=0
CONFIRM_ROUNDS="${BENCH_CONFIRM_ROUNDS:-2}"
CLEAR_GAP="${BENCH_CLEAR_GAP:-0.40}"
SBT="${SBT:-/usr/local/bin/sbt}"
TRIES="${BENCH_TRIES:-3}"
QUIET_WAIT="${BENCH_QUIET_WAIT:-600}"
REPO="${BENCH_REPO:-https://github.com/ewoodbury/scarlet.git}"
PROFILE_SRC=modules/scarlet-bench/src/test/scala/com/ewoodbury/scarlet/execution
PROFILE_ROOTS="DuckDbProfile.scala ProfileCompare.scala TestDuckDbProfile1440.scala"

case $MODE in
  full|check|target|first-run) ;;
  *) echo "bad BENCH_MODE $MODE" >&2; exit 1 ;;
esac
case $PART in
  all|tpch|click|tpcds|tpch-sf10|click-10m|click-100m) ;;
  *) echo "bad PROFILE_PART $PART" >&2; exit 1 ;;
esac
case $QUERY in
  *[!A-Za-z0-9,]*) echo "bad PROFILE_QUERY $QUERY" >&2; exit 1 ;;
esac
if [ "$MODE" = "target" ] && [ -z "$QUERY" ]; then
  echo "target mode needs PROFILE_QUERY" >&2
  exit 1
fi

if [ "$MODE" = "check" ] || [ "$MODE" = "first-run" ]; then
  WARMUP=0
  ROUNDS=1
else
  WARMUP=2
  ROUNDS=5
fi

rm -rf "$OUT/correct" "$OUT/.t" "$OUT/windows.tsv" "$OUT/crash.txt" "$OUT/exit_code"
mkdir -p "$OUT/.t" "$OUT/correct" "$ROOT/work" "$ROOT/cache/coursier" "$ROOT/cache/src" "$ROOT/cache/builds"
export HOME="$ROOT/work"
export COURSIER_CACHE="$ROOT/cache/coursier"
export GIT_TERMINAL_PROMPT=0
export PROFILE_DIR="$ROOT/data"
export PROFILE_THREADS=8
export PROFILE_WARMUP="$WARMUP"
export PROFILE_ROUNDS="$ROUNDS"
if [ "$PART" = "tpch-sf10" ]; then
  export PROFILE_SF=10
else
  export PROFILE_SF=1
fi
if [ "$PART" = "click-100m" ]; then
  # ClickBench at 100 million rows: the 100M file only, never the 10M or 1M file.
  export PROFILE_HITS=100000000
  export PROFILE_HITS_PATH="$ROOT/data/hits100m.parquet"
elif [ "$PART" = "click-10m" ]; then
  # ClickBench at 10 million rows: the 10M file only, never the 1M file.
  export PROFILE_HITS=10000000
  export PROFILE_HITS_PATH="$ROOT/data/hits10m.parquet"
else
  export PROFILE_HITS_PATH="$ROOT/data/hits1m.parquet"
fi
export PROFILE_PART="$PART"
export PROFILE_QUERY="$QUERY"
# Fill the DuckDB peak column by default: one child process per query. Set
# PROFILE_DUCK_PEAK=0 (or any value other than 1) to skip it and save that pass.
export PROFILE_DUCK_PEAK="${PROFILE_DUCK_PEAK:-1}"
export BENCH_CPUS="$CPUS"

if [ -n "${BENCH_JAVA:-}" ]; then
  JAVA=$BENCH_JAVA
elif [ -x /usr/bin/java ]; then
  JAVA=/usr/bin/java
elif [ -x /usr/local/bin/java ]; then
  JAVA=/usr/local/bin/java
else
  JAVA=$(command -v java)
fi

# The sampler must not run on the benchmark CPUs. Its own time is not
# subtracted, and a shell on 8-15 would look like interference.
if taskset -c 0-7,16-23 true >/dev/null 2>&1; then
  SAMPLE_PIN="taskset -c 0-7,16-23"
else
  SAMPLE_PIN=""
fi

kv() { printf '%s=%s\n' "$1" "$2" >> "$OUT/.t/kv"; }

mach() { awk '{print $1}' /proc/loadavg; }

freq_median() {
  lo=${CPUS%-*}
  hi=${CPUS#*-}
  i=$lo
  while [ "$i" -le "$hi" ]; do
    echo "$i"
    i=$((i + 1))
  done | awk '
    { path = "/sys/devices/system/cpu/cpu" $1 "/cpufreq/scaling_cur_freq"
      if ((getline khz < path) > 0) sample[++ns] = khz + 0
      close(path)
    }
    END {
      if (ns == 0) { print 0; exit }
      for (i = 1; i <= ns; i++)
        for (j = i + 1; j <= ns; j++)
          if (sample[j] < sample[i]) { t = sample[i]; sample[i] = sample[j]; sample[j] = t }
      print sample[int((ns + 1) / 2)]
    }
  '
}

write_timings() {
  total=$(( $(date +%s) - START ))
  {
    if [ -f "$OUT/.t/kv" ]; then
      cat "$OUT/.t/kv"
    fi
    echo "total_s=$total"
    echo "interfered=$INTERFERED"
    echo "mode=$MODE"
    echo "stamp=$STAMP"
  } > "$OUT/timings.txt"
  if [ -f "$OUT/decision.txt" ] && [ "$INTERFERED" -eq 1 ] && [ "$MODE" != check ]; then
    if ! grep -q '^INVALID interference' "$OUT/decision.txt"; then
      echo "INVALID interference" >> "$OUT/decision.txt"
    fi
  fi
  if [ -f "$OUT/decision.txt" ]; then
    {
      echo "# $BENCH_ID"
      echo
      echo "mode=$MODE part=$PART query=${QUERY:-all} interfered=$INTERFERED"
      echo
      if [ -n "${PROFILE_NOTE:-}" ]; then
        echo "Warning: $PROFILE_NOTE."
        echo
      fi
      if [ -n "${STOPPED:-}" ]; then
        echo "The CPUs were busy, so timing stopped at $STOPPED. The rows below are the correctness check only."
        echo
      fi
      echo "| verdict | suite | query | base1 | base2 | head1 | head2 |"
      echo "| --- | --- | --- | ---: | ---: | ---: | ---: |"
      awk -F '\t' 'NF >= 7 && $1 != "SUMMARY" && $1 != "INVALID interference" {
        printf "| %s | %s | %s | %s | %s | %s | %s |\n", $1, $2, $3, $4, $5, $6, $7
      }' "$OUT/decision.txt"
      echo
      grep '^SUMMARY' "$OUT/decision.txt" || true
      echo
      echo '```'
      cat "$OUT/timings.txt"
      echo '```'
    } > "$OUT/table.md"
  fi
  echo "$INTERFERED" > "$OUT/.t/interfered"
}

finish() {
  rc=$?
  if [ -n "${OUT:-}" ] && [ -d "$OUT" ]; then
    write_timings || true
    echo "$rc" > "$OUT/exit_code" || true
    echo "===== timings.txt ====="
    cat "$OUT/timings.txt" || true
    if [ -f "$OUT/decision.txt" ]; then
      echo "===== decision.txt ====="
      cat "$OUT/decision.txt" || true
    fi
    echo "results=$OUT"
  fi
  exit "$rc"
}
trap finish EXIT

QUEUE_S=0
case ${BENCH_QUEUED_AT:-} in
  ""|*[!0-9]*) ;;
  *)
    QUEUE_S=$(( START - BENCH_QUEUED_AT ))
    if [ "$QUEUE_S" -lt 0 ]; then
      QUEUE_S=0
    fi
    ;;
esac
kv queue_s "$QUEUE_S"

{
  echo "stamp=$STAMP"
  echo "id=$BENCH_ID"
  echo "mode=$MODE"
  echo "base_in=$BASE_IN"
  echo "head_in=$HEAD_IN"
  echo "cpus=$CPUS"
  echo "siblings=$(sh "$HERE/interference.sh" siblings "$CPUS")"
  echo "part=$PART query=${QUERY:-all} warmup=$WARMUP rounds=$ROUNDS threads=8 heap=8g"
  echo "mach_start=$(mach)"
  echo "freq_khz_start=$(freq_median)"
  echo "governor=$(cat /sys/devices/system/cpu/cpu${CPUS%-*}/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
  echo "java=$JAVA"
  "$JAVA" -version 2>&1 | head -n 1 || true
} | tee "$OUT/meta.txt"

if [ "$PART" = "click-100m" ]; then
  if [ ! -r "$ROOT/data/hits100m.parquet" ]; then
    echo "click-100m data missing: $ROOT/data/hits100m.parquet" >&2
    exit 1
  fi
elif [ "$PART" = "click-10m" ]; then
  if [ ! -r "$ROOT/data/hits10m.parquet" ]; then
    echo "click-10m data missing: $ROOT/data/hits10m.parquet" >&2
    exit 1
  fi
elif [ "$PART" = "tpcds" ]; then
  if [ ! -r "$ROOT/data/tpcds-sf-1.0/store_sales.parquet" ]; then
    echo "tpcds data missing: $ROOT/data/tpcds-sf-1.0/store_sales.parquet" >&2
    exit 1
  fi
elif [ "$PART" = "tpch-sf10" ]; then
  # SF10 data is not generated here and never falls back to SF1.
  for table in customer lineitem nation orders part partsupp region supplier; do
    if [ ! -r "$ROOT/data/tpch-sf-10.0/${table}.parquet" ]; then
      echo "tpch-sf10 data missing: $ROOT/data/tpch-sf-10.0/${table}.parquet" >&2
      exit 1
    fi
  done
else
  for table in customer lineitem nation orders part partsupp region supplier; do
    test -r "$ROOT/data/tpch-sf-1.0/${table}.parquet"
  done
  test -r "$ROOT/data/hits1m.parquet"
fi

clone_start=$(date +%s)
if [ ! -d "$MIRROR" ]; then
  git init --quiet --bare "$MIRROR"
fi
# Branch heads and pull request heads, so an unmerged commit resolves by a
# short SHA too. The refspec is written here because a bare clone has none,
# and the mirror then never saw a new branch. Remote-tracking names keep a
# deleted branch from blocking a new one, and leave worktrees alone.
fetch_refs() {
  git -C "$MIRROR" fetch --quiet --prune --no-tags "$REPO" \
    '+refs/heads/*:refs/remotes/origin/*' '+refs/pull/*/head:refs/remotes/pull/*'
}
fetch_refs || { sleep 5; fetch_refs; } || echo "fetch failed, using the mirror as it is" | tee -a "$OUT/meta.txt"

resolve_sha() {
  if ! git -C "$MIRROR" rev-parse --quiet --verify "$1^{commit}"; then
    # A commit that no branch points at any more. GitHub serves it by full SHA.
    if [ "${#1}" -eq 40 ]; then
      git -C "$MIRROR" fetch --quiet --no-tags "$REPO" "$1" >&2 || true
    fi
    git -C "$MIRROR" rev-parse --quiet --verify "$1^{commit}" || {
      echo "commit $1 is not in $REPO. Push the branch first." >&2
      return 1
    }
  fi
}

BASE=$(resolve_sha "$BASE_IN")
HEAD=$(resolve_sha "$HEAD_IN")
kv clone_s "$(( $(date +%s) - clone_start ))"
echo "base=$BASE" | tee -a "$OUT/meta.txt"
echo "head=$HEAD" | tee -a "$OUT/meta.txt"
kv ran_base "$BASE"
kv ran_head "$HEAD"

# The timing program lives in the repository it measures, so two revisions
# can carry different ones, and the difference would be scored as an engine
# change. Both sides are built with the head's copy.
#
# The program is PROFILE_ROOTS and every file beside them that they name,
# directly or through another such file.
profile_files() {
  names=$(git -C "$MIRROR" ls-tree --name-only "$HEAD:$PROFILE_SRC" | sed -n 's/\.scala$//p' || true)
  found=""
  todo=""
  for f in $PROFILE_ROOTS; do
    if echo "$names" | grep -qx "${f%.scala}"; then todo="$todo ${f%.scala}"; fi
  done
  while [ -n "$todo" ]; do
    found="$found $todo"
    text=$(for n in $todo; do git -C "$MIRROR" show "$HEAD:$PROFILE_SRC/$n.scala"; done)
    todo=""
    for n in $(echo "$text" | grep -oE '[A-Za-z_][A-Za-z0-9_]*' | sort -u | grep -Fx "$names" || true); do
      case " $found " in *" $n "*) ;; *) todo="$todo $n" ;; esac
    done
  done
  for n in $found; do echo "$n.scala"; done | sort
}
PROFILE_FILES=$(profile_files)

profile_id() {
  for f in $PROFILE_FILES; do
    git -C "$MIRROR" rev-parse --quiet --verify "$1:$PROFILE_SRC/$f" || echo none
  done | git hash-object --stdin | cut -c1-12
}
HEAD_PROFILE=$(profile_id "$HEAD")
BASE_TREE=$BASE
HEAD_TREE=$HEAD
if [ "$(profile_id "$BASE")" != "$HEAD_PROFILE" ]; then
  BASE_TREE="$BASE-p$HEAD_PROFILE"
fi

prepare_tree() {
  sha=$1
  tree=$2
  dest="$ROOT/cache/src/$tree"
  got=""
  if [ -e "$dest/.git" ]; then
    got=$(git -C "$dest" rev-parse HEAD || true)
  fi
  if [ "$got" != "$sha" ]; then
    git -C "$MIRROR" worktree remove --force "$dest" 2>/dev/null || rm -rf "$dest"
    git -C "$MIRROR" worktree prune
    git -C "$MIRROR" worktree add --detach "$dest" "$sha"
    got=$(git -C "$dest" rev-parse HEAD)
    if [ "$got" != "$sha" ]; then
      echo "checkout $sha produced $got" >&2
      exit 1
    fi
  fi
  if [ "$tree" != "$sha" ]; then
    for f in $PROFILE_FILES; do
      git -C "$MIRROR" show "$HEAD:$PROFILE_SRC/$f" > "$dest/$PROFILE_SRC/$f" || exit 1
    done
  fi
}

extract_export() {
  awk '
    {
      line = $0
      sub(/^\[[^]]*\] */, "", line)
      if (index(line, "test-classes") && index(line, ":")) {
        if (length(line) > length(best)) best = line
      }
    }
    END {
      if (best == "") exit 1
      print best
    }
  ' "$1"
}

extract_show() {
  awk '
    {
      s = $0
      while (match(s, /\/[^ ,)\]]+/)) {
        p = substr(s, RSTART, RLENGTH)
        if (p ~ /\.jar$/ || p ~ /classes$/) items[++n] = p
        s = substr(s, RSTART + RLENGTH)
      }
    }
    END {
      if (n == 0) exit 1
      for (i = 1; i <= n; i++) printf "%s%s", items[i], (i < n ? ":" : "\n")
    }
  ' "$1"
}

classpath_ok() {
  cp_text=$1
  case $cp_text in
    *test-classes*) ;;
    *) return 1 ;;
  esac
  case $cp_text in
    *" "*) return 1 ;;
  esac
  printf '%s\n' "$cp_text" | tr ':' '\n' | awk '
    BEGIN { found = 0 }
    {
      if (system("[ -e \"" $0 "\" ]") == 0) found = 1
    }
    END { exit !found }
  '
}

build_sha() {
  sha=$1
  label=$2
  tree=$3
  dest="$ROOT/cache/src/$tree"
  marker="$ROOT/cache/builds/$tree"
  start=$(date +%s)
  mkdir -p "$marker"
  if [ -f "$marker/classpath.txt" ] && [ "$(cat "$marker/ran_sha" 2>/dev/null || true)" = "$sha" ]; then
    existing=$(cat "$marker/classpath.txt")
    if classpath_ok "$existing"; then
      kv "build_${label}_s" "$(( $(date +%s) - start ))"
      kv "build_${label}_cache" hit
      echo "build=$label sha=$sha cache=hit" | tee -a "$OUT/meta.txt"
      return 0
    fi
  fi
  prepare_tree "$sha" "$tree"
  echo "build=$label sha=$sha cache=miss" | tee -a "$OUT/meta.txt"
  set +e
  (
    cd "$dest"
    taskset -c "$CPUS" "$SBT" -batch -Dsbt.supershell=false -error \
      "export scarlet-bench/Test/fullClasspath"
  ) > "$marker/export.out" 2> "$marker/sbt.err"
  sbt_rc=$?
  set -e
  cp_text=""
  if [ "$sbt_rc" -eq 0 ]; then
    cp_text=$(extract_export "$marker/export.out" || true)
  fi
  if ! classpath_ok "$cp_text"; then
    set +e
    (
      cd "$dest"
      taskset -c "$CPUS" "$SBT" -batch -Dsbt.supershell=false -error \
        "show scarlet-bench/Test/fullClasspath"
    ) > "$marker/show.out" 2>> "$marker/sbt.err"
    set -e
    cp_text=$(extract_show "$marker/show.out" || true)
  fi
  if ! classpath_ok "$cp_text"; then
    echo "could not export the test classpath for $sha" | tee -a "$OUT/meta.txt"
    tail -n 40 "$marker/sbt.err" "$marker/export.out" || true
    return 1
  fi
  printf '%s\n' "$cp_text" > "$marker/classpath.txt"
  printf '%s\n' "$sha" > "$marker/ran_sha"
  cp "$marker/sbt.err" "$OUT/build-${label}.log"
  kv "build_${label}_s" "$(( $(date +%s) - start ))"
  kv "build_${label}_cache" miss
}

if ! build_sha "$BASE" base "$BASE_TREE"; then
  if [ "$BASE_TREE" = "$BASE" ]; then
    exit 1
  fi
  # The head's timing program needs an API the base does not have.
  BASE_TREE=$BASE
  build_sha "$BASE" base "$BASE_TREE" || exit 1
  PROFILE_NOTE="the two revisions ran different timing programs"
  echo "WARNING $PROFILE_NOTE" | tee -a "$OUT/meta.txt"
fi
echo "profile head=$HEAD_PROFILE base_tree=$BASE_TREE" | tee -a "$OUT/meta.txt"
if [ "$HEAD" = "$BASE" ]; then
  kv build_head_s 0
  kv build_head_cache same
  echo "build=head sha=$HEAD cache=same" | tee -a "$OUT/meta.txt"
else
  build_sha "$HEAD" head "$HEAD_TREE" || exit 1
fi

# Wait until three seconds in a row are quiet. Returns 1 when that did not
# happen within QUIET_WAIT seconds.
wait_quiet() {
  label=$1
  samples=$2
  began=$(date +%s)
  while :; do
    # shellcheck disable=SC2086
    $SAMPLE_PIN sh "$HERE/interference.sh" sample 3 > "$samples" || : > "$samples"
    hot=0
    summary=$(sh "$HERE/interference.sh" judge "$samples") || hot=$?
    waited=$(( $(date +%s) - began ))
    if [ "$hot" -eq 1 ]; then
      echo "pre=$label waited=${waited}s $summary" | tee -a "$OUT/meta.txt"
      return 0
    fi
    if [ "$waited" -ge "$QUIET_WAIT" ]; then
      echo "pre=$label waited=${waited}s still busy $summary" | tee -a "$OUT/meta.txt"
      return 1
    fi
    sleep 5
  done
}

write_java_args() {
  args=$2
  cp_text=$(cat "$ROOT/cache/builds/$1/classpath.txt")
  # The pod holds 24 GiB. Full ClickBench at 100M rows uses 16G so DuckDB and
  # Scarlet do not fight over the heap; every other part keeps 8G.
  # JVM flags (1582, sparklet/investigations/jvm-gc-sizing.md): G1 with a 1 GiB
  # metaspace cap is the measured baseline. On TPC-H SF1 and SF10 the live heap
  # stays under 300 MiB, and no G1 tuning (Xmn, MaxNewSize, G1NewSizePercent,
  # SoftMaxHeapSize, string deduplication) beat the defaults within noise, so
  # none is set here. Size the heap for the working set, not the live minimum:
  # a 1 GiB cap bought no time and Serial GC cost four to five times more
  # pause time than G1.
  if [ "$PART" = "click-100m" ]; then heap=16G; else heap=8G; fi
  {
    echo "-Xms$heap"
    echo "-Xmx$heap"
    echo "-XX:+UseG1GC"
    echo "-XX:MaxMetaspaceSize=1g"
    echo "-XX:+ExitOnOutOfMemoryError"
    echo "-Djava.io.tmpdir=/tmp"
    echo "-cp"
    echo "$cp_text"
    echo "com.ewoodbury.scarlet.execution.DuckDbProfile"
  } > "$args"
}

# run_once <label> <sha> <tree> <dir> <key> <abort>
# Sets PASS_STATE to ok, hot (finished, but disturbed), or aborted.
run_once() {
  label=$1
  sha=$2
  tree=$3
  dest=$4
  key=$5
  abort=$6
  logfile="$dest/${label}.log"
  got=$(git -C "$ROOT/cache/src/$tree" rev-parse HEAD)
  if [ "$got" != "$sha" ]; then
    echo "pass $label ran $got wanted $sha" | tee -a "$OUT/meta.txt"
    exit 1
  fi
  echo "pass=$key sha=$got freq_khz=$(freq_median) mach=$(mach)" | tee -a "$OUT/meta.txt"
  args="$dest/${label}.args"
  write_java_args "$tree" "$args"
  start=$(date +%s)
  {
    echo "RAN_SHA $got"
    echo "MODE $MODE PART $PROFILE_PART QUERY ${PROFILE_QUERY:-all}"
  } > "$logfile"
  inter="$dest/${label}.inter"
  : > "$inter"
  set +e
  taskset -c "$CPUS" "$JAVA" @"$args" >> "$logfile" 2>&1 &
  jpid=$!
  # shellcheck disable=SC2086
  $SAMPLE_PIN sh "$HERE/interference.sh" watch "$jpid" "$inter" "$CPUS" "$abort" &
  wpid=$!
  wait "$jpid"
  jrc=$?
  wait "$wpid"
  set -e
  end=$(date +%s)
  kv "pass_${key}_s" "$((end - start))"
  printf '%s\t%s\t%s\n' "$key" "$start" "$end" >> "$OUT/windows.tsv"
  hot=0
  summary=$(sh "$HERE/interference.sh" judge "$inter") || hot=$?
  echo "pass=$key rc=$jrc $summary" | tee -a "$OUT/meta.txt"
  PASS_STATE=ok
  if grep -q '^ABORT' "$inter"; then
    PASS_STATE=aborted
    return 0
  fi
  if [ "$hot" -ne 1 ]; then
    PASS_STATE=hot
  fi
  if [ "$jrc" -ne 0 ]; then
    # A crash fails the run whatever the CPUs were doing. Do not retry it.
    PASS_STATE=ok
    echo "$label $jrc" >> "$dest/crash.txt"
  fi
}

# A disturbed attempt is not timed, and its answers still count. A head that
# is wrong once is wrong, even when a later attempt gets it right.
check_attempt() {
  side=$1
  log=$2
  if [ ! -f "$OUT/correct/$side.log" ]; then
    cp "$log" "$OUT/correct/$side.log"
  fi
  if [ "$side" = head1 ] || [ "$BASE" = "$HEAD" ]; then
    one="$OUT/.t/attempt"
    rm -rf "$one"
    mkdir -p "$one"
    cp "$OUT/correct/base1.log" "$one/base1.log"
    cp "$log" "$one/head1.log"
    rc=0
    # One pass of each side is enough to judge answers. It is not enough for peak memory, which
    # moves by 40% between two passes of one commit, so only the run as a whole judges that.
    score "$one" check 0 "$OUT/.t/no-crash" off > "$one/decision.txt" || rc=$?
    if [ "$rc" -ne 0 ]; then
      BAD_ATTEMPT=1
      echo "attempt $log failed the correctness check" | tee -a "$OUT/meta.txt"
      cp "$one/decision.txt" "$log.decision.txt"
    fi
  fi
}

score() {
  awk -f "$HERE/score.awk" \
    -v out="$1" \
    -v mode="$2" \
    -v part="$PART" \
    -v query="$QUERY" \
    -v known="$HERE/known-mismatch.txt" \
    -v expect="" \
    -v same="$3" \
    -v crash="$4" \
    -v peaks="${5:-on}"
}

# run_pass <label> <sha> <tree> <dir> [key]
# Returns 0 with a valid pass in <label>.log, 1 when the CPUs never stayed
# quiet for a whole pass.
run_pass() {
  p_label=$1
  p_sha=$2
  p_tree=$3
  p_dir=$4
  p_key=${5:-$p_label}
  side=head1
  if [ "$p_sha" = "$BASE" ]; then
    side=base1
  fi
  if [ "$MODE" = check ]; then
    run_once "$p_label" "$p_sha" "$p_tree" "$p_dir" "$p_key" 0
    if [ "$PASS_STATE" != ok ]; then
      INTERFERED=1
    fi
    return 0
  fi
  try=1
  while :; do
    attempt_key=$p_key
    if [ "$try" -gt 1 ]; then
      attempt_key="${p_key}_try$try"
    fi
    if ! wait_quiet "$attempt_key" "$p_dir/$p_label.pre"; then
      return 1
    fi
    # The first complete run of a revision is its correctness check, so it
    # is allowed to finish. After that a disturbed pass is cut short.
    abort=1
    if [ "$p_dir" = "$OUT" ] && [ ! -f "$OUT/correct/$side.log" ]; then
      abort=0
    fi
    run_once "$p_label" "$p_sha" "$p_tree" "$p_dir" "$attempt_key" "$abort"
    if [ "$PASS_STATE" != aborted ] && [ "$p_dir" = "$OUT" ]; then
      check_attempt "$side" "$p_dir/$p_label.log"
    fi
    if [ "$PASS_STATE" = ok ]; then
      return 0
    fi
    kv "retry_${attempt_key}" "$PASS_STATE"
    for ext in log inter; do
      mv "$p_dir/$p_label.$ext" "$p_dir/$p_label.try$try.$ext"
    done
    if [ "$try" -ge "$TRIES" ]; then
      return 1
    fi
    try=$((try + 1))
  done
}

if [ "$MODE" = "first-run" ]; then
  # A new JVM for every query, every engine, every repetition: five runs of
  # TPC-H Q3, Q9 and Q13 at SF10 and five of ClickBench Q00-Q04, against
  # DuckDB in its own new process. No warmup, no steady median: the first
  # run is the measurement. A query that does not finish is still a
  # repetition, recorded with its reason; the run only exits non-zero when
  # the CPUs stayed busy (2) or a launch never happened.
  mkdir -p "$OUT/first-run"
  : > "$OUT/first-run.tsv"
  saved_part=$PROFILE_PART
  saved_query=$PROFILE_QUERY
  first_suite() {
    # $1 part, $2 query list, $3 revision label, $4 revision tree
    f_part=$1
    f_queries=$2
    f_rev=$3
    f_tree=$4
    oldifs=$IFS
    IFS=','
    for q in $f_queries; do
      for rep in 1 2 3 4 5; do
        for engine in scarlet duck; do
          key="first-$f_part-$q-$engine-$rep"
          if ! wait_quiet "$key" "$OUT/.t/$key.pre"; then
            INTERFERED=1
          fi
          label="first-$f_rev-$q-$engine-$rep"
          args="$OUT/.t/$label.args"
          write_java_args "$f_tree" "$args"
          export PROFILE_FIRST_RUN=1 PROFILE_FIRST_ENGINE=$engine \
            PROFILE_PART=$f_part PROFILE_QUERY=$q PROFILE_WARMUP=0 PROFILE_ROUNDS=1
          set +e
          taskset -c "$CPUS" "$JAVA" @"$args" > "$OUT/first-run/$label.log" 2>&1
          jrc=$?
          set -e
          first_line=$(grep '^FIRST ' "$OUT/first-run/$label.log" | head -n 1 || true)
          if [ -n "$first_line" ]; then
            # FIRST <suite> <query> <engine> <ms> <status...>
            f_suite=$(printf '%s' "$first_line" | cut -d' ' -f2)
            f_ms=$(printf '%s' "$first_line" | cut -d' ' -f5)
            f_status=$(printf '%s' "$first_line" | cut -d' ' -f6-)
            case $f_ms in
              *[!0-9.]*) f_ms= f_status="no-time $f_status" ;;
            esac
            printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
              "$f_rev" "$f_suite" "$q" "$engine" "$rep" "$f_ms" "$f_status" >> "$OUT/first-run.tsv"
          else
            printf '%s\t%s\t%s\t%s\t%s\t\tcrash rc=%s\n' \
              "$f_rev" "$f_part" "$q" "$engine" "$rep" "$jrc" >> "$OUT/first-run.tsv"
          fi
        done
      done
    done
    IFS=$oldifs
  }
  first_pick() {
    # Print the part's default queries, narrowed by PROFILE_QUERY when set.
    case $1 in
      tpch-sf10) defaults="Q3,Q9,Q13" ;;
      *) defaults="Q00,Q01,Q02,Q03,Q04" ;;
    esac
    if [ -z "$saved_query" ]; then
      printf '%s' "$defaults"
    else
      oldifs=$IFS
      IFS=','
      picked=""
      for q in $defaults; do
        case ",$saved_query," in
          *",$q,"*) picked="${picked:+$picked,}$q" ;;
        esac
      done
      IFS=$oldifs
      printf '%s' "$picked"
    fi
  }
  if [ "$BASE" = "$HEAD" ]; then
    first_revs="head"
  else
    first_revs="base head"
  fi
  for rev in $first_revs; do
    case $rev in
      base) first_sha=$BASE first_tree=$BASE_TREE ;;
      head) first_sha=$HEAD first_tree=$HEAD_TREE ;;
    esac
    case $saved_part in
      tpch|tpch-sf10)
        first_suite tpch-sf10 "$(first_pick tpch-sf10)" "$rev" "$first_tree" ;;
      click|click-10m|click-100m)
        first_suite "$saved_part" "$(first_pick click)" "$rev" "$first_tree" ;;
      *)
        first_suite tpch-sf10 "$(first_pick tpch-sf10)" "$rev" "$first_tree"
        first_suite click-100m "$(first_pick click)" "$rev" "$first_tree" ;;
    esac
  done
  export PROFILE_PART="$saved_part" PROFILE_QUERY="$saved_query"
  unset PROFILE_FIRST_RUN PROFILE_FIRST_ENGINE
  awk -F '\t' '
    function fmt(x) { return sprintf("%.1f", x) }
    NF == 7 && $6 != "" {
      key = $1 SUBSEP $2 SUBSEP $3 SUBSEP $4
      vals[key]++; v[key SUBSEP vals[key]] = $6 + 0
      if (!(key in lo) || $6 + 0 < lo[key]) lo[key] = $6 + 0
      if (!(key in hi) || $6 + 0 > hi[key]) hi[key] = $6 + 0
      if (!(key in seen)) { seen[key] = 1; order[++n] = key }
    }
    NF == 7 && $6 == "" { bad[$1 SUBSEP $2 SUBSEP $3 SUBSEP $4]++ }
    END {
      print "# First-run results (median and spread of five fresh JVMs)"
      print ""
      print "| revision | suite | query | engine | n | median ms | min ms | max ms | spread ms | unfinished |"
      print "| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |"
      for (i = 1; i <= n; i++) {
        split(order[i], k, SUBSEP)
        # Insertion sort the samples, then take the middle one.
        for (a = 1; a <= vals[order[i]]; a++) for (b = a + 1; b <= vals[order[i]]; b++) \
          if (v[order[i] SUBSEP b] < v[order[i] SUBSEP a]) { t = v[order[i] SUBSEP a]; v[order[i] SUBSEP a] = v[order[i] SUBSEP b]; v[order[i] SUBSEP b] = t }
        med = v[order[i] SUBSEP int((vals[order[i]] + 1) / 2)]
        printf "| %s | %s | %s | %s | %d | %s | %s | %s | %s | %d |\n", k[1], k[2], k[3], k[4], vals[order[i]], fmt(med), fmt(lo[order[i]]), fmt(hi[order[i]]), fmt(hi[order[i]] - lo[order[i]]), bad[order[i]] + 0
      }
      if (n == 0) print "No FIRST lines were collected."
    }
  ' "$OUT/first-run.tsv" > "$OUT/first-run.md"
  cat "$OUT/first-run.md"
  cp "$OUT/first-run.md" "$OUT/decision.txt"
  if [ "$INTERFERED" -eq 1 ]; then
    exit 2
  fi
  exit 0
fi

BAD_ATTEMPT=0
STOPPED=""
SAME=0
if [ "$MODE" = "check" ] && [ "$BASE" = "$HEAD" ]; then
  SAME=1
  run_pass base1 "$BASE" "$BASE_TREE" "$OUT"
elif [ "$MODE" = "check" ]; then
  run_pass base1 "$BASE" "$BASE_TREE" "$OUT"
  run_pass head1 "$HEAD" "$HEAD_TREE" "$OUT"
else
  for step in base1 head1 base2 head2; do
    case $step in
      base*) step_sha=$BASE step_tree=$BASE_TREE ;;
      head*) step_sha=$HEAD step_tree=$HEAD_TREE ;;
    esac
    if ! run_pass "$step" "$step_sha" "$step_tree" "$OUT"; then
      STOPPED=$step
      INTERFERED=1
      echo "interference stopped the timing at $step" | tee -a "$OUT/meta.txt"
      break
    fi
  done
fi

if [ -n "$STOPPED" ]; then
  # Check whatever revision has not produced a complete run yet.
  export PROFILE_WARMUP=0 PROFILE_ROUNDS=1
  if [ ! -f "$OUT/correct/base1.log" ]; then
    run_once base1 "$BASE" "$BASE_TREE" "$OUT/correct" check_base 0
  fi
  if [ "$BASE" != "$HEAD" ] && [ ! -f "$OUT/correct/head1.log" ]; then
    run_once head1 "$HEAD" "$HEAD_TREE" "$OUT/correct" check_head 0
  fi
  if [ -f "$OUT/correct/crash.txt" ]; then
    cat "$OUT/correct/crash.txt" >> "$OUT/crash.txt"
  fi
  if [ "$BASE" = "$HEAD" ]; then
    SAME=1
  fi
fi

score_start=$(date +%s)
score_rc=0
if [ -n "$STOPPED" ]; then
  score "$OUT/correct" check "$SAME" "$OUT/crash.txt" > "$OUT/decision.txt" || score_rc=$?
else
  # The process peak is all that was allocated until the collector ran, and two passes of one
  # commit differ by up to 43%. So it is a candidate here, and confirm_calls repeats it.
  score "$OUT" "$MODE" "$SAME" "$OUT/crash.txt" report > "$OUT/decision.txt" || score_rc=$?
fi
if [ "$BAD_ATTEMPT" -eq 1 ]; then
  echo "FAIL a disturbed attempt gave a wrong answer, see *.decision.txt" | tee -a "$OUT/decision.txt"
  score_rc=3
fi
kv score_s "$(( $(date +%s) - score_start ))"

# Two launches of the same commit differ by about 6%, and a query in the
# tail by 15%. Four passes of one commit against itself therefore call about
# six queries of 65 faster or slower on a quiet machine. A call has to come
# out the same way in CONFIRM_ROUNDS more sets of four passes, which run only
# the queries still in question. A gap of CLEAR_GAP between the closest
# passes does not need that.
candidates() {
  awk -F '\t' -v suite="$1" -v clear="$CLEAR_GAP" '
    $1 == "peak-regression" && $2 == suite { print $1, $3; next }
    ($1 == "faster" || $1 == "slower") && $2 == suite {
      bl = $4 < $5 ? $4 : $5; bh = $4 < $5 ? $5 : $4
      hl = $6 < $7 ? $6 : $7; hh = $6 < $7 ? $7 : $6
      if ($1 == "slower" && bh > 0.5 && hl > bh * (1 + clear)) next
      if ($1 == "faster" && hh > 0.5 && bl > hh * (1 + clear)) next
      print $1, $3
    }
  ' "$OUT/decision.txt"
}

# withdraw <suite> <file of "verdict query" that did not repeat>
withdraw() {
  awk -F '\t' -v OFS='\t' -v suite="$1" -v list="$2" '
    BEGIN { while ((getline line < list) > 0) { split(line, a, " "); out[a[2]] = 1 } }
    $2 == suite && ($3 in out) && ($1 == "faster" || $1 == "slower" || $1 == "peak-regression") { $1 = "unconfirmed" }
    $1 ~ /^SUMMARY/ { next }
    { n[$1]++; print }
    END {
      printf "SUMMARY scored=%d faster=%d slower=%d unconfirmed=%d noise=%d unstable=%d missing=%d known=%d mismatch=%d duplicate=%d extra=%d unsupported=%d refused=%d ok=%d peakregressions=%d\n", \
        n["faster"] + n["slower"] + n["unconfirmed"] + n["noise"], n["faster"], n["slower"], \
        n["unconfirmed"], n["noise"], n["unstable"], n["missing"], n["known"], n["mismatch"], \
        n["duplicate"], n["extra"], n["unsupported"], n["refused"], n["ok"], n["peak-regression"]
    }
  ' "$OUT/decision.txt" > "$OUT/.t/decision"
  mv "$OUT/.t/decision" "$OUT/decision.txt"
}

confirm_calls() {
  for suite in TPC-H ClickBench TPC-DS; do
    if [ "$suite" = TPC-DS ]; then
      part_name=tpcds
    elif [ "$suite" = ClickBench ]; then
      if [ "$PART" = "click-10m" ]; then part_name=click-10m; else part_name=click; fi
    elif [ "$PART" = "tpch-sf10" ]; then
      part_name=tpch-sf10
    else
      part_name=tpch
    fi
    open="$OUT/.t/open-$part_name"
    lost="$OUT/.t/lost-$part_name"
    candidates "$suite" > "$open"
    : > "$lost"
    round=1
    while [ -s "$open" ] && [ "$round" -le "$CONFIRM_ROUNDS" ]; do
      names=$(awk '{ printf "%s%s", (NR > 1 ? "," : ""), $2 }' "$open")
      echo "confirm=$round suite=$suite queries=$names" | tee -a "$OUT/meta.txt"
      dest="$OUT/confirm$round-$part_name"
      rm -rf "$dest"
      mkdir -p "$dest"
      awk -v suite="$suite" '{ print suite, $2 }' "$open" > "$dest/expect.txt"
      saved_part=$PROFILE_PART
      saved_query=$PROFILE_QUERY
      export PROFILE_PART="$part_name" PROFILE_QUERY="$names"
      quiet=1
      for step in base1 head1 base2 head2; do
        case $step in
          base*) step_sha=$BASE step_tree=$BASE_TREE ;;
          head*) step_sha=$HEAD step_tree=$HEAD_TREE ;;
        esac
        if ! run_pass "$step" "$step_sha" "$step_tree" "$dest" "confirm${round}_${part_name}_$step"; then
          quiet=0
          break
        fi
      done
      export PROFILE_PART="$saved_part" PROFILE_QUERY="$saved_query"
      if [ "$quiet" -eq 0 ]; then
        # The main passes were quiet. What could not be repeated is withdrawn.
        echo "confirm=$round $suite not finished, the CPUs were busy" | tee -a "$OUT/meta.txt"
        cat "$open" >> "$lost"
        : > "$open"
        break
      fi
      confirm_rc=0
      awk -f "$HERE/score.awk" \
        -v out="$dest" \
        -v mode=full \
        -v part="$part_name" \
        -v query="$names" \
        -v known="$HERE/known-mismatch.txt" \
        -v expect="$dest/expect.txt" \
        -v same=0 \
        -v crash="$dest/crash.txt" \
        -v peaks=report \
        > "$dest/decision.txt" || confirm_rc=$?
      echo "===== confirm $round $suite ====="
      cat "$dest/decision.txt"
      if [ "$confirm_rc" -ne 0 ]; then
        echo "FAIL a confirmation pass of $suite gave a wrong answer or crashed" | tee -a "$OUT/meta.txt"
        score_rc=3
      fi
      awk -F '\t' '$1 == "faster" || $1 == "slower" || $1 == "peak-regression" { print $1, $3 }' \
        "$dest/decision.txt" > "$dest/same"
      grep -vxFf "$dest/same" "$open" >> "$lost" || true
      grep -xFf "$dest/same" "$open" > "$open.next" || true
      mv "$open.next" "$open"
      round=$((round + 1))
    done
    withdraw "$suite" "$lost"
  done
}

if [ "$MODE" != "check" ] && [ "$score_rc" -eq 0 ] && [ -z "$STOPPED" ]; then
  confirm_calls
  if grep -q '^peak-regression' "$OUT/decision.txt"; then
    echo "FAIL a query took more memory in every repeat, see peak-regression" | tee -a "$OUT/decision.txt"
    score_rc=3
  fi
fi

echo "throttled=$(awk '$1 == "nr_throttled" { print $2 }' /sys/fs/cgroup/cpu.stat 2>/dev/null || true)" | tee -a "$OUT/meta.txt"
echo "mach_end=$(mach)" | tee -a "$OUT/meta.txt"

if [ "$score_rc" -eq 3 ]; then
  exit 3
fi
if [ "$INTERFERED" -eq 1 ] && [ "$MODE" != check ]; then
  exit 2
fi
if [ "$score_rc" -eq 4 ]; then
  exit 4
fi
exit "$score_rc"
