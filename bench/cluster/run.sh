#!/bin/sh
# One container, one sbt build per commit, then java for every pass.
# Modes: check (each revision once), target (named queries, four passes),
# full (four passes). Exit 2 interference, 3 bad result, 4 empty result.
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
OUT="/results/${BENCH_ID}"
MIRROR="/cache/scarlet.git"
START=$(date +%s)
INTERFERED=0
NOISE_MAX="${BENCH_NOISE_MAX:-8}"
SBT="${SBT:-/usr/local/bin/sbt}"

case $MODE in
  full|check|target) ;;
  *) echo "bad BENCH_MODE $MODE" >&2; exit 1 ;;
esac
case $PART in
  all|tpch|click) ;;
  *) echo "bad PROFILE_PART $PART" >&2; exit 1 ;;
esac
case $QUERY in
  *[!A-Za-z0-9,]*) echo "bad PROFILE_QUERY $QUERY" >&2; exit 1 ;;
esac
if [ "$MODE" = "target" ] && [ -z "$QUERY" ]; then
  echo "target mode needs PROFILE_QUERY" >&2
  exit 1
fi

if [ "$MODE" = "check" ]; then
  WARMUP=0
  ROUNDS=1
else
  WARMUP=2
  ROUNDS=5
fi

mkdir -p "$OUT" /work /cache/coursier /cache/src /cache/builds "$OUT/.t"
export HOME=/work
export COURSIER_CACHE=/cache/coursier
export GIT_TERMINAL_PROMPT=0
export PROFILE_DIR=/data
export PROFILE_THREADS=8
export PROFILE_WARMUP="$WARMUP"
export PROFILE_ROUNDS="$ROUNDS"
export PROFILE_SF=1
export PROFILE_HITS_PATH=/data/hits1m.parquet
export PROFILE_PART="$PART"
export PROFILE_QUERY="$QUERY"
export BENCH_CPUS="$CPUS"

if [ -x /usr/bin/java ]; then
  JAVA=/usr/bin/java
elif [ -x /usr/local/bin/java ]; then
  JAVA=/usr/local/bin/java
else
  JAVA=$(command -v java)
fi

# The sampler must not run on the benchmark CPUs. Its own time is not
# subtracted, and a shell on 8-15 would look like interference.
if taskset -c 0-7 true >/dev/null 2>&1; then
  SAMPLE_PIN="taskset -c 0-7"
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
  if [ -f "$OUT/decision.txt" ] && [ "$INTERFERED" -eq 1 ]; then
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
      echo "| verdict | suite | query | base1 | base2 | head1 | head2 |"
      echo "| --- | --- | --- | ---: | ---: | ---: | ---: |"
      awk -F '\t' 'NF >= 7 && $1 != "SUMMARY" && $1 != "INVALID interference" && $1 != "RERUN" {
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

for table in customer lineitem nation orders part partsupp region supplier; do
  test -r "/data/tpch-sf-1.0/${table}.parquet"
done
test -r /data/hits1m.parquet

clone_start=$(date +%s)
if [ ! -d "$MIRROR" ]; then
  git clone --quiet --bare https://github.com/ewoodbury/scarlet.git "$MIRROR"
fi
git -C "$MIRROR" fetch --quiet origin
kv clone_s "$(( $(date +%s) - clone_start ))"

resolve_sha() {
  git -C "$MIRROR" rev-parse --verify "$1^{commit}"
}

BASE=$(resolve_sha "$BASE_IN")
HEAD=$(resolve_sha "$HEAD_IN")
echo "base=$BASE" | tee -a "$OUT/meta.txt"
echo "head=$HEAD" | tee -a "$OUT/meta.txt"
kv ran_base "$BASE"
kv ran_head "$HEAD"

prepare_tree() {
  sha=$1
  dest="/cache/src/$sha"
  if [ -e "$dest/.git" ]; then
    got=$(git -C "$dest" rev-parse HEAD)
    if [ "$got" = "$sha" ]; then
      return 0
    fi
    git -C "$MIRROR" worktree remove --force "$dest" || rm -rf "$dest"
  elif [ -d "$dest" ]; then
    rm -rf "$dest"
  fi
  git -C "$MIRROR" worktree prune
  git -C "$MIRROR" worktree add --detach "$dest" "$sha"
  got=$(git -C "$dest" rev-parse HEAD)
  if [ "$got" != "$sha" ]; then
    echo "checkout $sha produced $got" >&2
    exit 1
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
  dest="/cache/src/$sha"
  marker="/cache/builds/$sha"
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
  prepare_tree "$sha"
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
    tail -n 40 "$marker/sbt.err" || true
    exit 1
  fi
  printf '%s\n' "$cp_text" > "$marker/classpath.txt"
  printf '%s\n' "$sha" > "$marker/ran_sha"
  cp "$marker/sbt.err" "$OUT/build-${label}.log"
  kv "build_${label}_s" "$(( $(date +%s) - start ))"
  kv "build_${label}_cache" miss
}

build_sha "$BASE" base
if [ "$HEAD" = "$BASE" ]; then
  kv build_head_s 0
  kv build_head_cache same
  echo "build=head sha=$HEAD cache=same" | tee -a "$OUT/meta.txt"
else
  build_sha "$HEAD" head
fi

mark_interference() {
  reason=$1
  INTERFERED=1
  echo "interference $reason" | tee -a "$OUT/meta.txt"
}

pre_pass() {
  label=$1
  samples="$2"
  : > "$samples"
  n=0
  while [ "$n" -lt 3 ]; do
    # shellcheck disable=SC2086
    $SAMPLE_PIN sh "$HERE/interference.sh" sample 0 >> "$samples" || echo "9.0000 9.0000" >> "$samples"
    n=$((n + 1))
  done
  set +e
  summary=$(sh "$HERE/interference.sh" judge "$samples")
  hot=$?
  set -e
  echo "pre=$label $summary" | tee -a "$OUT/meta.txt"
  if [ "$hot" -eq 0 ]; then
    waited=0
    while [ "$waited" -lt 60 ]; do
      sleep 5
      waited=$((waited + 5))
      : > "$samples"
      n=0
      while [ "$n" -lt 3 ]; do
        # shellcheck disable=SC2086
        $SAMPLE_PIN sh "$HERE/interference.sh" sample 0 >> "$samples" || echo "9.0000 9.0000" >> "$samples"
        n=$((n + 1))
      done
      set +e
      summary=$(sh "$HERE/interference.sh" judge "$samples")
      hot=$?
      set -e
      echo "pre_wait=$label ${waited}s $summary" | tee -a "$OUT/meta.txt"
      if [ "$hot" -ne 0 ]; then
        return 0
      fi
    done
    mark_interference "before $label $summary"
  fi
}

during_pass() {
  label=$1
  samples="$2"
  if [ ! -s "$samples" ]; then
    mark_interference "no samples during $label"
    return 0
  fi
  set +e
  summary=$(sh "$HERE/interference.sh" judge "$samples")
  hot=$?
  set -e
  echo "during=$label $summary" | tee -a "$OUT/meta.txt"
  if [ "$hot" -eq 0 ]; then
    mark_interference "during $label $summary"
  fi
}

write_java_args() {
  sha=$1
  args=$2
  cp_text=$(cat "/cache/builds/$sha/classpath.txt")
  {
    echo "-Xms8G"
    echo "-Xmx8G"
    echo "-XX:+UseG1GC"
    echo "-XX:MaxMetaspaceSize=1g"
    echo "-XX:+ExitOnOutOfMemoryError"
    echo "-Djava.io.tmpdir=/tmp"
    echo "-cp"
    echo "$cp_text"
    echo "com.ewoodbury.scarlet.execution.DuckDbProfile"
  } > "$args"
}

run_pass() {
  label=$1
  sha=$2
  dest=$3
  key=${4:-$label}
  logfile="$dest/${label}.log"
  got=$(git -C "/cache/src/$sha" rev-parse HEAD)
  if [ "$got" != "$sha" ]; then
    echo "pass $label ran $got wanted $sha" | tee -a "$OUT/meta.txt"
    exit 1
  fi
  echo "pass=$key sha=$got freq_khz=$(freq_median) mach=$(mach)" | tee -a "$OUT/meta.txt"
  pre_pass "$key" "$dest/${key}.pre"
  args="$dest/${label}.args"
  write_java_args "$sha" "$args"
  start=$(date +%s)
  {
    echo "RAN_SHA $got"
    echo "MODE $MODE PART $PART QUERY ${QUERY:-all}"
  } > "$logfile"
  inter="$dest/${label}.inter"
  : > "$inter"
  set +e
  taskset -c "$CPUS" "$JAVA" @"$args" >> "$logfile" 2>&1 &
  jpid=$!
  # shellcheck disable=SC2086
  $SAMPLE_PIN sh "$HERE/interference.sh" watch "$jpid" "$inter" &
  wpid=$!
  wait "$jpid"
  jrc=$?
  kill "$wpid" 2>/dev/null || true
  wait "$wpid" 2>/dev/null || true
  set -e
  kv "pass_${key}_s" "$(( $(date +%s) - start ))"
  echo "pass=$key rc=$jrc" | tee -a "$OUT/meta.txt"
  if [ "$jrc" -ne 0 ]; then
    echo "$label $jrc" >> "$dest/crash.txt"
  fi
  during_pass "$key" "$inter"
}

if [ "$MODE" = "check" ] && [ "$BASE" = "$HEAD" ]; then
  SAME=1
  run_pass base1 "$BASE" "$OUT"
else
  SAME=0
  run_pass base1 "$BASE" "$OUT"
  run_pass head1 "$HEAD" "$OUT"
  if [ "$MODE" != "check" ]; then
    run_pass base2 "$BASE" "$OUT"
    run_pass head2 "$HEAD" "$OUT"
  fi
fi

score_start=$(date +%s)
set +e
awk -f "$HERE/score.awk" \
  -v out="$OUT" \
  -v mode="$MODE" \
  -v part="$PART" \
  -v query="$QUERY" \
  -v known="$HERE/known-mismatch.txt" \
  -v expect="" \
  -v same="$SAME" \
  -v crash="$OUT/crash.txt" \
  > "$OUT/decision.txt"
score_rc=$?
set -e
kv score_s "$(( $(date +%s) - score_start ))"

rerun_noise() {
  noise_n=$(awk -F '[= ]' '
    $1 == "SUMMARY" {
      for (i = 1; i <= NF; i++) if ($i ~ /^noise=/) {
        split($i, a, "=")
        print a[2]
      }
    }
  ' "$OUT/decision.txt")
  noise_n=${noise_n:-0}
  if [ "$INTERFERED" -eq 1 ]; then
    echo "RERUN skipped interfered" | tee -a "$OUT/decision.txt"
    return 0
  fi
  if [ "$noise_n" -eq 0 ]; then
    echo "RERUN none" | tee -a "$OUT/decision.txt"
    return 0
  fi
  if [ "$noise_n" -gt "$NOISE_MAX" ]; then
    echo "RERUN skipped noise=$noise_n" | tee -a "$OUT/decision.txt"
    return 0
  fi
  awk -F '\t' '$1 == "noise" { print $2, $3 }' "$OUT/decision.txt" > "$OUT/.t/noise"
  for suite in TPC-H ClickBench; do
    names=""
    while read -r one two; do
      if [ "$one" = "$suite" ]; then
        if [ -z "$names" ]; then
          names=$two
        else
          names="$names,$two"
        fi
        echo "RERUN $one $two" | tee -a "$OUT/decision.txt"
      fi
    done < "$OUT/.t/noise"
    if [ -z "$names" ]; then
      continue
    fi
    part_name=tpch
    if [ "$suite" = "ClickBench" ]; then
      part_name=click
    fi
    echo "rerun suite=$suite queries=$names" | tee -a "$OUT/meta.txt"
    saved_part=$PROFILE_PART
    saved_query=$PROFILE_QUERY
    PROFILE_PART=$part_name
    PROFILE_QUERY=$names
    export PROFILE_PART PROFILE_QUERY
    dest="$OUT/rerun-$part_name"
    mkdir -p "$dest"
    : > "$dest/crash.txt"
    run_pass base1 "$BASE" "$dest" "rerun_${part_name}_base1"
    run_pass head1 "$HEAD" "$dest" "rerun_${part_name}_head1"
    run_pass base2 "$BASE" "$dest" "rerun_${part_name}_base2"
    run_pass head2 "$HEAD" "$dest" "rerun_${part_name}_head2"
    : > "$dest/expect.txt"
    old_ifs=$IFS
    IFS=,
    # shellcheck disable=SC2086
    set -- $names
    IFS=$old_ifs
    for qname in "$@"; do
      echo "$suite $qname" >> "$dest/expect.txt"
    done
    set +e
    awk -f "$HERE/score.awk" \
      -v out="$dest" \
      -v mode=full \
      -v part="$part_name" \
      -v query="$names" \
      -v known="$HERE/known-mismatch.txt" \
      -v expect="$dest/expect.txt" \
      -v same=0 \
      -v crash="$dest/crash.txt" \
      > "$dest/decision.txt"
    set -e
    echo "===== rerun $suite ====="
    cat "$dest/decision.txt"
    PROFILE_PART=$saved_part
    PROFILE_QUERY=$saved_query
    export PROFILE_PART PROFILE_QUERY
  done
}

if [ "$MODE" != "check" ] && [ "$score_rc" -eq 0 ]; then
  rerun_noise
fi

echo "mach_end=$(mach)" | tee -a "$OUT/meta.txt"

if [ "$score_rc" -eq 3 ]; then
  exit 3
fi
if [ "$INTERFERED" -eq 1 ]; then
  exit 2
fi
if [ "$score_rc" -eq 4 ]; then
  exit 4
fi
exit "$score_rc"
