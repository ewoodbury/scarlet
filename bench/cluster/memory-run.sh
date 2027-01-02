#!/bin/sh
# One memory-comparison pod: one engine, one container limit, one or more queries.
# Each query is a new process. Its result is on /results before the next query starts.
# sbt runs only when BENCH_BUILD=1 and the container is 24Gi.
set -eu
if (set -o pipefail) 2>/dev/null; then
  set -o pipefail
fi

# Difference of two io.stat write counters. The sampler prints integers.
# A counter near 1e9 used to come out in scientific notation, and shell
# arithmetic aborted the pod on that text. A value awk cannot read as a
# number is reported as na. `--wbytes-delta A B` prints one difference
# and exits, so the check can run without a container.
wbytes_delta() {
  awk -v a="${1:-}" -v b="${2:-}" 'BEGIN {
    if (a == "" || b == "" || a == "na" || b == "na") { print "na"; exit }
    if (a + 0 != a || b + 0 != b) { print "na"; exit }
    d = b - a
    if (d < 0) d = 0
    printf "%.0f\n", d
  }'
}

if [ "${1:-}" = "--wbytes-delta" ]; then
  wbytes_delta "${2:-}" "${3:-}"
  exit 0
fi

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
# shellcheck disable=SC1091
. "$HERE/memory-bytes.sh"

ROOT="${BENCH_ROOT:-}"
ENGINE="${BENCH_ENGINE:?set BENCH_ENGINE}"
MEMORY="${BENCH_MEMORY:?set BENCH_MEMORY}"
SETTINGS="${BENCH_SETTINGS:?set BENCH_SETTINGS}"
HEAD="${BENCH_HEAD:?set BENCH_HEAD}"
BENCH_ID="${BENCH_ID:?set BENCH_ID}"
QUERY="${PROFILE_QUERY:-}"
RUN_N="${BENCH_RUN:-1}"
WARM="${BENCH_WARM:-0}"
BUILD="${BENCH_BUILD:-0}"
CAP="${BENCH_SPILL_CAP:-64Gi}"
CPUS="${BENCH_CPUS:-8-15}"
DEADLINE="${BENCH_DEADLINE_S:-4200}"
CGROUP="${BENCH_CGROUP:-/sys/fs/cgroup}"
SUITE="${BENCH_SUITE:-tpch}"
HITS="${BENCH_HITS:-1m}"
PART="${BENCH_PART:-tpch-sf10}"
if [ "$SUITE" = click ]; then
  DATA="$ROOT/data/click"
elif [ "$PART" = tpch-sf100 ]; then
  DATA="$ROOT/data/tpch-sf-100.0"
else
  DATA="$ROOT/data/tpch-sf-10.0"
fi
CACHE="$ROOT/cache"
SPILL="$ROOT/spill/work"
TMPDIR_SPILL="$ROOT/spill/tmp"
TOOLS="${BENCH_TOOLS:-$ROOT/opt/memory-tools}"
OUT="$ROOT/results/${BENCH_ID}"
DUCKDB="${BENCH_DUCKDB:-$TOOLS/duckdb}"
SPARK_SUBMIT="${BENCH_SPARK_SUBMIT:-$TOOLS/spark/bin/spark-submit}"
SPARK_JAR="${BENCH_SPARK_JAR:-$TOOLS/spark-query.jar}"
TIMEOUT_S="${BENCH_TIMEOUT:-600}"
STARTED_AT=$(date +%s)

mkdir -p "$OUT" "$SPILL" "$TMPDIR_SPILL" "$ROOT/work" "$CACHE"
export HOME="$ROOT/work"

die() { echo "memory-run: $*" | tee -a "$OUT/meta.txt" >&2; exit 1; }

case $SUITE in
  tpch|click) ;;
  *) die "suite must be tpch or click" ;;
esac
case $PART in
  tpch-sf10|tpch-sf100) ;;
  *) die "part must be tpch-sf10 or tpch-sf100" ;;
esac
if [ "$PART" = tpch-sf100 ]; then
  [ "$SUITE" = tpch ] || die "SF100 is tpch"
  [ "$MEMORY" = 32Gi ] || die "SF100 uses the 32Gi container"
fi
case $HITS in
  1m) HITS_FILE=hits1m.parquet ;;
  10m) HITS_FILE=hits10m.parquet ;;
  *) die "hits must be 1m or 10m" ;;
esac
if [ "$SUITE" = tpch ] && [ -n "${BENCH_HITS:-}" ]; then
  die "tpch takes no hits file"
fi

# Query text: ClickBench ships in this tree, TPC-H is generated into the data dir.
query_sql() {
  if [ "$SUITE" = click ]; then
    echo "$HERE/click-queries/$1.sql"
  else
    echo "$DATA/queries/$1.sql"
  fi
}

fstype() {
  findmnt -T "$1" -o FSTYPE -n 2>/dev/null | awk '{ print $1; exit }'
}

oom_now() {
  if [ -f "$CGROUP/memory.events" ]; then
    awk '$1 == "oom_kill" { print $2; found = 1 } END { if (!found) print 0 }' "$CGROUP/memory.events"
  else
    echo 0
  fi
}

now_s() {
  # date %s is whole seconds in this image, which made a 1.1 s query look like 1 s.
  # Nanoseconds from GNU date are the process clock. Python is the fallback.
  t=$(date +%s.%N 2>/dev/null || true)
  case $t in
    [0-9]*.[0-9]*)
      printf '%s\n' "$t"
      ;;
    *)
      if command -v python3 >/dev/null 2>&1; then
        python3 -c 'import time; print("%.6f" % time.time())'
      else
        date +%s
      fi
      ;;
  esac
}

{
  echo "id=$BENCH_ID"
  echo "engine=$ENGINE"
  echo "memory=$MEMORY"
  echo "settings=$SETTINGS"
  echo "head=$HEAD"
  echo "run=$RUN_N"
  echo "warm=$WARM"
  echo "build=$BUILD"
  echo "spill_cap=$CAP"
  echo "cpus=$CPUS"
  echo "suite=$SUITE"
  echo "hits=$HITS"
  echo "part=$PART"
} > "$OUT/meta.txt"
if [ "$PART" = tpch-sf100 ]; then
  {
    echo "scale=100"
    echo "threads=8"
    echo "spill_max_files=1024"
    echo "spill_store_bytes=8589934592"
    echo "spill_fan_in=8"
    echo "spill_shared_cap=$CAP"
    echo "hot_key_query=K1"
    echo "extra_queries=S1,J1,G1,W1,K1"
  } >> "$OUT/meta.txt"
fi

command -v findmnt >/dev/null 2>&1 || die "findmnt is not installed"
command -v timeout >/dev/null 2>&1 || die "timeout is not installed"
case $SETTINGS in
  tuned|default) ;;
  *) die "settings must be tuned or default" ;;
esac

spill_fs=$(fstype "$ROOT/spill")
tmp_fs=$(fstype "$ROOT/tmp")
spill_src=$(findmnt -T "$ROOT/spill" -o SOURCE -n 2>/dev/null | awk '{ print $1; exit }')
case $(date +%s.%N 2>/dev/null || true) in
  [0-9]*.[0-9]*) echo "time_source=date-ns" >> "$OUT/meta.txt" ;;
  *) echo "time_source=coarse" >> "$OUT/meta.txt" ;;
esac
echo "spill_fs=${spill_fs:-missing}" >> "$OUT/meta.txt"
echo "spill_source=${spill_src:-missing}" >> "$OUT/meta.txt"
echo "tmp_fs=${tmp_fs:-missing}" >> "$OUT/meta.txt"
case $spill_fs in
  tmpfs|devtmpfs) die "spill is $spill_fs; it must be a disk" ;;
  "") die "could not read the spill filesystem" ;;
esac
# java.io.tmpdir and the engine spill directory are both under /spill.
# /tmp stays the pod emptyDir. Record it, and keep measuring if it is tmpfs.
case $tmp_fs in
  tmpfs|devtmpfs)
    echo "tmp_note=/tmp is $tmp_fs and is not the spill directory" >> "$OUT/meta.txt"
    ;;
esac

if [ -f "$CGROUP/memory.swap.max" ]; then
  swap=$(cat "$CGROUP/memory.swap.max")
  echo "memory.swap.max=$swap" >> "$OUT/meta.txt"
  case $swap in
    0) ;;
    *) die "swap is enabled ($swap)" ;;
  esac
else
  echo "memory.swap.max=missing" >> "$OUT/meta.txt"
fi
if command -v swapon >/dev/null 2>&1; then
  swapon --show >> "$OUT/meta.txt" 2>&1 || true
fi

want=$(memory_bytes "$MEMORY")
if [ ! -f "$CGROUP/memory.max" ]; then
  die "no memory.max under $CGROUP"
fi
got=$(cat "$CGROUP/memory.max")
echo "memory.max=$got want=$want" >> "$OUT/meta.txt"
[ "$got" = "$want" ] || die "container limit is $got bytes, wanted $want for $MEMORY"
[ -f "$CGROUP/memory.peak" ] || die "no memory.peak under $CGROUP"
[ -f "$CGROUP/memory.stat" ] || die "no memory.stat under $CGROUP"

if [ "$CAP" != 64Gi ]; then
  die "spill cap must be 64Gi"
fi
CAP_BYTES=$(memory_bytes "$CAP")

# --- build (24Gi only) -------------------------------------------------------

build_scarlet() {
  [ "$MEMORY" = 24Gi ] || die "refusing to run sbt in a $MEMORY container"
  marker="$CACHE/builds/$HEAD"
  mkdir -p "$marker" "$CACHE/coursier" "$CACHE/src"
  export COURSIER_CACHE="$CACHE/coursier"
  if [ -f "$marker/classpath.txt" ] && [ "$(cat "$marker/ran_sha" 2>/dev/null || true)" = "$HEAD" ]; then
    echo "build cache hit" | tee -a "$OUT/meta.txt"
    return 0
  fi
  if [ -z "${BENCH_SKIP_FETCH:-}" ]; then
    mirror="$CACHE/scarlet.git"
    if [ ! -d "$mirror" ]; then
      git init --quiet --bare "$mirror"
    fi
    git -C "$mirror" fetch --quiet --prune --no-tags "${BENCH_REPO:-https://github.com/ewoodbury/scarlet.git}" \
      '+refs/heads/*:refs/remotes/origin/*' '+refs/pull/*/head:refs/remotes/pull/*' \
      || die "git fetch failed"
    sha=$(git -C "$mirror" rev-parse --quiet --verify "$HEAD^{commit}") || die "commit $HEAD is not in the mirror"
    dest="$CACHE/src/$sha"
    if [ ! -d "$dest/.git" ]; then
      git -C "$mirror" worktree add --detach "$dest" "$sha"
    fi
    got=$(git -C "$dest" rev-parse HEAD)
    [ "$got" = "$sha" ] || die "worktree is $got"
    HEAD=$sha
    marker="$CACHE/builds/$sha"
    mkdir -p "$marker"
  else
    dest="$CACHE/src/$HEAD"
    [ -d "$dest" ] || die "no source at $dest"
  fi
  sbt=${SBT:-/usr/local/bin/sbt}
  set +e
  (
    cd "$dest"
    taskset -c "$CPUS" "$sbt" -batch -Dsbt.supershell=false -error \
      "export scarlet-bench/Test/fullClasspath"
  ) > "$marker/export.out" 2> "$marker/sbt.err"
  sbt_rc=$?
  set -e
  [ "$sbt_rc" -eq 0 ] || die "sbt export failed"
  cp_text=$(awk '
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
  ' "$marker/export.out") || die "classpath export was empty"
  printf '%s\n' "$cp_text" > "$marker/classpath.txt"
  printf '%s\n' "$HEAD" > "$marker/ran_sha"
  echo "build wrote $marker" | tee -a "$OUT/meta.txt"
}

if [ "$BUILD" = 1 ]; then
  [ "$ENGINE" = build ] || die "BENCH_BUILD=1 requires engine=build"
  build_scarlet
  echo 0 > "$OUT/exit_code"
  exit 0
fi

[ -n "$QUERY" ] || die "no queries"

if [ "$ENGINE" = scarlet ]; then
  marker="$CACHE/builds/$HEAD"
  [ -f "$marker/classpath.txt" ] || die "no cached classpath for $HEAD; build in the 24Gi pod first"
  [ "$(cat "$marker/ran_sha")" = "$HEAD" ] || die "classpath sha does not match $HEAD"
fi

# --- one query ---------------------------------------------------------------

time_left() {
  echo $(( DEADLINE - ($(date +%s) - STARTED_AT) ))
}

query_seconds() {
  log=$1
  awk '
    /^QUERY_S / { q[++n] = $2 }
    /Run Time/ {
      # Only the elapsed time. The line also gives user and sys, which are CPU time.
      for (i = 1; i < NF; i++) if ($i == "real") {
        t = $(i + 1)
        gsub(/[^0-9.]/, "", t)
        if (t != "") q[++n] = t
      }
    }
    END {
      if (n == 0) { print ""; exit }
      print q[1]
    }
  ' "$log"
}

warm_median() {
  log=$1
  awk '
    /^QUERY_S / { q[++n] = $2 }
    /Run Time/ {
      # Only the elapsed time. The line also gives user and sys, which are CPU time.
      for (i = 1; i < NF; i++) if ($i == "real") {
        t = $(i + 1)
        gsub(/[^0-9.]/, "", t)
        if (t != "") q[++n] = t
      }
    }
    END {
      if (n < 5) exit
      # Median of the last three (indexes n-2, n-1, n).
      a = q[n - 2]; b = q[n - 1]; c = q[n]
      if (a > b) { t = a; a = b; b = t }
      if (b > c) { t = b; b = c; c = t }
      if (a > b) { t = a; a = b; b = t }
      print b
    }
  ' "$log"
}

sample_max() {
  file=$1
  key=$2
  awk -v key="$key" '
    $1 == key && $2 != "na" && $2 + 0 == $2 { if ($2 + 0 > max) max = $2 + 0; seen = 1 }
    END { if (seen) printf "%.0f\n", max; else print "na" }
  ' "$file"
}

write_done() {
  q=$1
  outcome=$2
  process=$3
  qsec=$4
  code=$5
  peak=$6
  anon=$7
  du=$8
  wbytes=$9
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$ENGINE" "$MEMORY" "$RUN_N" "$q" "$outcome" "$process" "$qsec" \
    "$peak" "$anon" "$du" "$wbytes" "$code" > "$OUT/$q.done"
  cat "$OUT/$q.done" >> "$OUT/runs.tsv"
  sync || true
}

close_killed() {
  q=$1
  write_done "$q" killed "" "" 137 "" "" "" ""
  echo "closed $q as killed" >> "$OUT/meta.txt"
}

prepare_spill() {
  rm -rf "$SPILL"
  mkdir -p "$SPILL" "$TMPDIR_SPILL"
}

command_to() {
  dest=$1
  shift
  {
    env | awk -F= '$1 ~ /^(SCARLET_|SPARK_|MEMORY_)/ || $1 == "PROFILE_DIR" { print }' | sort
    echo "--"
    printf '%s\n' "$*"
  } > "$dest"
}

# Best-effort argv of the engine process. A missing /proc does not fail the run.
capture_cmdlines() {
  root=$1
  dest=$2
  [ -d "/proc/$root" ] || return 0
  : > "$dest"
  for d in /proc/[0-9]*; do
    pid=${d##*/}
    cur=$pid
    seen=0
    i=0
    while [ "$i" -lt 8 ] && [ -n "$cur" ] && [ "$cur" != 0 ]; do
      if [ "$cur" = "$root" ]; then
        seen=1
        break
      fi
      cur=$(awk '/^PPid:/ { print $2; exit }' "/proc/$cur/status" 2>/dev/null || echo 0)
      i=$(( i + 1 ))
    done
    if [ "$seen" = 1 ]; then
      tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true
      echo
    fi
  done >> "$dest" 2>/dev/null || true
}

run_child() {
  q=$1
  shift
  log="$OUT/$q.log"
  rows="$OUT/$q.rows"
  sample="$OUT/$q.sample"
  cmdf="$OUT/$q.cmd"
  command_to "$cmdf" "$@"
  prepare_spill
  : > "$log"
  echo "$q $(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$OUT/$q.started"
  sync || true
  before=$(oom_now)
  sh "$HERE/memory-sample.sh" "$CGROUP" "$SPILL" "$sample" >/dev/null 2>&1 &
  spid=$!
  start=$(now_s)
  set +e
  timeout "$TIMEOUT_S" sh -c 'if [ -w /proc/self/oom_score_adj ]; then echo 1000 > /proc/self/oom_score_adj || true; fi; exec "$@"' _ "$@" >> "$log" 2>&1 < /dev/null &
  cpid=$!
  (
    sleep "${BENCH_CMDLINE_DELAY:-0.4}"
    capture_cmdlines "$cpid" "$OUT/$q.cmdline"
  ) >/dev/null 2>&1 &
  capid=$!
  wait "$cpid"
  code=$?
  set -e
  end=$(now_s)
  kill "$spid" 2>/dev/null || true
  wait "$spid" 2>/dev/null || true
  wait "$capid" 2>/dev/null || true
  after=$(oom_now)
  delta=$(( after - before ))
  if [ "$delta" -lt 0 ]; then delta=0; fi
  outcome=$(sh "$HERE/memory-classify.sh" "$code" "$log" "$delta")
  # An engine that names a positive row count and leaves an empty file did not
  # finish the write. DuckDB writes the file itself and prints no ROWS line.
  if [ "$outcome" = ok ] && [ ! -s "$rows" ]; then
    rows_n=$(awk '/^ROWS / { print $2; exit }' "$log")
    if [ -n "${rows_n:-}" ] && [ "$rows_n" != 0 ]; then
      outcome=error
    fi
  fi
  process=$(awk -v a="$start" -v b="$end" 'BEGIN { printf "%.3f", b - a }')
  qsec=$(query_seconds "$log")
  if [ "$WARM" = 1 ]; then
    median=$(warm_median "$log" || true)
    {
      echo "median_last3=${median:-}"
      awk '/^QUERY_S / { print } /Run Time/ { print }' "$log"
    } > "$OUT/$q.warm"
  fi
  find "$SPILL" -type f -exec wc -c {} + > "$OUT/$q.files" 2>/dev/null || true
  peak=$(sample_max "$sample" peak)
  anon=$(sample_max "$sample" anon)
  du=$(sample_max "$sample" du)
  w0=$(awk '$1 == "wbytes" && $2 != "na" { print $2; exit }' "$sample")
  w1=$(awk '$1 == "wbytes" && $2 != "na" { v = $2 } END { print v }' "$sample")
  wbytes=$(wbytes_delta "${w0:-}" "${w1:-}")
  write_done "$q" "$outcome" "$process" "$qsec" "$code" "$peak" "$anon" "$du" "$wbytes"
  samples=$(grep -c '^peak ' "$sample" || true)
  echo "samples $q ${samples:-0}" >> "$OUT/meta.txt"
  echo "query $q outcome=$outcome exit=$code" | tee -a "$OUT/meta.txt"
}

java_bin() {
  if [ -n "${BENCH_JAVA:-}" ]; then
    echo "$BENCH_JAVA"
  elif [ -x /usr/bin/java ]; then
    echo /usr/bin/java
  elif command -v java >/dev/null 2>&1; then
    command -v java
  else
    die "java not found"
  fi
}

warm_runs() {
  if [ "$WARM" = 1 ]; then
    echo 5
  else
    echo 1
  fi
}

launch_scarlet() {
  q=$1
  sql=$(query_sql "$q")
  [ -f "$sql" ] || die "missing $sql"
  schema="$DATA/schema.tsv"
  profile_dir="$DATA"
  tables=""
  if [ "$SUITE" = click ]; then
    [ -f "$DATA/$HITS_FILE" ] || die "missing $DATA/$HITS_FILE"
    schema="$HERE/click-schema.tsv"
    # MemoryQuery reads $PROFILE_DIR/<table>.parquet, so stage one view.
    profile_dir="$ROOT/work/click-view"
    rm -rf "$profile_dir"
    mkdir -p "$profile_dir"
    ln -s "$DATA/$HITS_FILE" "$profile_dir/hits.parquet"
    tables=hits
  fi
  [ -f "$schema" ] || die "missing $schema"
  mib=""
  pool=""
  spill=0
  if [ "$SETTINGS" = tuned ]; then
    case ${BENCH_XMX_PCT:-} in 60|75) ;; *) die "scarlet needs BENCH_XMX_PCT 60 or 75" ;; esac
    case ${BENCH_POOL_PCT:-} in 50|70) ;; *) die "scarlet needs BENCH_POOL_PCT 50 or 70" ;; esac
    mib=$(memory_mib "$want" "$BENCH_XMX_PCT")
    pool=$BENCH_POOL_PCT
    spill=1
  fi
  rows="$OUT/$q.rows"
  mkdir -p "$(dirname "$rows")"
  java=$(java_bin)
  cp_text=$(cat "$CACHE/builds/$HEAD/classpath.txt")
  # No -Xms and no AlwaysPreTouch. G1 on both JVM engines, tuned and default.
  set -- "$java" -XX:+UseG1GC -Djava.io.tmpdir="$TMPDIR_SPILL"
  if [ -n "$mib" ]; then
    set -- "$@" -Xmx"${mib}m" -Dscarlet.memory.limit="${pool}%"
  fi
  set -- "$@" -cp "$cp_text" com.ewoodbury.scarlet.execution.MemoryQuery
  # SF100 keeps the engine defaults under the shared spill cap: 1024 files,
  # 8 GiB in one store, fan-in 8. The 64Gi emptyDir stays the shared cap.
  store_bytes=""
  store_files=""
  store_fan=""
  if [ "$PART" = tpch-sf100 ]; then
    store_bytes=8589934592
    store_files=1024
    store_fan=8
  fi
  SCARLET_SPILL=$spill \
    SCARLET_SPILL_DIR="$SPILL" \
    SCARLET_SPILL_CAP="$CAP_BYTES" \
    SCARLET_SPILL_STORE_BYTES="$store_bytes" \
    SCARLET_SPILL_FILES="$store_files" \
    SCARLET_SPILL_FAN_IN="$store_fan" \
    SCARLET_POOL_PCT="${pool:-0}" \
    SCARLET_THREADS=8 \
    SCARLET_WARM_RUNS=$(warm_runs) \
    MEMORY_SQL="$sql" \
    MEMORY_ROWS="$rows" \
    MEMORY_SCHEMA="$schema" \
    MEMORY_TABLES="$tables" \
    PROFILE_DIR="$profile_dir" \
    run_child "$q" "$@"
}

launch_duck() {
  q=$1
  sqlfile=$(query_sql "$q")
  [ -f "$sqlfile" ] || die "missing $sqlfile"
  [ -x "$DUCKDB" ] || die "duckdb CLI not executable at $DUCKDB"
  threads=8
  share=""
  if [ "$SETTINGS" = tuned ]; then
    case ${BENCH_DUCK_MEM_PCT:-} in 60|80) ;; *) die "duckdb needs BENCH_DUCK_MEM_PCT 60 or 80" ;; esac
    case ${BENCH_DUCK_THREADS:-} in 8|4) ;; *) die "duckdb needs BENCH_DUCK_THREADS 8 or 4" ;; esac
    threads=$BENCH_DUCK_THREADS
    share=$(memory_share "$want" "$BENCH_DUCK_MEM_PCT")
  fi
  if [ "$PART" = tpch-sf100 ] && [ "$threads" != 8 ]; then
    die "SF100 duckdb uses 8 threads, the same as scarlet"
  fi
  sql=$(sed 's/[[:space:]]*;[[:space:]]*$//' "$sqlfile")
  script="$OUT/$q.duck.sql"
  rows="$OUT/$q.rows"
  {
    echo "SET threads = $threads;"
    echo "SET temp_directory = '$SPILL';"
    # DuckDB 2.0.1 rejects a bare integer. A trailing B is that many bytes.
    echo "SET max_temp_directory_size = '${CAP_BYTES}B';"
    echo "SET enable_progress_bar = false;"
    if [ "$SETTINGS" = tuned ]; then
      echo "SET memory_limit = '${share}B';"
      echo "SET preserve_insertion_order = false;"
    fi
    echo "SELECT current_setting('memory_limit') AS memory_limit;"
    echo "SELECT current_setting('threads') AS threads;"
    echo "SELECT current_setting('max_temp_directory_size') AS max_temp_directory_size;"
    echo "SELECT current_setting('preserve_insertion_order') AS preserve_insertion_order;"
    # Views, not tables: the query text stays unchanged and the files are read in place.
    if [ "$SUITE" = click ]; then
      echo "CREATE VIEW hits AS SELECT * FROM read_parquet('$DATA/$HITS_FILE');"
    else
      for table in customer lineitem nation orders part partsupp region supplier; do
        echo "CREATE VIEW $table AS SELECT * FROM read_parquet('$DATA/$table.parquet');"
      done
    fi
    echo ".timer on"
    times=$(warm_runs)
    n=0
    while [ "$n" -lt "$times" ]; do
      echo "COPY ("
      printf '%s\n' "$sql"
      echo ") TO '$rows' (FORMAT CSV, HEADER false, DELIMITER ',', QUOTE '\"', ESCAPE '\"', NULL '\\N', FORCE_QUOTE *);"
      n=$(( n + 1 ))
    done
  } > "$script"
  run_child "$q" "$DUCKDB" -batch -bail -no-stdin -init "$script"
}

launch_spark() {
  q=$1
  sql=$(query_sql "$q")
  [ -f "$sql" ] || die "missing $sql"
  [ -x "$SPARK_SUBMIT" ] || die "spark-submit not executable at $SPARK_SUBMIT"
  [ -f "$SPARK_JAR" ] || die "missing $SPARK_JAR"
  rows="$OUT/$q.rows"
  set -- "$SPARK_SUBMIT" --master "local[8]" --class SparkQuery
  set -- "$@" --conf spark.driver.extraJavaOptions=-XX:+UseG1GC
  if [ "$SETTINGS" = tuned ]; then
    case ${BENCH_XMX_PCT:-} in 60|75) ;; *) die "spark needs BENCH_XMX_PCT 60 or 75" ;; esac
    case ${BENCH_SPARK_PARTITIONS:-} in 8|64) ;; *) die "spark needs BENCH_SPARK_PARTITIONS 8 or 64" ;; esac
    mib=$(memory_mib "$want" "$BENCH_XMX_PCT")
    set -- "$@" --driver-memory "${mib}m"
    SPARK_AQE=true
    SPARK_VECTORIZED=true
    SPARK_UI=false
    SPARK_PARTITIONS=$BENCH_SPARK_PARTITIONS
  else
    SPARK_AQE=""
    SPARK_VECTORIZED=""
    SPARK_UI=""
    SPARK_PARTITIONS=""
  fi
  set -- "$@" "$SPARK_JAR"
  USER=spark \
    LOGNAME=spark \
    HADOOP_USER_NAME=spark \
    SPARK_SQL="$sql" \
    SPARK_ROWS="$rows" \
    SPARK_SPILL="$SPILL" \
    PROFILE_DIR="$DATA" \
    SPARK_SUITE="$SUITE" \
    SPARK_HITS="$HITS_FILE" \
    SPARK_PARTITIONS="$SPARK_PARTITIONS" \
    SPARK_AQE="$SPARK_AQE" \
    SPARK_VECTORIZED="$SPARK_VECTORIZED" \
    SPARK_UI="$SPARK_UI" \
    SPARK_WARM_RUNS=$(warm_runs) \
    run_child "$q" "$@"
}

old_ifs=$IFS
IFS=,
for q in $QUERY; do
  IFS=$old_ifs
  [ -n "$q" ] || continue
  if [ -f "$OUT/$q.done" ]; then
    echo "skip $q already done" >> "$OUT/meta.txt"
    continue
  fi
  if [ -f "$OUT/$q.started" ]; then
    close_killed "$q"
    continue
  fi
  left=$(time_left)
  if [ "$left" -lt 700 ]; then
    echo "stop before $q with ${left}s left" | tee -a "$OUT/meta.txt"
    break
  fi
  case $ENGINE in
    scarlet) launch_scarlet "$q" ;;
    duckdb) launch_duck "$q" ;;
    spark) launch_spark "$q" ;;
    *) die "bad engine $ENGINE" ;;
  esac
done
IFS=$old_ifs

echo 0 > "$OUT/exit_code"
