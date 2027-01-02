#!/bin/sh
# Memory-mode checks with fake engines. No cluster, no sbt, no network.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

fail() {
  echo "FAIL $*" >&2
  exit 1
}

# shellcheck disable=SC1091
. "$HERE/memory-bytes.sh"
[ "$(memory_bytes 2Gi)" = 2147483648 ] || fail "2Gi bytes"
[ "$(memory_bytes 512Mi)" = 536870912 ] || fail "512Mi bytes"
[ "$(memory_bytes 64Gi)" = 68719476736 ] || fail "64Gi bytes"
[ "$(memory_bytes 32Gi)" = 34359738368 ] || fail "32Gi bytes"
[ "$(memory_mib 2147483648 60)" = 1228 ] || fail "60% of 2Gi is not 1228 MiB"
[ "$(memory_mib 2147483648 75)" = 1536 ] || fail "75% of 2Gi is not 1536 MiB"
[ "$(memory_mib 536870912 60)" = 307 ] || fail "60% of 512Mi is not 307 MiB"
[ "$(memory_share 2147483648 60)" = 1288490188 ] || fail "60% byte share of 2Gi"
[ "$(memory_share 536870912 60)" = 322122547 ] || fail "60% byte share of 512Mi"
mib_bytes=$(( 307 * 1048576 ))
[ "$mib_bytes" -le 322122547 ] || fail "307 MiB exceeds 60% of 512Mi"
if memory_bytes 3Gi >/dev/null 2>&1; then fail "3Gi was accepted"; fi

classify() {
  printf 'x\n' > "$TMP/clog"
  if [ -n "${2:-}" ]; then
    printf '%s\n' "$2" > "$TMP/clog"
  fi
  sh "$HERE/memory-classify.sh" "$1" "$TMP/clog" "${3:-0}"
}
[ "$(classify 124 'OutOfMemoryError')" = timeout ] || fail "124 is timeout"
[ "$(classify 137 'java.lang.OutOfMemoryError: Java heap space')" = "out of memory" ] || fail "OOM text wins over 137"
[ "$(classify 137 'signal')" = killed ] || fail "137 is killed"
[ "$(classify 0 'nope' 2)" = killed ] || fail "oom delta is killed"
[ "$(classify 2 'OUTCOME refused')" = refused ] || fail "refused marker"
[ "$(classify 1 'Out of Memory Error: failed to allocate')" = refused ] || fail "duckdb refusal"
[ "$(classify 0 'OUTCOME ok')" = ok ] || fail "ok marker"
[ "$(classify 0 '')" = ok ] || fail "exit 0"
[ "$(classify 1 'boom')" = error ] || fail "plain error"
[ "$(classify 3 'OUTCOME wrong rows')" = "wrong rows" ] || fail "wrong rows"

d=$(sh "$HERE/memory-run.sh" --wbytes-delta 100 2.60522e+09)
[ "$d" = 2605219900 ] || fail "scientific wbytes delta: ${d:-empty}"
d=$(sh "$HERE/memory-run.sh" --wbytes-delta 100 2605220000)
[ "$d" = 2605219900 ] || fail "integer wbytes delta: ${d:-empty}"
d=$(sh "$HERE/memory-run.sh" --wbytes-delta na 10)
[ "$d" = na ] || fail "na wbytes delta: ${d:-empty}"
d=$(sh "$HERE/memory-run.sh" --wbytes-delta 50 10)
[ "$d" = 0 ] || fail "negative wbytes delta: ${d:-empty}"

mkdir -p "$TMP/cg-sample" "$TMP/spill-sample"
printf '8:0 rbytes=1 wbytes=2605220000\n8:1 rbytes=1 wbytes=3\n' > "$TMP/cg-sample/io.stat"
sh "$HERE/memory-sample.sh" "$TMP/cg-sample" "$TMP/spill-sample" "$TMP/sample.out" &
sample_pid=$!
sleep 0.3
kill "$sample_pid" 2>/dev/null || true
wait "$sample_pid" 2>/dev/null || true
got=$(awk '$1 == "wbytes" { print $2; exit }' "$TMP/sample.out")
[ "$got" = 2605220003 ] || fail "sample wbytes not an integer: ${got:-empty}"
case $got in
  *e*|*[!0-9]*) fail "sample wbytes used scientific notation: $got" ;;
esac

python3 - "$HERE/memory-compare.py" "$TMP" <<'PY'
import subprocess, sys, pathlib
script, tmp = sys.argv[1], pathlib.Path(sys.argv[2])
def check(sql, reference, other, want):
    sql_path = tmp / "q.sql"
    ref = tmp / "ref.csv"
    got = tmp / "other.csv"
    sql_path.write_text(sql)
    ref.write_text(reference)
    got.write_text(other)
    out = subprocess.run([sys.executable, script, str(ref), str(got), str(sql_path)], capture_output=True, text=True)
    text = (out.stdout + out.stderr).strip()
    if want not in text:
        raise SystemExit(f"compare wanted {want!r} in {text!r} for {sql!r}")
check("select a", "# types\tdecimal\n\"1.50\"\n", "\"1.5\"\n", "ok")
check("select a", "# types\tfloat\n\"1.0000000001\"\n", "\"1.0\"\n", "ok")
check("select a", "# types\tfloat\n\"1.00000001\"\n", "\"1.0\"\n", "wrong rows")
check("select a", "# types\tinteger\n\"1\"\n", "\"1.0\"\n", "wrong rows")
check("select a", "# types\tinteger\n\"2\"\n\"1\"\n", "\"1\"\n\"2\"\n", "ok")
check("select a order by a", "# types\tinteger\n\"1\"\n\"2\"\n", "\"2\"\n\"1\"\n", "wrong rows")
check("select a -- order by a\n", "# types\tinteger\n\"2\"\n\"1\"\n", "\"1\"\n\"2\"\n", "ok")
check("select (select 1 order by 1) x", "# types\tinteger\n\"2\"\n\"1\"\n", "\"1\"\n\"2\"\n", "ok")
check("select a", "# types\tinteger\n", "", "ok")
check("select a", "# types\tinteger\n", "\"1\"\n", "wrong rows")
bad = subprocess.run([sys.executable, script, str(tmp / "ref.csv"), str(tmp / "other.csv"), str(tmp / "q.sql")], capture_output=True, text=True)
(tmp / "trail.csv").write_text("\"1\",\n")
(tmp / "ref.csv").write_text("# types\tinteger\n\"1\"\n")
(tmp / "q.sql").write_text("select a\n")
trail = subprocess.run([sys.executable, script, str(tmp / "ref.csv"), str(tmp / "trail.csv"), str(tmp / "q.sql")], capture_output=True, text=True)
if trail.returncode == 0:
    raise SystemExit("trailing comma was accepted")
PY

SHA=abcdef0
mkdir -p "$TMP/bin" "$TMP/queue" "$TMP/results"
cat > "$TMP/bin/timeout" <<'EOF'
#!/bin/sh
shift
exec "$@"
EOF
cat > "$TMP/bin/taskset" <<'EOF'
#!/bin/sh
shift 2
exec "$@"
EOF
cat > "$TMP/bin/findmnt" <<'EOF'
#!/bin/sh
path=""
field=FSTYPE
while [ $# -gt 0 ]; do
  case $1 in
    -T) path=$2; shift 2 ;;
    -o) field=$2; shift 2 ;;
    *) shift ;;
  esac
done
if [ -n "${T:-}" ] && [ -f "$T/spill-tmpfs" ]; then
  case $path in
    *spill*) echo tmpfs; exit 0 ;;
  esac
fi
case $field in
  SOURCE) echo /dev/nvme0n1p2 ;;
  *) echo ext4 ;;
esac
EOF
cat > "$TMP/bin/sbt" <<'EOF'
#!/bin/sh
: > "$T/sbt-called"
echo "$PWD/test-classes"
echo "$PWD/lib/engine.jar"
EOF
cat > "$TMP/bin/java" <<'EOF'
#!/bin/sh
printf '%s\n' "$@" > "$T/java.argv"
env | sort > "$T/java.env"
sleep 0.2
printf '"1"\n' > "$MEMORY_ROWS"
echo "QUERY_S 0.010000"
echo "OUTCOME ok"
echo "ROWS 1"
EOF
cat > "$TMP/bin/duckdb" <<'EOF'
#!/bin/sh
init=""
while [ $# -gt 0 ]; do
  case $1 in
    -init) init=$2; shift 2 ;;
    *) shift ;;
  esac
done
n=0
if [ -f "$T/dn" ]; then n=$(cat "$T/dn"); fi
echo $((n + 1)) > "$T/dn"
if [ "$n" = 0 ] && [ -f "$T/kill-first" ]; then
  exit 137
fi
rows=$(sed -n "s/.*TO '\\([^']*\\)'.*/\\1/p" "$init" | head -1)
sleep 0.2
printf '"1"\n' > "$rows"
echo "Run Time (s): real 0.010 user 0.001 sys 0.001"
if [ "${BENCH_WARM:-0}" = 1 ]; then
  for real in 0.050 0.040 0.030 0.020; do
    echo "Run Time (s): real $real user 7.000 sys 9.000"
  done
fi
EOF
cat > "$TMP/bin/spark-submit" <<'EOF'
#!/bin/sh
printf '%s\n' "$@" > "$T/spark.argv"
env | sort > "$T/spark.env"
sleep 0.2
printf '"1"\n' > "$SPARK_ROWS"
echo "QUERY_S 0.010000"
echo "OUTCOME ok"
echo "ROWS 1"
EOF
chmod +x "$TMP/bin/"*
: > "$TMP/bin/spark-query.jar"

enqueue() {
  QUEUE_DIR=$TMP/queue RESULTS_ROOT=$TMP/results sh "$HERE/memory-enqueue.sh" "$@"
}
if enqueue "$SHA" scarlet 3Gi Q6 --xmx-pct 60 --pool-pct 50 --id bad-mem >/dev/null 2>&1; then
  fail "3Gi was queued"
fi
if enqueue "$SHA" spark 2Gi Q6 --xmx-pct 60 --pool-pct 50 --id bad-spark >/dev/null 2>&1; then
  fail "spark accepted a pool knob"
fi
if enqueue "$SHA" scarlet 2Gi Q6 --settings default --xmx-pct 60 --id bad-default >/dev/null 2>&1; then
  fail "default accepted -Xmx"
fi
if enqueue "$SHA" build 2Gi "" --settings default --id bad-build >/dev/null 2>&1; then
  fail "build accepted 2Gi"
fi
enqueue "$SHA" scarlet 2Gi Q6,Q3 --xmx-pct 60 --pool-pct 70 --run 2 --id mem-ok >/dev/null
if enqueue "$SHA" scarlet 2Gi Q6 --suite tpch --hits 1m --xmx-pct 60 --pool-pct 50 --id bad-hits >/dev/null 2>&1; then
  fail "tpch accepted --hits"
fi
enqueue "$SHA" spark 2Gi Q00,Q29 --suite click --hits 10m --xmx-pct 60 --spark-partitions 64 --id click-ok >/dev/null
grep -q '^suite=click$' "$TMP/queue/click-ok" || fail "click item missing suite"
grep -q '^hits=10m$' "$TMP/queue/click-ok" || fail "click item missing hits"
click_rendered=$(sh "$HERE/memory-render.sh" "$TMP/queue/click-ok")
printf '%s\n' "$click_rendered" | grep -q 'BENCH_SUITE' || fail "click render missing BENCH_SUITE"
printf '%s\n' "$click_rendered" | grep -q 'value: "click"' || fail "click render suite: $(printf '%s\n' "$click_rendered" | grep -A1 BENCH_SUITE)"
printf '%s\n' "$click_rendered" | grep -q 'value: "10m"' || fail "click render hits"
grep -q '^mode=memory$' "$TMP/queue/mem-ok" || fail "memory item missing mode"
grep -q '^xmx_pct=60$' "$TMP/queue/mem-ok" || fail "xmx not recorded"
grep -q '^pool_pct=70$' "$TMP/queue/mem-ok" || fail "pool not recorded"
grep -q '^spill_cap=64Gi$' "$TMP/queue/mem-ok" || fail "spill cap"

rendered=$(sh "$HERE/memory-render.sh" "$TMP/queue/mem-ok")
printf '%s\n' "$rendered" | grep -q 'memory: 2Gi' || fail "rendered memory"
printf '%s\n' "$rendered" | grep -q 'memory-run.sh' || fail "rendered command"
printf '%s\n' "$rendered" | grep -q 'activeDeadlineSeconds: 4200' || fail "rendered deadline"
printf '%s\n' "$rendered" | grep -q 'sizeLimit: 64Gi' || fail "rendered spill cap"
printf '%s\n' "$rendered" | grep -q 'cpu: "8"' || fail "rendered cpu"
if printf '%s\n' "$rendered" | grep -q priorityClass; then fail "rendered a priority class"; fi
requests=$(printf '%s\n' "$rendered" | grep -c 'memory: 2Gi')
[ "$requests" = 2 ] || fail "requests and limits were not both 2Gi, count $requests"
grep -q 'memory: 24Gi' "$HERE/job.yaml" || fail "job.yaml lost 24Gi"
grep -q '/opt/bench/run.sh' "$HERE/job.yaml" || fail "job.yaml command changed"
if grep -q __MEMORY__ "$HERE/job.yaml"; then fail "job.yaml gained a memory placeholder"; fi

cat > "$TMP/queue/normal" <<EOF
id=normal1
queued_at=1700000000
base=$SHA
head=$SHA
part=tpch
query=Q1
mode=check
EOF
HARNESS=$HERE QUEUE=$TMP/q2 RESULTS=$TMP/r2 LOCK=$TMP/not-used \
  sh "$HERE/queue.sh" --check-item "$TMP/queue/normal" >/dev/null || fail "normal item rejected"
HARNESS=$HERE QUEUE=$TMP/q2 RESULTS=$TMP/r2 LOCK=$TMP/not-used \
  sh "$HERE/queue.sh" --check-item "$TMP/queue/mem-ok" >/dev/null || fail "memory item rejected"
HARNESS=$HERE QUEUE=$TMP/q2 RESULTS=$TMP/r2 LOCK=$TMP/not-used \
  sh "$HERE/queue.sh" --check-item "$TMP/queue/click-ok" >/dev/null || fail "click memory item rejected"
echo 'weird=1' >> "$TMP/queue/mem-ok"
if HARNESS=$HERE sh "$HERE/queue.sh" --check-item "$TMP/queue/mem-ok" >/dev/null 2>&1; then
  fail "unknown key was accepted"
fi

prepare() {
  name=$1
  T=$TMP/case-$name
  export T
  rm -rf "$T"
  mkdir -p "$T/root/data/tpch-sf-10.0/queries" "$T/root/spill/work" "$T/root/cache/builds/$SHA" \
    "$T/root/work" "$T/cg" "$T/root/opt/memory-tools"
  printf 'select 1;\n' > "$T/root/data/tpch-sf-10.0/queries/Q6.sql"
  printf 'select 2;\n' > "$T/root/data/tpch-sf-10.0/queries/Q3.sql"
  printf 'lineitem\tl_orderkey\tInt32\n' > "$T/root/data/tpch-sf-10.0/schema.tsv"
  for table in customer lineitem nation orders part partsupp region supplier; do
    : > "$T/root/data/tpch-sf-10.0/$table.parquet"
  done
  mkdir -p "$T/root/data/click"
  : > "$T/root/data/click/hits1m.parquet"
  : > "$T/root/data/click/hits10m.parquet"
  echo 2147483648 > "$T/cg/memory.max"
  echo 100 > "$T/cg/memory.peak"
  echo "anon 40" > "$T/cg/memory.stat"
  echo "oom_kill 0" > "$T/cg/memory.events"
  printf '8:0 rbytes=1 wbytes=2605220000\n' > "$T/cg/io.stat"
  echo "$T/root/cache/engine.jar" > "$T/root/cache/builds/$SHA/classpath.txt"
  echo "$SHA" > "$T/root/cache/builds/$SHA/ran_sha"
  : > "$T/root/cache/engine.jar"
}

run_case() {
  name=$1
  shift
  prepare "$name"
  set +e
  env PATH="$TMP/bin:$PATH" \
    BENCH_ROOT="$T/root" BENCH_CGROUP="$T/cg" BENCH_ID="$name" BENCH_HEAD="$SHA" \
    BENCH_JAVA="$TMP/bin/java" BENCH_DUCKDB="$TMP/bin/duckdb" \
    BENCH_SPARK_SUBMIT="$TMP/bin/spark-submit" BENCH_SPARK_JAR="$TMP/bin/spark-query.jar" \
    BENCH_CMDLINE_DELAY=0 BENCH_TIMEOUT=30 \
    "$@" \
    sh "$HERE/memory-run.sh" > "$T/log" 2>&1
  rc=$?
  set -e
  OUT=$T/root/results/$name
}

run_case duck-tuned BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=tuned \
  BENCH_DUCK_MEM_PCT=60 BENCH_DUCK_THREADS=4 PROFILE_QUERY=Q6
[ "$rc" = 0 ] || fail "duck-tuned exited $rc: $(cat "$T/log")"
grep -q 'memory_limit = '"'"'1288490188B'"'" "$OUT/Q6.duck.sql" || fail "duck byte limit: $(cat "$OUT/Q6.duck.sql")"
grep -q 'max_temp_directory_size = '"'"'68719476736B'"'" "$OUT/Q6.duck.sql" || fail "duck spill cap"
grep -q 'preserve_insertion_order = false' "$OUT/Q6.duck.sql" || fail "duck insertion order"
grep -q 'SET threads = 4;' "$OUT/Q6.duck.sql" || fail "duck threads"
grep -q 'CREATE VIEW lineitem AS SELECT \* FROM read_parquet' "$OUT/Q6.duck.sql" \
  || fail "duck did not map lineitem to its parquet file"
awk -F '\t' '$1 == "duckdb" && $2 == "2Gi" && $4 == "Q6" && $5 == "ok" && $11 == "0" { found = 1 } END { exit !found }' \
  "$OUT/Q6.done" || fail "duck done line: $(cat "$OUT/Q6.done")"
if grep -q 'SELECT 1' "$OUT/Q6.cmd"; then fail "duck command still runs SELECT 1"; fi

run_case duck-default BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6
[ "$rc" = 0 ] || fail "duck-default exited $rc"
if grep -q '^SET memory_limit' "$OUT/Q6.duck.sql"; then fail "default duck set memory_limit"; fi

run_case duck-warm BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default \
  BENCH_WARM=1 PROFILE_QUERY=Q6
[ "$rc" = 0 ] || fail "duck-warm exited $rc: $(cat "$T/log")"
grep -q '^median_last3=0.030$' "$OUT/Q6.warm" \
  || fail "duck warm time is not the elapsed time: $(cat "$OUT/Q6.warm")"
if grep -q '^SET preserve_insertion_order' "$OUT/Q6.duck.sql"; then fail "default duck set insertion order"; fi
grep -q "current_setting('memory_limit')" "$OUT/Q6.duck.sql" || fail "default duck did not record memory_limit"
grep -q 'SET threads = 8;' "$OUT/Q6.duck.sql" || fail "default duck threads"
grep -q 'temp_directory' "$OUT/Q6.duck.sql" || fail "default duck temp dir"
grep -q 'CREATE VIEW lineitem AS SELECT \* FROM read_parquet' "$OUT/Q6.duck.sql" \
  || fail "default duck did not map lineitem to its parquet file"

prepare duck-kill
: > "$T/kill-first"
set +e
PATH="$TMP/bin:$PATH" BENCH_ROOT="$T/root" BENCH_CGROUP="$T/cg" BENCH_ID=duck-kill \
  BENCH_HEAD="$SHA" BENCH_DUCKDB="$TMP/bin/duckdb" BENCH_CMDLINE_DELAY=0 \
  BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6,Q3 \
  sh "$HERE/memory-run.sh" > "$T/log" 2>&1
rc=$?
set -e
OUT=$T/root/results/duck-kill
[ "$rc" = 0 ] || fail "duck-kill exited $rc: $(cat "$T/log")"
awk -F '\t' '$4 == "Q6" && $5 == "killed" { found = 1 } END { exit !found }' "$OUT/Q6.done" \
  || fail "first query was not killed: $(cat "$OUT/Q6.done")"
awk -F '\t' '$4 == "Q3" && $5 == "ok" { found = 1 } END { exit !found }' "$OUT/Q3.done" \
  || fail "second query did not continue: $(cat "$OUT/Q3.done")"
[ "$(wc -l < "$OUT/runs.tsv" | tr -d ' ')" = 2 ] || fail "runs.tsv lines"

run_case scarlet-tuned BENCH_ENGINE=scarlet BENCH_MEMORY=2Gi BENCH_SETTINGS=tuned \
  BENCH_XMX_PCT=60 BENCH_POOL_PCT=50 PROFILE_QUERY=Q6
[ "$rc" = 0 ] || fail "scarlet-tuned exited $rc: $(cat "$T/log")"
grep -q -- '-Xmx1228m' "$T/java.argv" || fail "scarlet heap: $(cat "$T/java.argv")"
grep -q -- '-XX:+UseG1GC' "$T/java.argv" || fail "scarlet G1"
grep -q 'scarlet.memory.limit=50%' "$T/java.argv" || fail "scarlet pool"
if grep -q -- '-Xms' "$T/java.argv"; then fail "scarlet set -Xms"; fi
if grep -q AlwaysPreTouch "$T/java.argv"; then fail "scarlet set AlwaysPreTouch"; fi
grep -q '^SCARLET_SPILL=1$' "$T/java.env" || fail "spill was off"
grep -q 'SCARLET_SPILL=1' "$OUT/Q6.cmd" || fail "command file omitted the env"

run_case scarlet-default BENCH_ENGINE=scarlet BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6
[ "$rc" = 0 ] || fail "scarlet-default exited $rc: $(cat "$T/log")"
if grep -q -- '-Xmx' "$T/java.argv"; then fail "default scarlet set -Xmx"; fi
if grep -q 'scarlet.memory.limit' "$T/java.argv"; then fail "default scarlet set the pool"; fi
grep -q '^SCARLET_SPILL=0$' "$T/java.env" || fail "default scarlet spilled"
grep -q -- '-XX:+UseG1GC' "$T/java.argv" || fail "default scarlet G1"

run_case spark-tuned BENCH_ENGINE=spark BENCH_MEMORY=2Gi BENCH_SETTINGS=tuned \
  BENCH_XMX_PCT=60 BENCH_SPARK_PARTITIONS=8 PROFILE_QUERY=Q6
[ "$rc" = 0 ] || fail "spark-tuned exited $rc: $(cat "$T/log")"
grep -q 'local\[8\]' "$T/spark.argv" || fail "spark master"
grep -q -- '--driver-memory' "$T/spark.argv" || fail "spark driver memory"
grep -q '1228m' "$T/spark.argv" || fail "spark heap"
grep -q 'UseG1GC' "$T/spark.argv" || fail "spark G1"
grep -q '^SPARK_AQE=true$' "$T/spark.env" || fail "spark AQE"
grep -q '^SPARK_PARTITIONS=8$' "$T/spark.env" || fail "spark partitions"

run_case spark-default BENCH_ENGINE=spark BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6
[ "$rc" = 0 ] || fail "spark-default exited $rc"
if grep -q -- '--driver-memory' "$T/spark.argv"; then fail "default spark set driver memory"; fi
grep -q '^SPARK_AQE=$' "$T/spark.env" || fail "default spark set AQE: $(grep SPARK_AQE "$T/spark.env")"
grep -q 'UseG1GC' "$T/spark.argv" || fail "default spark G1"
grep -q '^SPARK_SPILL=' "$T/spark.env" || fail "default spark spill dir"

run_case click-duck BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default \
  BENCH_SUITE=click BENCH_HITS=10m PROFILE_QUERY=Q00
[ "$rc" = 0 ] || fail "click-duck exited $rc: $(cat "$T/log")"
grep -q "CREATE VIEW hits AS SELECT \* FROM read_parquet('$T/root/data/click/hits10m.parquet')" "$OUT/Q00.duck.sql" \
  || fail "click duck did not read hits10m: $(cat "$OUT/Q00.duck.sql")"
if grep -q 'CREATE VIEW lineitem' "$OUT/Q00.duck.sql"; then fail "click duck created a TPC-H view"; fi
awk -F '\t' '$4 == "Q00" && $5 == "ok" { found = 1 } END { exit !found }' "$OUT/Q00.done" \
  || fail "click duck done line: $(cat "$OUT/Q00.done")"

run_case click-duck-warm BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default \
  BENCH_SUITE=click BENCH_HITS=1m BENCH_WARM=1 PROFILE_QUERY=Q00
[ "$rc" = 0 ] || fail "click-duck-warm exited $rc: $(cat "$T/log")"
grep -q '^median_last3=0.030$' "$OUT/Q00.warm" \
  || fail "click warm time is not the elapsed time: $(cat "$OUT/Q00.warm")"

run_case click-spark-tuned BENCH_ENGINE=spark BENCH_MEMORY=2Gi BENCH_SETTINGS=tuned \
  BENCH_SUITE=click BENCH_HITS=10m BENCH_XMX_PCT=60 BENCH_SPARK_PARTITIONS=64 PROFILE_QUERY=Q00
[ "$rc" = 0 ] || fail "click-spark-tuned exited $rc: $(cat "$T/log")"
grep -q '^SPARK_SUITE=click$' "$T/spark.env" || fail "click spark suite: $(grep SPARK_SUITE "$T/spark.env")"
grep -q '^SPARK_HITS=hits10m.parquet$' "$T/spark.env" || fail "click spark hits file"
grep -q '^SPARK_PARTITIONS=64$' "$T/spark.env" || fail "click spark partitions"
grep -q '^SPARK_AQE=true$' "$T/spark.env" || fail "click spark AQE"

run_case click-scarlet-tuned BENCH_ENGINE=scarlet BENCH_MEMORY=2Gi BENCH_SETTINGS=tuned \
  BENCH_SUITE=click BENCH_HITS=1m BENCH_XMX_PCT=60 BENCH_POOL_PCT=50 PROFILE_QUERY=Q00
[ "$rc" = 0 ] || fail "click-scarlet-tuned exited $rc: $(cat "$T/log")"
grep -q '^MEMORY_TABLES=hits$' "$T/java.env" || fail "click scarlet tables: $(grep MEMORY_TABLES "$T/java.env")"
grep -q 'click-schema.tsv' "$T/java.env" || fail "click scarlet schema"
[ -L "$T/root/work/click-view/hits.parquet" ] || fail "click scarlet hits view is not a link"
grep -q '^PROFILE_DIR=.*click-view$' "$T/java.env" || fail "click scarlet profile dir"
awk -F '\t' '$4 == "Q00" && $5 == "ok" { found = 1 } END { exit !found }' "$OUT/Q00.done" \
  || fail "click scarlet done line: $(cat "$OUT/Q00.done")"

prepare started
mkdir -p "$T/root/results/started"
echo "Q6 earlier" > "$T/root/results/started/Q6.started"
set +e
PATH="$TMP/bin:$PATH" BENCH_ROOT="$T/root" BENCH_CGROUP="$T/cg" BENCH_ID=started \
  BENCH_HEAD="$SHA" BENCH_DUCKDB="$TMP/bin/duckdb" BENCH_CMDLINE_DELAY=0 \
  BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6 \
  sh "$HERE/memory-run.sh" > "$T/log" 2>&1
rc=$?
set -e
OUT=$T/root/results/started
[ "$rc" = 0 ] || fail "started case exited $rc: $(cat "$T/log")"
awk -F '\t' '$5 == "killed" { found = 1 } END { exit !found }' "$OUT/Q6.done" \
  || fail "started query was not closed"
[ ! -f "$T/dn" ] || fail "started query was rerun"

run_case deadline BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default \
  PROFILE_QUERY=Q6 BENCH_DEADLINE_S=10
[ "$rc" = 0 ] || fail "deadline exited $rc"
[ ! -f "$OUT/Q6.done" ] || fail "deadline still ran the query"
grep -q 'stop before Q6' "$OUT/meta.txt" || fail "deadline did not stop"

run_case tmpfs BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6
: > "$T/spill-tmpfs"
set +e
PATH="$TMP/bin:$PATH" BENCH_ROOT="$T/root" BENCH_CGROUP="$T/cg" BENCH_ID=tmpfs \
  BENCH_HEAD="$SHA" BENCH_DUCKDB="$TMP/bin/duckdb" BENCH_CMDLINE_DELAY=0 \
  BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6 \
  sh "$HERE/memory-run.sh" > "$T/log" 2>&1
rc=$?
set -e
[ "$rc" != 0 ] || fail "tmpfs spill was accepted"
grep -q 'must be a disk' "$T/log" || fail "tmpfs message: $(cat "$T/log")"

run_case mismatch BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6
echo 1 > "$T/cg/memory.max"
set +e
PATH="$TMP/bin:$PATH" BENCH_ROOT="$T/root" BENCH_CGROUP="$T/cg" BENCH_ID=mismatch \
  BENCH_HEAD="$SHA" BENCH_DUCKDB="$TMP/bin/duckdb" BENCH_CMDLINE_DELAY=0 \
  BENCH_ENGINE=duckdb BENCH_MEMORY=2Gi BENCH_SETTINGS=default PROFILE_QUERY=Q6 \
  sh "$HERE/memory-run.sh" > "$T/log" 2>&1
rc=$?
set -e
[ "$rc" != 0 ] || fail "wrong memory.max was accepted"

run_case build-small BENCH_ENGINE=build BENCH_MEMORY=2Gi BENCH_SETTINGS=default \
  BENCH_BUILD=1 PROFILE_QUERY=
[ "$rc" != 0 ] || fail "sbt was allowed in 2Gi"
grep -q 'refusing to run sbt' "$T/log" || fail "build refusal: $(cat "$T/log")"
[ ! -f "$T/sbt-called" ] || fail "sbt ran"

meta=$TMP/close/meta.txt
mkdir -p "$TMP/close"
cat > "$meta" <<EOF
engine=duckdb
memory=2Gi
run=1
EOF
echo started > "$TMP/close/Q6.started"
echo already > "$TMP/close/Q3.done"
sh "$HERE/memory-close.sh" "$TMP/close" >/dev/null
grep -q 'killed' "$TMP/close/Q6.done" || fail "close did not mark Q6"
grep -q '^already$' "$TMP/close/Q3.done" || fail "close rewrote a finished query"

if enqueue "$SHA" scarlet 32Gi Q1 --scale 10 --xmx-pct 60 --pool-pct 50 --id sf10-32 >/dev/null 2>&1; then
  fail "scale 10 accepted 32Gi"
fi
if enqueue "$SHA" scarlet 2Gi Q1 --scale 100 --xmx-pct 60 --pool-pct 50 --id sf-small >/dev/null 2>&1; then
  fail "SF100 accepted 2Gi"
fi
if enqueue "$SHA" duckdb 32Gi Q1 --scale 100 --duck-mem-pct 60 --duck-threads 4 --id sf-threads >/dev/null 2>&1; then
  fail "SF100 duckdb accepted 4 threads"
fi
if enqueue "$SHA" build 32Gi "" --scale 100 --settings default --id sf-build >/dev/null 2>&1; then
  fail "SF100 accepted a build"
fi
enqueue "$SHA" scarlet 32Gi Q1,S1,J1,G1,W1,K1 --scale 100 --xmx-pct 75 --pool-pct 50 --id sf100-s >/dev/null
enqueue "$SHA" duckdb 32Gi Q1,S1,J1,G1,W1,K1 --scale 100 --duck-mem-pct 60 --duck-threads 8 --id sf100-d >/dev/null
grep -q '^part=tpch-sf100$' "$TMP/queue/sf100-s" || fail "scarlet SF100 part"
grep -q '^memory=32Gi$' "$TMP/queue/sf100-s" || fail "scarlet SF100 memory"
grep -q '^part=tpch-sf100$' "$TMP/queue/sf100-d" || fail "duck SF100 part"
grep -q '^duck_threads=8$' "$TMP/queue/sf100-d" || fail "duck SF100 threads"
sf_rendered=$(sh "$HERE/memory-render.sh" "$TMP/queue/sf100-s")
printf '%s\n' "$sf_rendered" | grep -q 'memory: 32Gi' || fail "rendered SF100 memory"
sf_reqs=$(printf '%s\n' "$sf_rendered" | grep -c 'memory: 32Gi')
[ "$sf_reqs" = 2 ] || fail "SF100 requests and limits were not both 32Gi, count $sf_reqs"
printf '%s\n' "$sf_rendered" | grep -q 'value: "tpch-sf100"' || fail "rendered SF100 part"
printf '%s\n' "$sf_rendered" | grep -q 'activeDeadlineSeconds: 43200' || fail "rendered SF100 deadline"
printf '%s\n' "$sf_rendered" | grep -q 'value: "7200"' || fail "rendered SF100 query timeout"
if printf '%s\n' "$sf_rendered" | grep -q 'value: "4200"'; then
  fail "SF100 kept the 70 minute deadline"
fi
HARNESS=$HERE QUEUE=$TMP/q2 RESULTS=$TMP/r2 LOCK=$TMP/not-used \
  sh "$HERE/queue.sh" --check-item "$TMP/queue/sf100-s" >/dev/null || fail "SF100 item rejected"
HARNESS=$HERE QUEUE=$TMP/q2 RESULTS=$TMP/r2 LOCK=$TMP/not-used \
  sh "$HERE/queue.sh" --check-item "$TMP/queue/sf100-d" >/dev/null || fail "SF100 duck item rejected"
cat > "$TMP/queue/sf100-check" <<EOF
id=sf100check
queued_at=1700000000
base=$SHA
head=$SHA
part=tpch-sf100
query=Q1
mode=check
EOF
if HARNESS=$HERE QUEUE=$TMP/q2 RESULTS=$TMP/r2 LOCK=$TMP/not-used \
  sh "$HERE/queue.sh" --check-item "$TMP/queue/sf100-check" >/dev/null 2>&1; then
  fail "SF100 was accepted outside memory mode"
fi

mkdir -p "$TMP/df-low" "$TMP/df-high" "$TMP/sfgen"
cat > "$TMP/df-low/df" <<'EOF'
#!/bin/sh
echo "Filesystem 1K-blocks Used Available"
echo "fake 100 1 1000"
EOF
cat > "$TMP/df-high/df" <<'EOF'
#!/bin/sh
echo "Filesystem 1K-blocks Used Available"
echo "fake 999999999999 1 999999999999"
EOF
chmod +x "$TMP/df-low/df" "$TMP/df-high/df"
if SCALE=100 DRY_RUN=1 PATH="$TMP/df-low:$PATH" GEN_DIR="$TMP/sfgen" \
  sh "$HERE/memory-data.sh" > "$TMP/sf-low.txt" 2> "$TMP/sf-low.err"; then
  fail "SF100 started without 200 GiB free"
fi
grep -q '200 GiB' "$TMP/sf-low.err" || fail "free-space refusal: $(cat "$TMP/sf-low.err")"
SCALE=100 DRY_RUN=1 CHILDREN=3 PATH="$TMP/df-high:$PATH" GEN_DIR="$TMP/sfgen" \
  sh "$HERE/memory-data.sh" > "$TMP/sf-plan.txt"
grep -q '^scale=100$' "$TMP/sf-plan.txt" || fail "dry run scale"
grep -q '^children=3$' "$TMP/sf-plan.txt" || fail "dry run children"
grep -q '^dbgen sf=100 children=3 step=0$' "$TMP/sf-plan.txt" || fail "dry run step 0"
grep -q '^dbgen sf=100 children=3 step=2$' "$TMP/sf-plan.txt" || fail "dry run step 2"
if grep -q 'step=3' "$TMP/sf-plan.txt"; then fail "dry run ran an extra step"; fi
grep -q '^need_kb=209715200$' "$TMP/sf-plan.txt" || fail "dry run free-space floor"
SCALE=10 DRY_RUN=1 PATH="$TMP/df-low:$PATH" GEN_DIR="$TMP/sf10gen" \
  sh "$HERE/memory-data.sh" > "$TMP/sf10-plan.txt"
grep -q '^dbgen sf=10$' "$TMP/sf10-plan.txt" || fail "SF10 dry run"
if grep -q '200 GiB' "$TMP/sf10-plan.txt"; then fail "SF10 required 200 GiB"; fi

echo "ok"
