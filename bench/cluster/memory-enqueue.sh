#!/bin/sh
# Append one memory-comparison job to the bench queue. Does not create a Job.
#   memory-enqueue.sh <sha> <engine> <memory> <queries> [flags]
#
# engine: scarlet, duckdb, spark, or build
# memory: 512Mi, 1Gi, 2Gi, 4Gi, 8Gi, or 24Gi. SF100 uses 32Gi.
# queries: Q1,Q6 or empty for a build
#
# Flags, each optional except where the settings require them:
#   --suite tpch|click           default is tpch
#   --hits 1m|10m                click only, default 1m
#   --scale 10|100               default is 10. 100 is TPC-H at 32Gi.
#   --settings tuned|default     default is tuned
#   --xmx-pct 60|75              scarlet and spark, tuned only
#   --pool-pct 50|70             scarlet, tuned only
#   --duck-mem-pct 60|80         duckdb, tuned only
#   --duck-threads 8|4           duckdb; default runs stay at 8
#   --spark-partitions 8|64      spark, tuned only
#   --run 1|2|3                  default 1
#   --warm 0|1                   default 0
#   --id NAME
# The spill cap is 64Gi for every job. It is not a flag.
set -eu

SHA=${1:?sha}
ENGINE=${2:?engine}
MEMORY=${3:?memory}
QUERIES=${4-}
shift $(( $# < 4 ? $# : 4 ))

SUITE=tpch
SCALE=10
HITS=""
SETTINGS=tuned
XMX=""
POOL=""
DUCK_MEM=""
DUCK_THREADS=""
SPARK_PARTS=""
RUN=1
WARM=0
ID=${BENCH_ID:-}
QUEUE_DIR=${QUEUE_DIR:-/data/opencode-state/scarlet-bench-queue/pending}
RESULTS_ROOT=${RESULTS_ROOT:-/data/opencode-state/scarlet-bench-results}
SPILL=64Gi

while [ $# -gt 0 ]; do
  case $1 in
    --suite) SUITE=${2:?}; shift 2 ;;
    --scale) SCALE=${2:?}; shift 2 ;;
    --hits) HITS=${2:?}; shift 2 ;;
    --settings) SETTINGS=${2:?}; shift 2 ;;
    --xmx-pct) XMX=${2:?}; shift 2 ;;
    --pool-pct) POOL=${2:?}; shift 2 ;;
    --duck-mem-pct) DUCK_MEM=${2:?}; shift 2 ;;
    --duck-threads) DUCK_THREADS=${2:?}; shift 2 ;;
    --spark-partitions) SPARK_PARTS=${2:?}; shift 2 ;;
    --run) RUN=${2:?}; shift 2 ;;
    --warm) WARM=${2:?}; shift 2 ;;
    --id) ID=${2:?}; shift 2 ;;
    *) echo "memory-enqueue: unknown flag $1" >&2; exit 1 ;;
  esac
done

valid_sha() {
  case $1 in
    *[!0-9a-fA-F]*|"") return 1 ;;
  esac
  n=$(printf '%s' "$1" | wc -c | tr -d ' ')
  [ "$n" -ge 7 ] && [ "$n" -le 40 ]
}

die() { echo "memory-enqueue: $*" >&2; exit 1; }

valid_sha "$SHA" || die "bad sha"
case $ENGINE in
  scarlet|duckdb|spark|build) ;;
  *) die "engine must be scarlet, duckdb, spark, or build" ;;
esac
case $SCALE in
  10|100) ;;
  *) die "scale must be 10 or 100" ;;
esac
if [ "$SCALE" = 100 ]; then
  [ "$SUITE" = tpch ] || die "SF100 is tpch"
  [ "$ENGINE" != build ] || die "a build is not an SF100 measurement"
  [ "$MEMORY" = 32Gi ] || die "SF100 uses the 32Gi container"
  PART=tpch-sf100
else
  case $MEMORY in
    512Mi|1Gi|2Gi|4Gi|8Gi|24Gi) ;;
    *) die "memory must be 512Mi, 1Gi, 2Gi, 4Gi, 8Gi, or 24Gi" ;;
  esac
  PART=tpch-sf10
fi
case $SETTINGS in
  tuned|default) ;;
  *) die "settings must be tuned or default" ;;
esac
case $SUITE in
  tpch|click) ;;
  *) die "suite must be tpch or click" ;;
esac
if [ "$SUITE" = tpch ]; then
  [ -z "$HITS" ] || die "tpch takes no --hits"
  HITS=1m
else
  case $HITS in
    ""|1m|10m) ;;
    *) die "hits must be 1m or 10m" ;;
  esac
  HITS=${HITS:-1m}
fi
case $RUN in
  1|2|3) ;;
  *) die "run must be 1, 2, or 3" ;;
esac
case $WARM in
  0|1) ;;
  *) die "warm must be 0 or 1" ;;
esac
case $QUERIES in
  *[!A-Za-z0-9,]*) die "queries must be letters, digits, and commas" ;;
esac

if [ "$ENGINE" = build ]; then
  [ "$MEMORY" = 24Gi ] || die "a build uses the 24Gi pod"
  [ -z "$QUERIES" ] || die "a build takes no queries"
  [ "$SETTINGS" = default ] || die "a build is not a tuned run"
  [ -z "$XMX$POOL$DUCK_MEM$DUCK_THREADS$SPARK_PARTS" ] || die "a build takes no engine knobs"
else
  [ -n "$QUERIES" ] || die "name at least one query"
fi

if [ "$SETTINGS" = default ]; then
  [ -z "$XMX$POOL$DUCK_MEM$SPARK_PARTS" ] || die "a default run does not take tuning knobs"
  if [ -n "$DUCK_THREADS" ] && [ "$DUCK_THREADS" != 8 ]; then
    die "a default run keeps 8 threads"
  fi
  DUCK_THREADS=""
else
  case $ENGINE in
    scarlet)
      case $XMX in 60|75) ;; *) die "scarlet needs --xmx-pct 60 or 75" ;; esac
      case $POOL in 50|70) ;; *) die "scarlet needs --pool-pct 50 or 70" ;; esac
      [ -z "$DUCK_MEM$DUCK_THREADS$SPARK_PARTS" ] || die "scarlet does not take duck or spark knobs"
      ;;
    duckdb)
      case $DUCK_MEM in 60|80) ;; *) die "duckdb needs --duck-mem-pct 60 or 80" ;; esac
      case $DUCK_THREADS in 8|4) ;; *) die "duckdb needs --duck-threads 8 or 4" ;; esac
      if [ "$SCALE" = 100 ] && [ "$DUCK_THREADS" != 8 ]; then
        die "SF100 duckdb uses 8 threads, the same as scarlet"
      fi
      [ -z "$XMX$POOL$SPARK_PARTS" ] || die "duckdb does not take jvm or spark knobs"
      ;;
    spark)
      case $XMX in 60|75) ;; *) die "spark needs --xmx-pct 60 or 75" ;; esac
      case $SPARK_PARTS in 8|64) ;; *) die "spark needs --spark-partitions 8 or 64" ;; esac
      if [ "$SCALE" = 100 ] && [ "$SPARK_PARTS" != 8 ]; then
        die "SF100 spark uses 8 partitions, the same thread count as scarlet"
      fi
      [ -z "$POOL$DUCK_MEM$DUCK_THREADS" ] || die "spark does not take pool or duck knobs"
      ;;
    build) ;;
  esac
fi

if [ -z "$ID" ]; then
  if command -v od >/dev/null 2>&1; then
    suffix=$(od -An -N2 -tx1 /dev/urandom | tr -d ' \n')
  else
    suffix=$$
  fi
  ID="m$(date -u +%Y%m%dT%H%M%SZ)-$suffix"
fi
case $ID in
  *[!A-Za-z0-9._-]*|"") die "bad id" ;;
esac

mkdir -p "$QUEUE_DIR" "$RESULTS_ROOT"
if [ -e "$QUEUE_DIR/$ID" ]; then
  die "$ID is already queued"
fi
queued_at=$(date +%s)
BUILD=0
if [ "$ENGINE" = build ]; then
  BUILD=1
fi
tmp="$QUEUE_DIR/.$ID.tmp"
cat > "$tmp" <<EOF
id=$ID
queued_at=$queued_at
base=$SHA
head=$SHA
part=$PART
suite=$SUITE
hits=$HITS
query=$QUERIES
mode=memory
engine=$ENGINE
memory=$MEMORY
settings=$SETTINGS
xmx_pct=$XMX
pool_pct=$POOL
duck_mem_pct=$DUCK_MEM
duck_threads=$DUCK_THREADS
spark_partitions=$SPARK_PARTS
run_n=$RUN
spill_cap=$SPILL
warm=$WARM
build=$BUILD
EOF
mv "$tmp" "$QUEUE_DIR/$ID"
echo "queued $ID"
echo "queue $QUEUE_DIR/$ID"
echo "results $RESULTS_ROOT/$ID"
