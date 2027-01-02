#!/bin/sh
# Render job-memory.yaml from one queue file. Prints the manifest on stdout.
#   memory-render.sh <queue-file>
set -eu

file=${1:?queue file}
HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
template=$HERE/job-memory.yaml

item_id=""
item_base=""
item_head=""
item_query=""
item_queued=""
item_engine=""
item_memory=""
item_settings=""
item_xmx=""
item_pool=""
item_duck_mem=""
item_duck_threads=""
item_spark_parts=""
item_run=""
item_spill=""
item_warm=""
item_build=""
item_mode=""
item_suite=""
item_hits=""
item_part=""

while IFS='=' read -r key value; do
  case $key in
    id) item_id=$value ;;
    base) item_base=$value ;;
    head) item_head=$value ;;
    query) item_query=$value ;;
    queued_at) item_queued=$value ;;
    mode) item_mode=$value ;;
    engine) item_engine=$value ;;
    memory) item_memory=$value ;;
    settings) item_settings=$value ;;
    xmx_pct) item_xmx=$value ;;
    pool_pct) item_pool=$value ;;
    duck_mem_pct) item_duck_mem=$value ;;
    duck_threads) item_duck_threads=$value ;;
    spark_partitions) item_spark_parts=$value ;;
    run_n) item_run=$value ;;
    spill_cap) item_spill=$value ;;
    warm) item_warm=$value ;;
    build) item_build=$value ;;
    suite) item_suite=$value ;;
    hits) item_hits=$value ;;
    part) item_part=$value ;;
    starting|job) ;;
    ""|\#*) ;;
    *) echo "memory-render: bad key $key" >&2; exit 1 ;;
  esac
done < "$file"

[ "$item_mode" = memory ] || { echo "memory-render: mode is not memory" >&2; exit 1; }
[ -n "$item_id" ] && [ -n "$item_base" ] && [ -n "$item_head" ] || {
  echo "memory-render: incomplete item" >&2
  exit 1
}
[ "$item_spill" = 64Gi ] || { echo "memory-render: spill cap must be 64Gi" >&2; exit 1; }
item_suite=${item_suite:-tpch}
item_hits=${item_hits:-1m}
case $item_suite in tpch|click) ;; *) echo "memory-render: bad suite" >&2; exit 1 ;; esac
case $item_hits in 1m|10m) ;; *) echo "memory-render: bad hits" >&2; exit 1 ;; esac
if [ "$item_suite" = tpch ] && [ "$item_hits" != 1m ]; then
  echo "memory-render: tpch takes hits 1m only" >&2; exit 1
fi
item_part=${item_part:-tpch-sf10}
case $item_part in
  tpch-sf10|tpch-sf100) ;;
  *) echo "memory-render: part must be tpch-sf10 or tpch-sf100" >&2; exit 1 ;;
esac
if [ "$item_part" = tpch-sf100 ]; then
  [ "$item_memory" = 32Gi ] || { echo "memory-render: SF100 memory must be 32Gi" >&2; exit 1; }
  [ "$item_suite" = tpch ] || { echo "memory-render: SF100 suite must be tpch" >&2; exit 1; }
  deadline=43200
  query_timeout=7200
else
  case $item_memory in
    512Mi|1Gi|2Gi|4Gi|8Gi|24Gi) ;;
    *) echo "memory-render: bad memory" >&2; exit 1 ;;
  esac
  deadline=4200
  query_timeout=600
fi

sed \
  -e "s|__BASE__|${item_base}|g" \
  -e "s|__HEAD__|${item_head}|g" \
  -e "s|__QUERY__|${item_query}|g" \
  -e "s|__ID__|${item_id}|g" \
  -e "s|__QUEUED_AT__|${item_queued}|g" \
  -e "s|__ENGINE__|${item_engine}|g" \
  -e "s|__MEMORY__|${item_memory}|g" \
  -e "s|__SETTINGS__|${item_settings}|g" \
  -e "s|__XMX_PCT__|${item_xmx}|g" \
  -e "s|__POOL_PCT__|${item_pool}|g" \
  -e "s|__DUCK_MEM_PCT__|${item_duck_mem}|g" \
  -e "s|__DUCK_THREADS__|${item_duck_threads}|g" \
  -e "s|__SPARK_PARTITIONS__|${item_spark_parts}|g" \
  -e "s|__RUN_N__|${item_run}|g" \
  -e "s|__SPILL_CAP__|${item_spill}|g" \
  -e "s|__WARM__|${item_warm}|g" \
  -e "s|__BUILD__|${item_build}|g" \
  -e "s|__SUITE__|${item_suite}|g" \
  -e "s|__HITS__|${item_hits}|g" \
  -e "s|__PART__|${item_part}|g" \
  -e "s|__DEADLINE__|${deadline}|g" \
  -e "s|__TIMEOUT__|${query_timeout}|g" \
  "$template"
