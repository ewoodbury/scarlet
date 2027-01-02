#!/bin/sh
# Host drainer for the one-pod bench quota. Deletes a finished Job only
# after its pod is gone from Running and Pending, saves the log first, and
# then starts the oldest queued measurement. A running Job is left alone.
set -eu

NS=bench
HARNESS=${HARNESS:-/data/opencode-state/home/.local/share/scarlet-bench}
QUEUE=${QUEUE:-/data/opencode-state/scarlet-bench-queue}
RESULTS=${RESULTS:-/data/opencode-state/scarlet-bench-results}
LOCK=${LOCK:-/home/ethanw/scarlet-bench/drain.lock}
KUBECTL=${KUBECTL:-kubectl}
HOSTWATCH=${HOSTWATCH:-$(CDPATH= cd -- "$(dirname "$0")" && pwd)/hostwatch.pl}

pod_count() {
  $KUBECTL -n "$NS" get pods --no-headers 2>/dev/null | wc -l | tr -d ' '
}

reap() {
  records=$($KUBECTL -n "$NS" get jobs -o jsonpath='{range .items[*]}{.metadata.name}{"|"}{.status.succeeded}{"|"}{.status.failed}{"|"}{.status.active}{"\n"}{end}')
  printf '%s\n' "$records" | while IFS='|' read -r name succeeded failed active; do
    [ -n "${name:-}" ] || continue
    succeeded=${succeeded:-0}
    failed=${failed:-0}
    active=${active:-0}
    case $succeeded in *[!0-9]*) continue ;; esac
    case $failed in *[!0-9]*) continue ;; esac
    case $active in *[!0-9]*) continue ;; esac
    if [ "$active" -ge 1 ]; then
      continue
    fi
    if [ "$succeeded" -lt 1 ] && [ "$failed" -lt 1 ]; then
      continue
    fi
    phases=$($KUBECTL -n "$NS" get pods -l "job-name=$name" -o jsonpath='{range .items[*]}{.status.phase}{" "}{end}')
    busy=0
    for phase in $phases; do
      case $phase in
        Succeeded|Failed) ;;
        *) busy=1 ;;
      esac
    done
    if [ "$busy" -eq 1 ]; then
      echo "keep $name phases=$phases"
      continue
    fi
    echo "reap $name succeeded=$succeeded failed=$failed"
    $KUBECTL -n "$NS" logs "job/$name" > "$RESULTS/_jobs/${name}.log" 2>/dev/null || true
    # Read the id before the Job is gone.
    jid=$($KUBECTL -n "$NS" get job "$name" -o jsonpath='{.metadata.labels.bench\.scarlet\.dev/id}' 2>/dev/null || true)
    $KUBECTL -n "$NS" delete job "$name" --wait=false >/dev/null
    if [ -n "$jid" ] && [ -e "$QUEUE/inflight/$jid" ]; then
      # The container may have died between a query's started file and its
      # done file. Record that query as killed before the item leaves inflight.
      if grep -q '^mode=memory$' "$QUEUE/inflight/$jid" && [ -f "$HARNESS/memory-close.sh" ]; then
        sh "$HARNESS/memory-close.sh" "$RESULTS/$jid" || true
      fi
      mv "$QUEUE/inflight/$jid" "$QUEUE/done/$jid"
      echo "job=$name" >> "$QUEUE/done/$jid"
    fi
  done
}

read_item() {
  file=$1
  item_id=""
  item_base=""
  item_head=""
  item_part=""
  item_query=""
  item_mode=""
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
  item_suite=""
  item_hits=""
  while IFS='=' read -r key value; do
    case $key in
      id) item_id=$value ;;
      base) item_base=$value ;;
      head) item_head=$value ;;
      part) item_part=$value ;;
      query) item_query=$value ;;
      mode) item_mode=$value ;;
      queued_at) item_queued=$value ;;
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
      starting|job) ;;
      ""|\#*) ;;
      *) echo "bad queue key $key in $file" >&2; return 1 ;;
    esac
  done < "$file"
  case $item_id in *[!A-Za-z0-9._-]*|"") return 1 ;; esac
  case $item_base in *[!0-9a-fA-F]*|"") return 1 ;; esac
  case $item_head in *[!0-9a-fA-F]*|"") return 1 ;; esac
  case $item_part in all|tpch|click|tpch-sf10|click-10m|click-100m|tpch-sf100) ;; *) return 1 ;; esac
  case $item_mode in full|check|target|memory|first-run) ;; *) return 1 ;; esac
  case $item_query in *[!A-Za-z0-9,]*) return 1 ;; esac
  case $item_queued in *[!0-9]*|"") return 1 ;; esac
  if [ "$item_mode" = memory ]; then
    memory_item_ok || return 1
  elif [ "$item_part" = tpch-sf100 ]; then
    echo "tpch-sf100 is a memory measurement" >&2
    return 1
  elif [ -n "$item_engine$item_memory$item_settings$item_xmx$item_pool$item_duck_mem$item_duck_threads$item_spark_parts$item_run$item_spill$item_warm$item_build" ]; then
    echo "memory fields on a $item_mode item in $file" >&2
    return 1
  fi
}

# A memory item is one engine, one container limit, and the closed knob set.
memory_item_ok() {
  case $item_engine in scarlet|duckdb|spark|build) ;; *) echo "bad engine in memory item" >&2; return 1 ;; esac
  if [ "$item_part" = tpch-sf100 ]; then
    [ "$item_memory" = 32Gi ] || { echo "SF100 memory must be 32Gi" >&2; return 1; }
    [ "$item_suite" = tpch ] || { echo "SF100 suite must be tpch" >&2; return 1; }
  else
    [ "$item_part" = tpch-sf10 ] || { echo "memory part must be tpch-sf10" >&2; return 1; }
    case $item_memory in 512Mi|1Gi|2Gi|4Gi|8Gi|24Gi) ;; *) echo "bad memory quantity" >&2; return 1 ;; esac
  fi
  case $item_settings in tuned|default) ;; *) echo "bad settings" >&2; return 1 ;; esac
  case $item_run in 1|2|3) ;; *) echo "bad run" >&2; return 1 ;; esac
  case $item_spill in 64Gi) ;; *) echo "bad spill cap" >&2; return 1 ;; esac
  case $item_warm in 0|1) ;; *) echo "bad warm flag" >&2; return 1 ;; esac
  case $item_build in 0|1) ;; *) echo "bad build flag" >&2; return 1 ;; esac
  case $item_suite in ""|tpch|click) ;; *) echo "bad suite in memory item" >&2; return 1 ;; esac
  case $item_hits in ""|1m|10m) ;; *) echo "bad hits in memory item" >&2; return 1 ;; esac
  if [ "$item_suite" = click ] && [ "$item_hits" = 10m ]; then
    : # click at 10m
  elif [ "$item_suite" = tpch ] && [ -n "$item_hits" ] && [ "$item_hits" != 1m ]; then
    echo "tpch takes hits 1m only" >&2; return 1
  fi
  if [ "$item_engine" = build ]; then
    [ "$item_build" = 1 ] && [ "$item_memory" = 24Gi ] && [ -z "$item_query" ] && [ "$item_settings" = default ] || {
      echo "bad build item" >&2
      return 1
    }
    [ -z "$item_xmx$item_pool$item_duck_mem$item_duck_threads$item_spark_parts" ] || {
      echo "build item has knobs" >&2
      return 1
    }
    return 0
  fi
  [ "$item_build" = 0 ] && [ -n "$item_query" ] || { echo "bad memory query item" >&2; return 1; }
  if [ "$item_settings" = default ]; then
    [ -z "$item_xmx$item_pool$item_duck_mem$item_duck_threads$item_spark_parts" ] || {
      echo "default item has knobs" >&2
      return 1
    }
    return 0
  fi
  case $item_engine in
    scarlet)
      case $item_xmx in 60|75) ;; *) echo "bad xmx" >&2; return 1 ;; esac
      case $item_pool in 50|70) ;; *) echo "bad pool" >&2; return 1 ;; esac
      [ -z "$item_duck_mem$item_duck_threads$item_spark_parts" ] || { echo "scarlet has other knobs" >&2; return 1; }
      ;;
    duckdb)
      case $item_duck_mem in 60|80) ;; *) echo "bad duck mem" >&2; return 1 ;; esac
      case $item_duck_threads in 8|4) ;; *) echo "bad duck threads" >&2; return 1 ;; esac
      if [ "$item_part" = tpch-sf100 ] && [ "$item_duck_threads" != 8 ]; then
        echo "SF100 duckdb uses 8 threads" >&2
        return 1
      fi
      [ -z "$item_xmx$item_pool$item_spark_parts" ] || { echo "duckdb has other knobs" >&2; return 1; }
      ;;
    spark)
      case $item_xmx in 60|75) ;; *) echo "bad xmx" >&2; return 1 ;; esac
      case $item_spark_parts in 8|64) ;; *) echo "bad partitions" >&2; return 1 ;; esac
      if [ "$item_part" = tpch-sf100 ] && [ "$item_spark_parts" != 8 ]; then
        echo "SF100 spark uses 8 partitions" >&2
        return 1
      fi
      [ -z "$item_pool$item_duck_mem$item_duck_threads" ] || { echo "spark has other knobs" >&2; return 1; }
      ;;
  esac
}

install_script() {
  if [ "$(pod_count)" != "0" ]; then
    echo "refusing to replace the bench script while a pod exists"
    return 1
  fi
  set -- \
    --from-file=run.sh="$HARNESS/run.sh" \
    --from-file=score.awk="$HARNESS/score.awk" \
    --from-file=interference.sh="$HARNESS/interference.sh" \
    --from-file=known-mismatch.txt="$HARNESS/known-mismatch.txt"
  # Extra files do not change run.sh. A memory pod fails closed if one is missing.
  for extra in memory-run.sh memory-bytes.sh memory-classify.sh memory-sample.sh; do
    if [ -f "$HARNESS/$extra" ]; then
      set -- "$@" --from-file="$extra=$HARNESS/$extra"
    fi
  done
  $KUBECTL -n "$NS" create configmap scarlet-profile-script \
    "$@" \
    --dry-run=client -o yaml | $KUBECTL apply -f -
}

recover_inflight() {
  for file in "$QUEUE/inflight"/*; do
    [ -e "$file" ] || continue
    if grep -q '^job=' "$file"; then
      continue
    fi
    if grep -q '^starting=' "$file" && [ "$(pod_count)" != "0" ]; then
      continue
    fi
    echo "return $(basename "$file") to pending"
    mv "$file" "$QUEUE/pending/$(basename "$file")"
  done
}

submit_one() {
  file=$1
  read_item "$file" || { echo "skip bad item $file"; return 1; }
  if [ "$(pod_count)" != "0" ]; then
    echo "slot busy, leaving $(basename "$file")"
    return 0
  fi
  mv "$file" "$QUEUE/inflight/$item_id"
  if ! install_script; then
    mv "$QUEUE/inflight/$item_id" "$QUEUE/pending/$item_id"
    return 1
  fi
  if [ "$(pod_count)" != "0" ]; then
    echo "slot filled while installing the script"
    mv "$QUEUE/inflight/$item_id" "$QUEUE/pending/$item_id"
    return 0
  fi
  echo "starting=1" >> "$QUEUE/inflight/$item_id"
  if [ "$item_mode" = memory ]; then
    sh "$HARNESS/memory-render.sh" "$QUEUE/inflight/$item_id" > "$QUEUE/.job.yaml" || {
      mv "$QUEUE/inflight/$item_id" "$QUEUE/pending/$item_id"
      return 1
    }
  else
    sed \
      -e "s|__BASE__|${item_base}|g" \
      -e "s|__HEAD__|${item_head}|g" \
      -e "s|__PART__|${item_part}|g" \
      -e "s|__QUERY__|${item_query}|g" \
      -e "s|__MODE__|${item_mode}|g" \
      -e "s|__ID__|${item_id}|g" \
      -e "s|__QUEUED_AT__|${item_queued}|g" \
      "$HARNESS/job.yaml" > "$QUEUE/.job.yaml"
  fi
  if ! name=$($KUBECTL create -f "$QUEUE/.job.yaml" -o jsonpath='{.metadata.name}'); then
    mv "$QUEUE/inflight/$item_id" "$QUEUE/pending/$item_id"
    return 1
  fi
  echo "job=$name" >> "$QUEUE/inflight/$item_id"
  echo "started $name id=$item_id mode=$item_mode"
  watch_host "$item_id" "$name"
}

# Record which containers use the benchmark CPUs. The pod cannot see them.
# It runs off those CPUs, does not hold the drainer lock, and a failure here
# does not affect the measurement.
watch_host() {
  [ -f "$HOSTWATCH" ] && command -v perl >/dev/null 2>&1 || return 0
  mkdir -p "$RESULTS/$1"
  taskset -c 0-7,16-23 perl "$HOSTWATCH" "$RESULTS/$1" "$2" \
    > "$RESULTS/_jobs/$2.hostwatch.log" 2>&1 < /dev/null 9>&- &
}

if [ "${1:-}" = --check-item ]; then
  read_item "${2:?item file}"
  echo "ok $item_id mode=$item_mode"
  exit 0
fi

mkdir -p "$QUEUE/pending" "$QUEUE/inflight" "$QUEUE/done" "$RESULTS/_jobs" "$(dirname "$LOCK")"
exec 9>"$LOCK"
if ! flock -n 9; then
  echo "drainer already running"
  exit 0
fi
echo "drainer $$"

while true; do
  set +e
  recover_inflight
  reap
  count=$(pod_count)
  count_rc=$?
  set -e
  if [ "$count_rc" -eq 0 ] && [ "$count" = "0" ]; then
    next=""
    for file in "$QUEUE/pending"/*; do
      [ -e "$file" ] || continue
      next=$(basename "$file")
      break
    done
    if [ -n "$next" ]; then
      submit_one "$QUEUE/pending/$next" || echo "submit failed for $next"
    fi
  fi
  # Without the lock, or a restart waits for this sleep to end.
  sleep 15 9>&-
done
