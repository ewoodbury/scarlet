#!/bin/sh
# Append one measurement to the bench queue. Does not create a Job.
# Usage: enqueue.sh <base-sha> <head-sha> [part] [query] [mode] [id]
set -eu

BASE=${1:?base sha}
HEAD=${2:?head sha}
PART=${3:-all}
QUERY=${4:-}
# Results print an empty list as query=all, so accept that spelling.
if [ "$QUERY" = all ]; then QUERY=""; fi
MODE=${5:-full}
ID=${6:-${BENCH_ID:-}}
QUEUE_DIR=${QUEUE_DIR:-/data/opencode-state/scarlet-bench-queue/pending}
RESULTS_ROOT=${RESULTS_ROOT:-/data/opencode-state/scarlet-bench-results}

valid_sha() {
  case $1 in
    *[!0-9a-fA-F]*|"") return 1 ;;
  esac
  n=$(printf '%s' "$1" | wc -c | tr -d ' ')
  [ "$n" -ge 7 ] && [ "$n" -le 40 ]
}

valid_sha "$BASE" || { echo "enqueue: bad base sha" >&2; exit 1; }
valid_sha "$HEAD" || { echo "enqueue: bad head sha" >&2; exit 1; }
case $PART in
  all|tpch|click|tpcds|tpch-sf10|click-10m|click-100m) ;;
  *) echo "enqueue: part must be all, tpch, click, tpcds, tpch-sf10, click-10m, or click-100m" >&2; exit 1 ;;
esac
case $MODE in
  full|check|target|first-run) ;;
  *) echo "enqueue: mode must be full, check, target, or first-run" >&2; exit 1 ;;
esac
case $QUERY in
  *[!A-Za-z0-9,]*) echo "enqueue: query must be letters, digits, and commas" >&2; exit 1 ;;
esac
if [ "$MODE" = "target" ] && [ -z "$QUERY" ]; then
  echo "enqueue: target mode needs a query list" >&2
  exit 1
fi
if [ -z "$ID" ]; then
  if command -v od >/dev/null 2>&1; then
    suffix=$(od -An -N2 -tx1 /dev/urandom | tr -d ' \n')
  else
    suffix=$$
  fi
  ID="q$(date -u +%Y%m%dT%H%M%SZ)-$suffix"
fi
case $ID in
  *[!A-Za-z0-9._-]*|"") echo "enqueue: bad id" >&2; exit 1 ;;
esac

mkdir -p "$QUEUE_DIR" "$RESULTS_ROOT"
if [ -e "$QUEUE_DIR/$ID" ]; then
  echo "enqueue: $ID is already queued" >&2
  exit 1
fi
queued_at=$(date +%s)
tmp="$QUEUE_DIR/.$ID.tmp"
cat > "$tmp" <<EOF
id=$ID
queued_at=$queued_at
base=$BASE
head=$HEAD
part=$PART
query=$QUERY
mode=$MODE
EOF
mv "$tmp" "$QUEUE_DIR/$ID"
echo "queued $ID"
echo "queue $QUEUE_DIR/$ID"
echo "results $RESULTS_ROOT/$ID"
