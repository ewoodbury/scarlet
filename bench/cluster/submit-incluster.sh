#!/bin/sh
# Queue, watch, or remove one bench Job from inside the dev pod.
# The pod service account is bound to Role bench-submit. There is no kubectl.
# A second measurement is queued. The host drainer starts it when the slot is free
# and deletes a finished Job after its results are on disk.
# Usage:
#   bench-submit <base-sha> <head-sha> [part] [query] [mode]
#   bench-submit status
#   bench-submit logs [job] [tail-lines|all]
#   bench-submit queue
#   bench-submit rm <job>
set -eu

TOKEN_FILE=/var/run/secrets/kubernetes.io/serviceaccount/token
CA=/var/run/secrets/kubernetes.io/serviceaccount/ca.crt
API=https://kubernetes.default.svc
NS=bench

if [ ! -r "$TOKEN_FILE" ]; then
  echo "bench-submit: no service account token. Run this inside the dev pod." >&2
  exit 1
fi
command -v jq >/dev/null 2>&1 || { echo "bench-submit: jq is required" >&2; exit 1; }
command -v curl >/dev/null 2>&1 || { echo "bench-submit: curl is required" >&2; exit 1; }

TOKEN=$(cat "$TOKEN_FILE")
BIN=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
TMP=${TMPDIR:-/tmp}/bench-submit.$$
mkdir -p "$TMP"
trap 'rm -rf "$TMP"' EXIT

api() {
  method=$1
  path=$2
  ctype=${3:-}
  data=${4:-}
  if [ -n "$ctype" ]; then
    code=$(curl -sS --cacert "$CA" -o "$TMP/body" -w '%{http_code}' \
      -X "$method" \
      -H "Authorization: Bearer $TOKEN" \
      -H "Content-Type: $ctype" \
      ${data:+--data-binary @"$data"} \
      "$API$path")
  else
    code=$(curl -sS --cacert "$CA" -o "$TMP/body" -w '%{http_code}' \
      -X "$method" \
      -H "Authorization: Bearer $TOKEN" \
      "$API$path")
  fi
}

die_body() {
  echo "bench-submit: $1 (HTTP $code)" >&2
  cat "$TMP/body" >&2
  exit 1
}

cmd_status() {
  api GET "/apis/batch/v1/namespaces/$NS/jobs"
  [ "$code" = "200" ] || die_body "cannot list bench jobs"
  jq -r '.items[] | "job\t\(.metadata.name)\tactive=\(.status.active // 0)\tsucceeded=\(.status.succeeded // 0)\tfailed=\(.status.failed // 0)"' "$TMP/body"
  api GET "/api/v1/namespaces/$NS/pods"
  [ "$code" = "200" ] || die_body "cannot list bench pods"
  jq -r '.items[] | "pod\t\(.metadata.name)\t\(.status.phase)"' "$TMP/body"
  echo "results /data/opencode-state/scarlet-bench-results"
  if [ -d /data/opencode-state/scarlet-bench-queue/pending ]; then
    echo "pending:"
    ls /data/opencode-state/scarlet-bench-queue/pending 2>/dev/null || true
  fi
}

cmd_logs() {
  job=${1:-}
  tail=${2:-200}
  if [ -z "$job" ]; then
    api GET "/apis/batch/v1/namespaces/$NS/jobs"
    [ "$code" = "200" ] || die_body "cannot list bench jobs"
    count=$(jq '.items | length' "$TMP/body")
    if [ "$count" -ne 1 ]; then
      echo "bench-submit: $count jobs in bench; pass the job name" >&2
      jq -r '.items[] | .metadata.name' "$TMP/body" >&2
      exit 1
    fi
    job=$(jq -r '.items[0].metadata.name' "$TMP/body")
  fi
  api GET "/api/v1/namespaces/$NS/pods?labelSelector=job-name%3D${job}"
  [ "$code" = "200" ] || die_body "cannot find pods for $job"
  pod=$(jq -r '.items[0].metadata.name // empty' "$TMP/body")
  if [ -z "$pod" ]; then
    echo "bench-submit: no pod for $job" >&2
    saved="/data/opencode-state/scarlet-bench-results/_jobs/${job}.log"
    if [ -f "$saved" ]; then
      echo "saved log $saved"
      cat "$saved"
      return 0
    fi
    exit 1
  fi
  if [ "$tail" = "all" ]; then
    query=""
  else
    case $tail in
      *[!0-9]*) echo "bench-submit: tail must be a number or all" >&2; exit 1 ;;
    esac
    query="?tailLines=$tail"
  fi
  api GET "/api/v1/namespaces/$NS/pods/${pod}/log${query}"
  [ "$code" = "200" ] || die_body "cannot read logs for $pod"
  cat "$TMP/body"
}

cmd_rm() {
  job=${1:-}
  if [ -z "$job" ]; then
    echo "bench-submit: rm needs the job name" >&2
    exit 1
  fi
  case $job in
    scarlet-profile-*) ;;
    *) echo "bench-submit: refusing to delete $job" >&2; exit 1 ;;
  esac
  api GET "/api/v1/namespaces/$NS/pods?labelSelector=job-name%3D${job}"
  [ "$code" = "200" ] || die_body "cannot find pods for $job"
  phase=$(jq -r '.items[0].status.phase // "None"' "$TMP/body")
  case $phase in
    Running|Pending)
      echo "bench-submit: refusing to delete running job $job ($phase)" >&2
      exit 1
      ;;
  esac
  api DELETE "/apis/batch/v1/namespaces/$NS/jobs/${job}?propagationPolicy=Background"
  if [ "$code" != "200" ] && [ "$code" != "202" ]; then
    die_body "cannot delete $job"
  fi
  echo "deleted $job"
}

cmd_submit() {
  enqueue=$BIN/bench-enqueue
  if [ ! -x "$enqueue" ]; then
    enqueue=$BIN/enqueue.sh
  fi
  if [ ! -x "$enqueue" ]; then
    echo "bench-submit: enqueue.sh is not next to this script" >&2
    exit 1
  fi
  "$enqueue" "$@"
  echo "the host drainer starts this when the bench slot is free"
}

case ${1:-} in
  status) cmd_status ;;
  logs) shift; cmd_logs "$@" ;;
  rm) shift; cmd_rm "$@" ;;
  queue) cmd_status ;;
  "")
    echo "usage: bench-submit <base-sha> <head-sha> [all|tpch|click|tpcds|tpch-sf10|click-10m|click-100m] [query] [full|check|target|first-run]" >&2
    echo "       bench-submit status | logs [job] [tail|all] | rm <job>" >&2
    exit 1
    ;;
  *) cmd_submit "$@" ;;
esac
