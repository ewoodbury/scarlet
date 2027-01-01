#!/bin/sh
# Resolve a trusted commit and append it to the bench queue.
# Automatic pushes measure the new main once (check mode). A manual run can
# name a same-repo pull request. Fork code is not checked out and not queued.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
out=${GITHUB_OUTPUT:-}
say() {
  if [ -n "$out" ]; then
    printf '%s\n' "$1" >> "$out"
  fi
  echo "$1"
}

if [ "${GITHUB_REPOSITORY:-ewoodbury/scarlet}" != "ewoodbury/scarlet" ]; then
  echo "refusing ${GITHUB_REPOSITORY}" >&2
  exit 1
fi

event=${GITHUB_EVENT_NAME:-workflow_dispatch}
mode=${MODE:-check}
part=${PART:-all}
query=${QUERY:-}
base_in=${BASE_IN:-}
head_in=${HEAD_IN:-}
pr=${PR:-}
id=${BENCH_ID:-}
schedule=${SCHEDULE:-}

case $event in
  push)
    tip=$(git ls-remote https://github.com/ewoodbury/scarlet.git refs/heads/main | awk '{print $1}')
    if [ "${GITHUB_SHA:-}" != "$tip" ]; then
      echo "skip: ${GITHUB_SHA:-unset} is not the tip of main ($tip)"
      say "skip=true"
      exit 0
    fi
    base_in=$tip
    head_in=$tip
    mode=check
    part=all
    query=
    id=${id:-ci-${GITHUB_RUN_ID:-manual}}
    ;;
  schedule)
    # Nightly and weekly comparisons. Head is the tip of main. Nightly base is
    # the last scored commit kept beside the results; weekly base is the fixed
    # commit in reference.txt. A run against itself has nothing to compare.
    tip=$(git ls-remote https://github.com/ewoodbury/scarlet.git refs/heads/main | awk '{print $1}')
    head_in=$tip
    part=$(awk '!/^[ \t]*#/ && /^[ \t]*[^ \t]/ { print $1; exit }' "$HERE/parts.txt")
    part=${part:-all}
    mode=full
    query=
    case $schedule in
      *' 0')
        base_in=$(awk 'NR == 1 { print $1 }' "$HERE/reference.txt")
        ;;
      *)
        last=${LAST_SCORED_FILE:-/data/opencode-state/scarlet-bench-results/.last-scored}
        if [ -f "$last" ]; then
          base_in=$(awk 'NR == 1 { print $1 }' "$last")
        fi
        ;;
    esac
    if [ -z "$base_in" ] || [ "$base_in" = "$head_in" ]; then
      echo "skip: no scored base yet, or base equals head ($head_in)"
      say "skip=true"
      exit 0
    fi
    id=${id:-ci-${GITHUB_RUN_ID:-manual}}
    ;;
  workflow_dispatch)
    if [ -n "$pr" ]; then
      body=$(gh api "repos/ewoodbury/scarlet/pulls/$pr")
      owner=$(printf '%s' "$body" | jq -r '.head.repo.full_name // empty')
      assoc=$(printf '%s' "$body" | jq -r '.author_association // empty')
      pr_head=$(printf '%s' "$body" | jq -r '.head.sha // empty')
      pr_base=$(printf '%s' "$body" | jq -r '.base.sha // empty')
      if [ "$owner" != "ewoodbury/scarlet" ]; then
        echo "refusing pull request $pr from $owner" >&2
        exit 1
      fi
      case $assoc in
        OWNER|MEMBER|COLLABORATOR) ;;
        *)
          echo "refusing pull request $pr association $assoc" >&2
          exit 1
          ;;
      esac
      if [ -z "$base_in" ]; then
        base_in=$pr_base
      fi
      if [ -z "$head_in" ]; then
        head_in=$pr_head
      fi
    fi
    if [ -z "$head_in" ]; then
      head_in=${GITHUB_SHA:-}
    fi
    if [ -z "$base_in" ]; then
      base_in=$head_in
    fi
    id=${id:-ci-${GITHUB_RUN_ID:-manual}}
    ;;
  *)
    echo "refusing event $event" >&2
    exit 1
    ;;
esac

if [ -z "$base_in" ] || [ -z "$head_in" ]; then
  echo "could not resolve the commits" >&2
  exit 1
fi

"$HERE/enqueue.sh" "$base_in" "$head_in" "$part" "$query" "$mode" "$id"
say "skip=false"
say "id=$id"
say "dir=/data/opencode-state/scarlet-bench-results/$id"
