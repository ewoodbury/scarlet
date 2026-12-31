#!/usr/bin/env bash
# Check binary compatibility of every published module against a local
# baseline built from the commit pinned as mimaBaselineCommit in build.sbt.
#
# Usage: scripts/check-binary-compatibility.sh [--force]
#
# The baseline JARs live under target/mima-baseline/<commit SHA>. They are
# built once, from a detached worktree at that SHA, by running sbt package in
# the baseline checkout; nothing is fetched from a remote repository. Both
# sides carry version 0.1.0-SNAPSHOT, so the JARs are keyed by commit SHA.
# Pass --force to rebuild them. MIMA_BASELINE_DIR overrides the baseline
# directory; when set, the baseline is not rebuilt and must already contain
# one JAR per published module.
set -euo pipefail

cd "$(dirname "$0")/.."

PUBLISHED_PROJECTS="scarlet scarlet-api scarlet-core scarlet-runtime scarlet-execution scarlet-columnar scarlet-sql scarlet-io scarlet-parquet"

BASELINE_COMMIT="$(grep -m1 '^val mimaBaselineCommit = "' build.sbt | sed -E 's/^val mimaBaselineCommit = "([^"]+)".*/\1/')"
if [[ ! "$BASELINE_COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
  echo "error: could not read a full commit SHA from mimaBaselineCommit in build.sbt" >&2
  exit 1
fi

BASELINE_DIR="${MIMA_BASELINE_DIR:-target/mima-baseline/$BASELINE_COMMIT}"
FORCE=0
for arg in "$@"; do
  case "$arg" in
    --force) FORCE=1 ;;
    *) echo "error: unknown argument: $arg" >&2; exit 1 ;;
  esac
done

baseline_complete() {
  local project
  for project in $PUBLISHED_PROJECTS; do
    if [[ -z "$(find "$BASELINE_DIR" -maxdepth 1 -name "${project}_*.jar" -print -quit 2>/dev/null)" ]]; then
      return 1
    fi
  done
  return 0
}

build_baseline() {
  local package_commands project jar
  # Global, not local: the EXIT trap runs after this function returns.
  MIMA_WORKTREE="$(mktemp -d /tmp/scarlet-mima-baseline.XXXXXX)"
  trap 'git worktree remove --force "${MIMA_WORKTREE:-}" >/dev/null 2>&1 || true' EXIT
  git worktree add --detach "$MIMA_WORKTREE" "$BASELINE_COMMIT" >/dev/null
  package_commands=""
  for project in $PUBLISHED_PROJECTS; do
    package_commands="$package_commands;$project/package"
  done
  (cd "$MIMA_WORKTREE" && sbt -batch "$package_commands")
  mkdir -p "$BASELINE_DIR"
  for project in $PUBLISHED_PROJECTS; do
    jar="$(find "$MIMA_WORKTREE/modules/$project/target" -maxdepth 2 -name "${project}_3-*.jar" -print -quit)"
    if [[ -z "$jar" ]]; then
      echo "error: baseline build produced no JAR for $project" >&2
      exit 1
    fi
    cp "$jar" "$BASELINE_DIR/"
  done
}

if [[ -n "${MIMA_BASELINE_DIR:-}" ]]; then
  if ! baseline_complete; then
    echo "error: MIMA_BASELINE_DIR=$MIMA_BASELINE_DIR is missing baseline JARs for $BASELINE_COMMIT" >&2
    exit 1
  fi
elif [[ "$FORCE" -eq 1 ]] || ! baseline_complete; then
  build_baseline
fi

check_commands=""
for project in $PUBLISHED_PROJECTS; do
  check_commands="$check_commands;$project/mimaReportBinaryIssues"
done
sbt -batch "$check_commands"
