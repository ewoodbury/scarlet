#!/bin/sh
# Report one scored run.
#
#   report.sh <result-dir>
#
# Writes the table to $GITHUB_STEP_SUMMARY when set. Then, for each query
# whose decision is a confirmed slower or a mismatch, opens one GitHub issue
# (label bench-slowdown), or adds to the open issue for that query. A run
# whose exit_code is not 0 is reported as one crash issue and its queries
# are not opened separately. `unconfirmed` and `noise` never open an issue.
#
# Uses the gh CLI ($GH, default gh) against $GITHUB_REPOSITORY.
set -eu

GH=${GH:-gh}
dir=${1:?result dir}
if [ ! -f "$dir/decision.txt" ]; then
  echo "report: no decision.txt in $dir" >&2
  exit 1
fi

meta() {
  key=$1
  if [ -f "$dir/meta.txt" ]; then
    awk -F= -v k="$key" '$1 == k { print $2; exit }' "$dir/meta.txt"
  fi
}
base=$(meta base)
head=$(meta head)
code=$(tr -d ' \n' < "$dir/exit_code" 2>/dev/null || echo "")

if [ -n "${GITHUB_STEP_SUMMARY:-}" ] && [ -f "$dir/table.md" ]; then
  cat "$dir/table.md" >> "$GITHUB_STEP_SUMMARY"
fi

find_open() {
  title=$1
  "$GH" issue list --state open --label bench-slowdown --json number,title \
    | awk -v t="$title" '
        function after_colon(line,   pos) {
          pos = index(line, ":")
          return (pos == 0) ? "" : substr(line, pos + 1)
        }
        /"number"/ { number = after_colon($0); sub(/^ +/, "", number); sub(/[^0-9].*/, "", number) }
        /"title"/ {
          rest = after_colon($0)
          sub(/^ +"/, "", rest)
          sub(/".*/, "", rest)
          if (rest == t) { print number; exit }
        }'
}

open_or_add() {
  title=$1
  body=$2
  number=$(find_open "$title" || true)
  if [ -n "$number" ]; then
    "$GH" issue comment "$number" --body "$body" >/dev/null
    echo "report: added to issue #$number ($title)"
  else
    "$GH" issue create --title "$title" --label bench-slowdown --body "$body" >/dev/null
    echo "report: opened issue ($title)"
  fi
}

if [ "$code" != "0" ]; then
  body="Bench run $dir failed with exit_code ${code:-missing}.

base: $base
head: $head
"
  open_or_add "Bench crash: ${head:-unknown}" "$body"
  exit 0
fi

awk -F '\t' 'NF >= 7 && ($1 == "slower" || $1 == "mismatch") {
  print $1 "\t" $2 "\t" $3 "\t" $4 "\t" $5 "\t" $6 "\t" $7
}' "$dir/decision.txt" | while IFS="$(printf '\t')" read -r verdict suite query b1 b2 h1 h2; do
  case $verdict in
    slower) kind=slowdown ;;
    mismatch) kind=mismatch ;;
    *) continue ;;
  esac
  body="Bench $kind for $suite $query.

base: $base ($b1 / $b2 ms)
head: $head ($h1 / $h2 ms)
"
  open_or_add "Bench $kind: $suite $query" "$body"
done
