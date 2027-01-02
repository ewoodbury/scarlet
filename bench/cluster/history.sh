#!/bin/sh
# Speed history for the nightly and weekly comparisons.
#
#   history.sh record <result-dir> [history-file]
#     Append one JSON line per decision row to the history file, but only
#     when the run exited 0. Times come from the head passes: Scarlet from
#     decision.txt, DuckDB from the head ranked logs.
#
#   history.sh report [history-file]
#     Print, for each suite and query, the median ratio over its last 30
#     recorded runs, then the ten worst medians.
#
# The history file lives on the bench host, beside the results, and defaults
# to /data/opencode-state/scarlet-bench-results/history.jsonl. Set
# HISTORY_FILE to move it. HIST_DATE, HIST_COMMIT and HIST_PART override the
# date, commit and part read from the result folder, for tests.
#
# bytes_per_row comes from bytes-per-row.tsv in the result folder
# (suite, query, bytes for each input row), when that run wrote one.
# A run without it stores null and does not change the other fields.
# peak_heap_kb and peak_pool_kb are the mean of the head passes' queryHeapKb
# and queryPoolKb columns from head1.log and head2.log; null when absent.
# Adding them never changes the run's exit code.
set -eu

HERE=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
HISTORY_FILE=${HISTORY_FILE:-/data/opencode-state/scarlet-bench-results/history.jsonl}

fail() {
  echo "history: $1" >&2
  exit 1
}

record() {
  dir=${1:?result dir}
  history=${2:-$HISTORY_FILE}
  if [ ! -f "$dir/decision.txt" ]; then
    fail "no decision.txt in $dir"
  fi
  code=$(tr -d ' \n' < "$dir/exit_code" 2>/dev/null || echo "")
  if [ "$code" != "0" ]; then
    echo "history: exit_code ${code:-missing}, not recorded"
    exit 0
  fi
  commit=${HIST_COMMIT:-}
  if [ -z "$commit" ] && [ -f "$dir/meta.txt" ]; then
    commit=$(awk -F= '$1 == "head" { print $2; exit }' "$dir/meta.txt")
  fi
  part=${HIST_PART:-}
  if [ -z "$part" ] && [ -f "$dir/timings.txt" ]; then
    part=$(awk -F= '$1 == "part" { print $2; exit }' "$dir/timings.txt")
  fi
  date=${HIST_DATE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}
  mkdir -p "$(dirname "$history")"
  awk -F '\t' -v dir="$dir" -v commit="$commit" -v part="$part" -v date="$date" '
    function num(x) { return (x ~ /^[0-9]+(\.[0-9]+)?$/) }
    function mean(a, b,   n, s) {
      n = 0; s = 0
      if (num(a)) { n++; s += a }
      if (num(b)) { n++; s += b }
      return n == 0 ? "" : sprintf("%.1f", s / n)
    }
    function avg_kb(a, b,   n, s) {
      n = 0; s = 0
      if (a ~ /^[0-9]+$/) { n++; s += a }
      if (b ~ /^[0-9]+$/) { n++; s += b }
      return n == 0 ? "" : sprintf("%.0f", s / n)
    }
    function load_duck(file, tag,   line, suite, n, f, key) {
      suite = ""
      while ((getline line < file) > 0) {
        sub(/\r$/, "", line)
        if (line ~ /^RANKED /) {
          split(line, h, " ")
          suite = (h[2] == "TPC-H" || h[2] == "ClickBench" || h[2] == "TPC-DS") ? h[2] : ""
        } else if (suite != "") {
          n = split(line, f, "\t")
          if (n >= 6 && f[1] == "query") {
            # Table header: keep the suite.
          } else if (n < 6 || f[1] !~ /^Q[0-9][0-9]*$/) {
            suite = ""
          } else {
            key = suite SUBSEP f[1]
            if (num(f[3])) duck[key] = f[3]
            if (n >= 13 && f[13] ~ /^[0-9]+$/) peak_heap[key SUBSEP tag] = f[13]
            if (n >= 15 && f[15] ~ /^[0-9]+$/) peak_pool[key SUBSEP tag] = f[15]
          }
        }
      }
      close(file)
    }
    function load_bytes(file,   line, n, f) {
      while ((getline line < file) > 0) {
        sub(/\r$/, "", line)
        if (line ~ /^#/ || line == "") continue
        n = split(line, f, "\t")
        if (n >= 3 && f[3] ~ /^[0-9]+$/) bpr_of[f[1] SUBSEP f[2]] = f[3]
      }
      close(file)
    }
    BEGIN {
      load_duck(dir "/head1.log", "h1")
      load_duck(dir "/head2.log", "h2")
      load_bytes(dir "/bytes-per-row.tsv")
    }
    NF >= 7 && $1 != "SUMMARY" && $1 != "INVALID interference" {
      scarlet = mean($6, $7)
      d = duck[$2 SUBSEP $3]
      ratio = (scarlet != "" && d != "" && (d + 0) > 0) ? sprintf("%.3f", scarlet / d) : ""
      bpr = bpr_of[$2 SUBSEP $3]
      bpr_json = (bpr ~ /^[0-9]+$/) ? bpr : "null"
      heap_av = avg_kb(peak_heap[$2 SUBSEP $3 SUBSEP "h1"], peak_heap[$2 SUBSEP $3 SUBSEP "h2"])
      pool_av = avg_kb(peak_pool[$2 SUBSEP $3 SUBSEP "h1"], peak_pool[$2 SUBSEP $3 SUBSEP "h2"])
      heap_json = (heap_av ~ /^[0-9]+$/) ? heap_av : "null"
      pool_json = (pool_av ~ /^[0-9]+$/) ? pool_av : "null"
      printf "{\"date\":\"%s\",\"commit\":\"%s\",\"part\":\"%s\",\"suite\":\"%s\",\"query\":\"%s\",\"scarlet_ms\":%s,\"duckdb_ms\":%s,\"ratio\":%s,\"decision\":\"%s\",\"exit_code\":0,\"bytes_per_row\":%s,\"peak_heap_kb\":%s,\"peak_pool_kb\":%s}\n", \
        date, commit, part, $2, $3, \
        (scarlet == "" ? "null" : scarlet), \
        (d == "" ? "null" : sprintf("%.1f", d)), \
        (ratio == "" ? "null" : ratio), $1, bpr_json, heap_json, pool_json
    }
  ' "$dir/decision.txt" >> "$history"
}

report() {
  history=${1:-$HISTORY_FILE}
  if [ ! -f "$history" ]; then
    echo "no history yet"
    exit 0
  fi
  awk -v limit=30 '
    function field(s, key,   len, out) {
      if (match(s, "\"" key "\":\"[^\"]*\"")) {
        len = RLENGTH
        return substr(s, RSTART + length(key) + 4, len - length(key) - 5)
      }
      if (match(s, "\"" key "\":null")) return ""
      if (match(s, "\"" key "\":[-0-9.]+")) {
        len = RLENGTH
        return substr(s, RSTART + length(key) + 3, len - length(key) - 3)
      }
      return ""
    }
    function median(key, first, n,   sorted, i, j, tmp) {
      for (i = 0; i < n; i++) sorted[i] = vals[key, first + i]
      for (i = 0; i < n; i++) for (j = i + 1; j < n; j++) {
        if (sorted[j] < sorted[i]) { tmp = sorted[i]; sorted[i] = sorted[j]; sorted[j] = tmp }
      }
      return (n % 2 == 1) ? sorted[(n - 1) / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2
    }
    NF > 0 {
      suite = field($0, "suite"); query = field($0, "query"); ratio = field($0, "ratio")
      if (suite == "" || query == "" || ratio == "") next
      key = suite SUBSEP query
      vals[key, count[key]] = ratio
      count[key]++
    }
    END {
      printf "%-12s %-6s %5s %10s\n", "suite", "query", "runs", "median"
      for (key in count) {
        first = (count[key] > limit) ? count[key] - limit : 0
        split(key, parts, SUBSEP)
        printf "%-12s %-6s %5d %10.3f\n", parts[1], parts[2], count[key] - first, median(key, first, count[key] - first)
      }
    }
  ' "$history" | sort -k1,1 -k2,2
  echo
  echo "worst 10:"
  awk -v limit=30 '
    function field(s, key,   len, out) {
      if (match(s, "\"" key "\":\"[^\"]*\"")) {
        len = RLENGTH
        return substr(s, RSTART + length(key) + 4, len - length(key) - 5)
      }
      if (match(s, "\"" key "\":null")) return ""
      if (match(s, "\"" key "\":[-0-9.]+")) {
        len = RLENGTH
        return substr(s, RSTART + length(key) + 3, len - length(key) - 3)
      }
      return ""
    }
    function median(key, first, n,   sorted, i, j, tmp) {
      for (i = 0; i < n; i++) sorted[i] = vals[key, first + i]
      for (i = 0; i < n; i++) for (j = i + 1; j < n; j++) {
        if (sorted[j] < sorted[i]) { tmp = sorted[i]; sorted[i] = sorted[j]; sorted[j] = tmp }
      }
      return (n % 2 == 1) ? sorted[(n - 1) / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2
    }
    NF > 0 {
      suite = field($0, "suite"); query = field($0, "query"); ratio = field($0, "ratio")
      if (suite == "" || query == "" || ratio == "") next
      key = suite SUBSEP query
      vals[key, count[key]] = ratio
      count[key]++
    }
    END {
      for (key in count) {
        first = (count[key] > limit) ? count[key] - limit : 0
        split(key, parts, SUBSEP)
        printf "%-12s %-6s %10.3f\n", parts[1], parts[2], median(key, first, count[key] - first)
      }
    }
  ' "$history" | sort -k3,3gr | head -10
}

case ${1:-} in
  record) record "${2:?result dir}" "${3:-}" ;;
  report) report "${2:-}" ;;
  *) fail "usage: history.sh record <result-dir> [history-file] | report [history-file]" ;;
esac
