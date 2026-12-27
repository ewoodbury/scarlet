#!/bin/sh
# Sample host CPU time on the benchmark CPUs and their SMT siblings.
# Subtract the benchmark process so its own threads are not interference.
# /proc/stat is host-wide inside the container; other pods' pids are not
# visible, and their CPU time still shows up here.
set -eu

BENCH_FOREIGN_MAX="${BENCH_FOREIGN_MAX:-0.50}"
BENCH_SIBLING_MAX="${BENCH_SIBLING_MAX:-0.25}"

expand_range() {
  range=$1
  lo=${range%-*}
  hi=${range#*-}
  case $lo$hi in
    *[!0-9]*) echo "interference: bad cpu range $range" >&2; return 1 ;;
  esac
  i=$lo
  while [ "$i" -le "$hi" ]; do
    printf '%s ' "$i"
    i=$((i + 1))
  done
  echo
}

siblings_of() {
  range=$1
  lo=${range%-*}
  hi=${range#*-}
  echo "$((lo + 16))-$((hi + 16))"
}

diff_samples() {
  bench_range=$1
  stat1=$2
  stat2=$3
  pid1=$4
  pid2=$5
  bench_list=$(expand_range "$bench_range")
  sib_range=$(siblings_of "$bench_range")
  sib_list=$(expand_range "$sib_range")
  awk -v bench="$bench_list" -v sib="$sib_list" \
      -v s1="$stat1" -v s2="$stat2" -v p1="$pid1" -v p2="$pid2" '
    function sum(file, list, which,   line, n, i, cpu, b, t, want, seen) {
      n = split(list, want, " ")
      seen = 0
      busy[which] = 0
      total[which] = 0
      while ((getline line < file) > 0) {
        split(line, f, " ")
        cpu = f[1]
        sub(/^cpu/, "", cpu)
        if (cpu !~ /^[0-9]+$/) continue
        for (i = 1; i <= n; i++) if (want[i] == cpu) {
          b = f[2] + f[3] + f[4] + f[7] + f[8] + f[9]
          t = b + f[5] + f[6]
          busy[which] += b
          total[which] += t
          seen++
        }
      }
      close(file)
      count[which] = seen
    }
    function pidticks(file,   line, s) {
      if (file == "-" || file == "") return 0
      if ((getline line < file) <= 0) { close(file); return 0 }
      close(file)
      s = line
      sub(/.*\) /, "", s)
      split(s, f, " ")
      return f[12] + f[13]
    }
    function cores(db, dt, n) {
      if (n <= 0 || dt <= 0) return 0
      if (db < 0) db = 0
      return db / (dt / n)
    }
    BEGIN {
      sum(s1, bench, "b1")
      sum(s2, bench, "b2")
      sum(s1, sib, "s1")
      sum(s2, sib, "s2")
      j1 = pidticks(p1)
      j2 = pidticks(p2)
      dj = j2 - j1
      if (dj < 0) dj = 0
      nbench = count["b2"]
      if (nbench <= 0) nbench = count["b1"]
      nsib = count["s2"]
      if (nsib <= 0) nsib = count["s1"]
      foreign = (busy["b2"] - busy["b1"]) - dj
      bench_cores = cores(foreign, total["b2"] - total["b1"], nbench)
      sib_cores = cores(busy["s2"] - busy["s1"], total["s2"] - total["s1"], nsib)
      printf "%.4f %.4f\n", bench_cores, sib_cores
    }
  '
}

zero_pidstat() {
  dest=$1
  printf '0 (none) S' > "$dest"
  i=0
  while [ "$i" -lt 20 ]; do
    printf ' 0' >> "$dest"
    i=$((i + 1))
  done
  printf '\n' >> "$dest"
}

sample_pid() {
  pid=${1:-0}
  range=${2:-${BENCH_CPUS:-8-15}}
  tmp=${TMPDIR:-/tmp}/bench-inter.$$
  mkdir -p "$tmp"
  cp /proc/stat "$tmp/s1"
  if [ "$pid" -gt 0 ] && [ -r "/proc/$pid/stat" ]; then
    cp "/proc/$pid/stat" "$tmp/p1"
  else
    zero_pidstat "$tmp/p1"
  fi
  sleep 1
  cp /proc/stat "$tmp/s2"
  if [ "$pid" -gt 0 ] && [ -r "/proc/$pid/stat" ]; then
    cp "/proc/$pid/stat" "$tmp/p2"
  else
    zero_pidstat "$tmp/p2"
  fi
  diff_samples "$range" "$tmp/s1" "$tmp/s2" "$tmp/p1" "$tmp/p2"
  rm -rf "$tmp"
}

hot_numbers() {
  bench=$1
  sib=$2
  awk -v b="$bench" -v s="$sib" -v bm="$BENCH_FOREIGN_MAX" -v sm="$BENCH_SIBLING_MAX" \
    'BEGIN { exit !((b + 0) > (bm + 0) || (s + 0) > (sm + 0)) }'
}

judge_file() {
  file=$1
  awk -v bm="$BENCH_FOREIGN_MAX" -v sm="$BENCH_SIBLING_MAX" '
    BEGIN { mb = 0; ms = 0; prev = 0; cons = 0; n = 0 }
    NF >= 2 && $1 ~ /^-?[0-9]/ {
      n++
      b = $1 + 0
      s = $2 + 0
      if (b > mb) mb = b
      if (s > ms) ms = s
      hot = (b > bm || s > sm)
      if (hot && prev) cons = 1
      prev = hot
      if (b > bm * 2 || s > sm * 2) spike = 1
    }
    END {
      printf "bench_max=%.4f sibling_max=%.4f samples=%d\n", mb, ms, n
      if (n == 0) exit 2
      if (cons || spike) exit 0
      exit 1
    }
  ' "$file"
}

watch_pid() {
  pid=$1
  dest=$2
  while kill -0 "$pid" 2>/dev/null; do
    if ! sample_pid "$pid" >> "$dest"; then
      echo "0.0000 0.0000" >> "$dest"
    fi
  done
}

selftest() {
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  write_stat() {
    dest=$1
    user=$2
    idle=$3
    sib_user=$4
    : > "$dest"
    c=8
    while [ "$c" -le 15 ]; do
      echo "cpu$c $user 0 0 $idle 0 0 0 0 0 0" >> "$dest"
      c=$((c + 1))
    done
    c=24
    while [ "$c" -le 31 ]; do
      echo "cpu$c $sib_user 0 0 $idle 0 0 0 0 0 0" >> "$dest"
      c=$((c + 1))
    done
  }
  write_pid() {
    # utime is field 12 after "pid (comm) ".
    dest=$1
    ticks=$2
    printf '1 (java) S 0 0 0 0 0 0 0 0 0 0 %s 0\n' "$ticks" > "$dest"
  }
  write_stat "$tmp/a1" 0 0 0
  write_stat "$tmp/a2" 50 50 0
  write_pid "$tmp/j1" 0
  write_pid "$tmp/j2" 400
  quiet=$(diff_samples 8-15 "$tmp/a1" "$tmp/a2" "$tmp/j1" "$tmp/j2")
  write_stat "$tmp/b2" 50 50 40
  noisy=$(diff_samples 8-15 "$tmp/a1" "$tmp/b2" "$tmp/j1" "$tmp/j2")
  printf '%s\n%s\n' "$quiet" "$noisy" > "$tmp/samples"
  # quiet must be under the foreign limit. noisy siblings must judge hot.
  awk -v q="$quiet" '
    BEGIN {
      split(q, f, " ")
      if (f[1] > 0.05) { print "selftest: java time was not subtracted: " q; exit 1 }
      if (f[2] > 0.05) { print "selftest: idle siblings looked busy: " q; exit 1 }
    }
  '
  set +e
  judge=$(judge_file "$tmp/samples")
  judge_rc=$?
  set -e
  if [ "$judge_rc" -ne 0 ]; then
    echo "selftest: sibling load was not marked hot ($noisy) $judge" >&2
    exit 1
  fi
  echo "interference selftest ok quiet=$quiet noisy=$noisy"
}

case ${1:-} in
  siblings) siblings_of "${2:?range}" ;;
  sample) sample_pid "${2:-0}" "${3:-${BENCH_CPUS:-8-15}}" ;;
  diff) diff_samples "${2:?range}" "${3:?stat1}" "${4:?stat2}" "${5:?pid1}" "${6:?pid2}" ;;
  hot) hot_numbers "${2:?bench}" "${3:?sibling}" ;;
  judge) judge_file "${2:?file}" ;;
  watch) watch_pid "${2:?pid}" "${3:?dest}" ;;
  selftest) selftest ;;
  *)
    echo "usage: interference.sh sample [pid] | judge <file> | watch <pid> <file> | selftest" >&2
    exit 1
    ;;
esac
