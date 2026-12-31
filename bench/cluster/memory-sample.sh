#!/bin/sh
# Sample the container every 100 ms while one query runs.
#   memory-sample.sh <cgroup-dir> <spill-dir> <outfile>
# Lines are: peak, anon, wbytes, du. Missing io.stat writes "wbytes na".
set -eu

cg=${1:?cgroup dir}
spill=${2:?spill dir}
out=${3:?outfile}
: > "$out"

du_bytes() {
  if du -sb "$spill" >/dev/null 2>&1; then
    du -sb "$spill" | awk '{ print $1; exit }'
  else
    du -sk "$spill" | awk '{ print $1 * 1024; exit }'
  fi
}

anon_of() {
  if [ -f "$cg/memory.stat" ]; then
    awk '$1 == "anon" { print $2; found = 1 } END { if (!found) print 0 }' "$cg/memory.stat"
  else
    echo 0
  fi
}

wbytes_of() {
  if [ ! -f "$cg/io.stat" ]; then
    echo na
    return
  fi
  awk '
    {
      for (i = 1; i <= NF; i++) if ($i ~ /^wbytes=/) {
        split($i, a, "=")
        sum += a[2]
      }
    }
    END { printf "%.0f\n", sum + 0 }
  ' "$cg/io.stat"
}

# One sample before the first sleep, then every 100 ms until killed.
while :; do
  peak=0
  if [ -f "$cg/memory.peak" ]; then
    peak=$(cat "$cg/memory.peak")
  fi
  echo "peak $peak" >> "$out"
  echo "anon $(anon_of)" >> "$out"
  echo "wbytes $(wbytes_of)" >> "$out"
  echo "du $(du_bytes)" >> "$out"
  sleep 0.1
done
