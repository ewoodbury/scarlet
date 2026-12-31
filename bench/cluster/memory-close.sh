#!/bin/sh
# A container that dies after writing Q6.started and before Q6.done leaves that
# query unfinished. Record it as killed. Do not run it again in this results
# directory. Queries with no started file are left for another job.
#   memory-close.sh <results-dir>
set -eu

dir=${1:?results dir}
[ -d "$dir" ] || { echo "memory-close: no directory $dir" >&2; exit 1; }
meta=$dir/meta.txt
[ -f "$meta" ] || { echo "memory-close: no meta.txt in $dir" >&2; exit 1; }

field() {
  awk -F= -v key="$1" '$1 == key { print substr($0, length(key) + 2); exit }' "$meta"
}

engine=$(field engine)
memory=$(field memory)
run=$(field run)
[ -n "$engine" ] && [ -n "$memory" ] && [ -n "$run" ] || {
  echo "memory-close: meta.txt has no engine, memory, or run" >&2
  exit 1
}

found=0
for started in "$dir"/*.started; do
  [ -e "$started" ] || continue
  q=$(basename "$started" .started)
  if [ -f "$dir/$q.done" ]; then
    continue
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$engine" "$memory" "$run" "$q" killed "" "" "" "" "" "" 137 > "$dir/$q.done"
  cat "$dir/$q.done" >> "$dir/runs.tsv"
  echo "closed $q as killed" >> "$meta"
  found=$(( found + 1 ))
done
sync || true
echo "memory-close: closed $found"
