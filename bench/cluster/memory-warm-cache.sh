#!/bin/sh
# Read the eight SF10 Parquet files once, on the host, so the page cache is
# warm before a measured pod starts. Refuses while a bench pod exists: that
# read would hit the same disk as a timing run.
set -eu

DATA=${BENCH_DATA:-/home/ethanw/scarlet-audit-20261226/data/tpch-sf-10.0}
KUBECTL=${KUBECTL:-kubectl}
pods=$("$KUBECTL" -n bench get pods --no-headers 2>/dev/null | wc -l | tr -d ' ')
if [ "$pods" != 0 ]; then
  echo "memory-warm-cache: a bench pod exists; not reading the data disk" >&2
  exit 1
fi

for table in customer lineitem nation orders part partsupp region supplier; do
  file=$DATA/$table.parquet
  [ -f "$file" ] || { echo "memory-warm-cache: missing $file" >&2; exit 1; }
  dd if="$file" of=/dev/null bs=1048576 status=none
done
echo "warmed $DATA"
