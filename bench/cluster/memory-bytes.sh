#!/bin/sh
# Quantity and percentage helpers for the memory comparison.
# A container limit is a Kubernetes quantity. -Xmx is floored to whole MiB
# so it never sits above the requested share of that limit.
set -eu

# Bytes of a quantity in the closed set the memory jobs use.
memory_bytes() {
  case $1 in
    512Mi) echo 536870912 ;;
    1Gi) echo 1073741824 ;;
    2Gi) echo 2147483648 ;;
    4Gi) echo 4294967296 ;;
    8Gi) echo 8589934592 ;;
    24Gi) echo 25769803776 ;;
    32Gi) echo 34359738368 ;;
    64Gi) echo 68719476736 ;;
    *) echo "memory-bytes: bad quantity $1" >&2; return 1 ;;
  esac
}

# Whole MiB, floored, of PCT percent of a byte size. The product is at most
# that percent.
memory_mib() {
  bytes=$1
  pct=$2
  case $pct in
    60|75|80) ;;
    *) echo "memory-bytes: bad percent $pct" >&2; return 1 ;;
  esac
  limit=$(( bytes * pct / 100 ))
  echo $(( limit / 1048576 ))
}

# Exact byte share, floored. DuckDB takes this. It can be a few bytes under
# the same percent the JVM expresses in whole MiB.
memory_share() {
  bytes=$1
  pct=$2
  case $pct in
    60|75|80) ;;
    *) echo "memory-bytes: bad percent $pct" >&2; return 1 ;;
  esac
  echo $(( bytes * pct / 100 ))
}
