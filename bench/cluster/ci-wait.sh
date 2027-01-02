#!/bin/sh
# Wait until the queued measurement has written an exit code, then copy the
# table into the workspace so Actions can upload it.
set -eu

id=${1:?bench id}
src="/data/opencode-state/scarlet-bench-results/$id"
dest=${2:-bench-out}
deadline=$(( $(date +%s) + ${BENCH_CI_TIMEOUT:-10800} ))

while [ ! -f "$src/exit_code" ]; do
  if [ "$(date +%s)" -ge "$deadline" ]; then
    echo "timed out waiting for $src/exit_code" >&2
    exit 1
  fi
  sleep 30
done

# The host writes its CPU table a moment after the pod exits.
n=0
while [ ! -f "$src/host-cpu.md" ] && [ "$n" -lt 12 ]; do
  sleep 5
  n=$((n + 1))
done

code=$(tr -d ' \n' < "$src/exit_code")
mkdir -p "$dest"
for name in decision.txt timings.txt table.md meta.txt exit_code host-cpu.md head1.log head2.log; do
  if [ -f "$src/$name" ]; then
    cp "$src/$name" "$dest/$name"
  fi
done
echo "bench $id exit $code"
echo "results $src"
if [ "$code" != "0" ]; then
  exit "$code"
fi
